"""Task 1.8: plan snapshot, policy-document, local policy-evaluation, repository, and secret tests for
platform/terraform/storage. Python standard library only.

Terraform runs from TERRAFORM (default `terraform` on PATH); a missing binary fails, it never skips. Set
TF_PLUGIN_DIR to init from a local plugin directory instead of the registry. Every run works on a temporary copy, so
no .terraform directory, plan, or state is written into the repository. Plans use placeholder AWS credentials and
-refresh=false: nothing contacts AWS.

The IAM policy simulator (AWS S3) or the Ceph RGW policy check against the real account stays the pre-production
check (README.md). The LocalEvaluator below applies the evaluation rules these Allow-only policies rely on, so a
template change that would let tenant B reach tenant A, or data-readiness reach the raw bucket, fails here first.

Run: python -m unittest discover -s platform/terraform/storage/tests -v
"""
from __future__ import annotations

import fnmatch
import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

STORAGE = Path(__file__).resolve().parents[1]
REPO = STORAGE.parents[2]
ENVIRONMENTS = ("dev", "staging", "prod")
TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
WRITE_OR_LIST = {"s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:*", "*"}
# Placeholder credentials so the AWS provider can build a plan offline; never real values.
OFFLINE_AWS = {"AWS_ACCESS_KEY_ID": "offline-plan", "AWS_SECRET_ACCESS_KEY": "offline-plan", "AWS_EC2_METADATA_DISABLED": "true"}


def terraform(*args: str, cwd: Path, env: dict | None = None) -> subprocess.CompletedProcess:
    exe = os.environ.get("TERRAFORM", "terraform")
    if shutil.which(exe) is None and not Path(exe).is_file():
        raise AssertionError("terraform not found: set TERRAFORM or put Terraform 1.17.2 on PATH")
    proc = subprocess.run([exe, *args], cwd=cwd, capture_output=True, text=True, encoding="utf-8",
                          env={**os.environ, "TF_IN_AUTOMATION": "1", "CHECKPOINT_DISABLE": "1", **(env or {})})
    if proc.returncode != 0:
        raise AssertionError(f"terraform {' '.join(args)} failed in {cwd}:\n{proc.stdout}\n{proc.stderr}")
    return proc


def init(cwd: Path) -> None:
    args = ["init", "-backend=false", "-input=false", "-no-color"]
    if os.environ.get("TF_PLUGIN_DIR"):
        args.append(f"-plugin-dir={os.environ['TF_PLUGIN_DIR']}")
    terraform(*args, cwd=cwd)


OFFLINE_OVERRIDE = """# Written by test_storage.py into its temporary copy only (Terraform override file). Lets the AWS provider plan
# offline; the committed provider block keeps full credential validation.
provider "aws" {
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
}
"""


def copy_storage(tmp: str) -> Path:
    dest = Path(tmp) / "storage"
    shutil.copytree(STORAGE, dest, ignore=shutil.ignore_patterns(".terraform", "*.tfstate*", "*.tfplan", "__pycache__"))
    (dest / "zz_offline_override.tf").write_text(OFFLINE_OVERRIDE, encoding="utf-8")
    return dest


class Plans(unittest.TestCase):
    """Plan snapshot: exactly two buckets per environment, named by environment only, with the Phase 1 settings."""

    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = copy_storage(cls._tmp.name)
        init(cls.root)
        terraform("validate", "-no-color", cwd=cls.root)
        cls.plans = {}
        for env in ENVIRONMENTS:
            plan = cls.root / f"{env}.tfplan"
            terraform("plan", "-input=false", "-refresh=false", "-lock=false", "-no-color",
                      f"-var-file=environments/{env}.tfvars", f"-out={plan}", cwd=cls.root, env=OFFLINE_AWS)
            cls.plans[env] = json.loads(terraform("show", "-json", str(plan), cwd=cls.root).stdout)

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def resources(self, env: str, rtype: str) -> list[dict]:
        return [r for r in self.plans[env]["planned_values"]["root_module"].get("resources", []) if r["type"] == rtype]

    def test_each_environment_plans_exactly_the_two_shared_buckets(self):
        for env in ENVIRONMENTS:
            with self.subTest(environment=env):
                names = sorted(r["values"]["bucket"] for r in self.resources(env, "aws_s3_bucket"))
                self.assertEqual(names, [f"autoreliance-raw-{env}", f"autoreliance-text-{env}"])
                for name in names:
                    self.assertNotRegex(name, UUID)

    def test_the_plan_creates_nothing_but_buckets_public_access_blocks_and_ownership_controls(self):
        allowed = {"aws_s3_bucket", "aws_s3_bucket_public_access_block", "aws_s3_bucket_ownership_controls"}
        for env in ENVIRONMENTS:
            with self.subTest(environment=env):
                changes = self.plans[env]["resource_changes"]
                self.assertEqual({c["type"] for c in changes}, allowed)
                self.assertEqual(len(changes), 6)
                self.assertTrue(all(c["change"]["actions"] == ["create"] for c in changes))

    def test_public_access_is_blocked_on_both_buckets(self):
        for env in ENVIRONMENTS:
            blocks = self.resources(env, "aws_s3_bucket_public_access_block")
            with self.subTest(environment=env):
                self.assertEqual(len(blocks), 2)
                for b in blocks:
                    for key in ("block_public_acls", "block_public_policy", "ignore_public_acls", "restrict_public_buckets"):
                        self.assertIs(b["values"][key], True, key)

    def test_no_versioning_object_lock_or_bucket_default_encryption_in_phase_1(self):
        for env in ENVIRONMENTS:
            with self.subTest(environment=env):
                types = {c["type"] for c in self.plans[env]["resource_changes"]}
                for forbidden in ("aws_s3_bucket_versioning", "aws_s3_bucket_object_lock_configuration",
                                  "aws_s3_bucket_server_side_encryption_configuration"):
                    self.assertNotIn(forbidden, types)
                for b in self.resources(env, "aws_s3_bucket"):
                    self.assertFalse(b["values"].get("object_lock_enabled"))
                    self.assertFalse(b["values"].get("force_destroy"))

    def test_plan_holds_no_credential(self):
        for env in ENVIRONMENTS:
            with self.subTest(environment=env):
                self.assertNotIn(OFFLINE_AWS["AWS_SECRET_ACCESS_KEY"], json.dumps(self.plans[env]))


class LocalEvaluator:
    """Allow-only IAM evaluation for S3 actions: an action is allowed when a statement allows it on a matching
    resource and every condition holds; everything else is an implicit deny."""

    def __init__(self, policy: dict | list, principal: str | None = None):
        self.statements = policy["Statement"] if isinstance(policy, dict) else policy
        self.principal = principal

    def allowed(self, action: str, resource: str, context: dict | None = None) -> bool:
        context = context or {}
        for s in self.statements:
            if s["Effect"] != "Allow":
                continue
            if self.principal is not None and self.principal not in s.get("Principal", {}).get("AWS", []):
                continue
            if not any(fnmatch.fnmatchcase(action, a) for a in s["Action"]):
                continue
            if not any(fnmatch.fnmatchcase(resource, r) for r in s["Resource"]):
                continue
            ok = True
            for op, conds in s.get("Condition", {}).items():
                if op != "StringLike":
                    ok = False
                    continue
                for key, patterns in conds.items():
                    value = context.get(key)
                    if value is None or not any(fnmatch.fnmatchcase(value, p) for p in patterns):
                        ok = False
            if ok:
                return True
        return False


class Policies(unittest.TestCase):
    """Policy documents rendered by modules/tenant-policy for the two fictional seed tenants (env staging)."""

    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        root = copy_storage(cls._tmp.name) / "tests" / "render"
        init(root)
        terraform("apply", "-auto-approve", "-input=false", "-lock=false", "-no-color", cwd=root)
        out = json.loads(terraform("output", "-json", cwd=root).stdout)
        cls.out = {t: out[f"tenant_{t}"]["value"] for t in ("a", "b")}
        cls.aws = {t: {ctx: json.loads(doc) for ctx, doc in cls.out[t]["aws"].items()} for t in ("a", "b")}
        cls.ceph = {t: {ctx: json.loads(doc) for ctx, doc in cls.out[t]["ceph"].items()} for t in ("a", "b")}

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def statements(self, tenant: str, ctx: str) -> list[dict]:
        return self.aws[tenant][ctx]["Statement"]

    def test_data_readiness_has_one_allow_get_on_its_text_prefix_only(self):
        for t, tid in (("a", TENANT_A), ("b", TENANT_B)):
            with self.subTest(tenant=t):
                st = self.statements(t, "data-readiness")
                self.assertEqual(len(st), 1)
                self.assertEqual(st[0]["Effect"], "Allow")
                self.assertEqual(st[0]["Action"], ["s3:GetObject"])
                self.assertEqual(st[0]["Resource"], [f"arn:aws:s3:::autoreliance-text-staging/{tid}/text/*"])
                text = json.dumps(self.aws[t]["data-readiness"])
                self.assertNotIn("autoreliance-raw", text)
                self.assertFalse(set(st[0]["Action"]) & WRITE_OR_LIST)

    def test_legacy_integration_covers_only_the_tenants_two_prefixes(self):
        for t, tid in (("a", TENANT_A), ("b", TENANT_B)):
            with self.subTest(tenant=t):
                st = self.statements(t, "legacy-integration")
                objects = [s for s in st if "s3:GetObject" in s["Action"]][0]
                self.assertEqual(sorted(objects["Action"]), ["s3:DeleteObject", "s3:GetObject", "s3:PutObject"])
                self.assertEqual(sorted(objects["Resource"]), sorted([f"arn:aws:s3:::autoreliance-raw-staging/{tid}/raw/*",
                                                                      f"arn:aws:s3:::autoreliance-text-staging/{tid}/text/*"]))
                lists = {s["Resource"][0]: s["Condition"]["StringLike"]["s3:prefix"] for s in st if s["Action"] == ["s3:ListBucket"]}
                self.assertEqual(lists, {"arn:aws:s3:::autoreliance-raw-staging": [f"{tid}/raw/*"],
                                         "arn:aws:s3:::autoreliance-text-staging": [f"{tid}/text/*"]})
                self.assertTrue(all(s["Effect"] == "Allow" for s in st))

    def test_no_policy_of_tenant_a_names_tenant_b_or_the_reverse(self):
        for t, other in (("a", TENANT_B), ("b", TENANT_A)):
            with self.subTest(tenant=t):
                self.assertNotIn(other, json.dumps(self.out[t]))

    def test_no_wildcard_resource_or_action(self):
        for t in ("a", "b"):
            for ctx, doc in self.aws[t].items():
                for s in doc["Statement"]:
                    with self.subTest(tenant=t, context=ctx, sid=s["Sid"]):
                        self.assertFalse({"*", "s3:*"} & set(s["Action"]))
                        for r in s["Resource"]:
                            self.assertRegex(r, rf"^arn:aws:s3:::autoreliance-(raw|text)-staging(/{UUID}/(raw|text)/\*)?$")

    def test_ceph_statements_match_the_aws_policy_with_the_tenants_rgw_user(self):
        for t, tid in (("a", TENANT_A), ("b", TENANT_B)):
            for ctx in ("legacy-integration", "data-readiness"):
                with self.subTest(tenant=t, context=ctx):
                    ceph = self.ceph[t][ctx]
                    aws = self.statements(t, ctx)
                    self.assertEqual([{k: v for k, v in s.items() if k != "Principal"} for s in ceph], aws)
                    for s in ceph:
                        self.assertEqual(s["Principal"], {"AWS": [f"arn:aws:iam:::user/{tid}-{ctx}"]})

    def test_vault_paths_are_tenant_scoped(self):
        for t, tid in (("a", TENANT_A), ("b", TENANT_B)):
            with self.subTest(tenant=t):
                self.assertEqual(self.out[t]["vault"], {
                    "legacy-integration": f"kv/tenants/{tid}/storage/legacy-integration",
                    "data-readiness": f"kv/tenants/{tid}/storage/data-readiness"})

    # ------------------------------------------------------------------ local evaluation (simulation stand-in)

    def test_tenant_b_is_denied_on_tenant_a_objects(self):
        a_raw = f"arn:aws:s3:::autoreliance-raw-staging/{TENANT_A}/raw/documents/d1/x.pdf"
        a_text = f"arn:aws:s3:::autoreliance-text-staging/{TENANT_A}/text/documents/d1/x.txt"
        for ctx in ("legacy-integration", "data-readiness"):
            b = LocalEvaluator(self.aws["b"][ctx])
            for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject"):
                for res in (a_raw, a_text):
                    with self.subTest(context=ctx, action=action, resource=res):
                        self.assertFalse(b.allowed(action, res))
        li_b = LocalEvaluator(self.aws["b"]["legacy-integration"])
        self.assertFalse(li_b.allowed("s3:ListBucket", "arn:aws:s3:::autoreliance-text-staging", {"s3:prefix": f"{TENANT_A}/text/"}))
        self.assertFalse(li_b.allowed("s3:ListBucket", "arn:aws:s3:::autoreliance-text-staging", {}))
        self.assertTrue(li_b.allowed("s3:ListBucket", "arn:aws:s3:::autoreliance-text-staging", {"s3:prefix": f"{TENANT_B}/text/d"}))

    def test_data_readiness_is_denied_on_every_raw_object_and_any_write(self):
        dr = LocalEvaluator(self.aws["a"]["data-readiness"])
        own_raw = f"arn:aws:s3:::autoreliance-raw-staging/{TENANT_A}/raw/documents/d1/x.pdf"
        own_text = f"arn:aws:s3:::autoreliance-text-staging/{TENANT_A}/text/documents/d1/x.txt"
        for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject"):
            self.assertFalse(dr.allowed(action, own_raw), action)
        self.assertFalse(dr.allowed("s3:ListBucket", "arn:aws:s3:::autoreliance-raw-staging", {"s3:prefix": f"{TENANT_A}/raw/"}))
        self.assertFalse(dr.allowed("s3:PutObject", own_text))
        self.assertTrue(dr.allowed("s3:GetObject", own_text))

    def test_ceph_statements_give_the_same_decisions_for_their_principal(self):
        a_text = f"arn:aws:s3:::autoreliance-text-staging/{TENANT_A}/text/documents/d1/x.txt"
        b_user = f"arn:aws:iam:::user/{TENANT_B}-data-readiness"
        a_user = f"arn:aws:iam:::user/{TENANT_A}-data-readiness"
        merged = self.ceph["a"]["data-readiness"] + self.ceph["b"]["data-readiness"]
        self.assertFalse(LocalEvaluator(merged, b_user).allowed("s3:GetObject", a_text))
        self.assertTrue(LocalEvaluator(merged, a_user).allowed("s3:GetObject", a_text))


class Repository(unittest.TestCase):
    def committed_files(self) -> list[Path]:
        names = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=REPO,
                               capture_output=True, check=True).stdout.split(b"\0")
        return [REPO / n.decode() for n in names if n]

    def test_no_per_tenant_bucket_name_in_code(self):
        # The superseded ADR-014 style ar-<env>-<tenantId>-... must not appear. Dedicated buckets use
        # autoreliance-<raw|text>-<env>-<tenantId> (tech.md opt-in exception) and are allowed. The contract tests keep
        # ar-<env>-<tenantId> URIs as examples that must be rejected, so contracts/tests/ is out of scope, and so is
        # libs/test-vectors/, which is built from those examples (task 4.1).
        pattern = re.compile(rf"\bar-(dev|staging|prod)-{UUID}")
        hits = [p.relative_to(REPO).as_posix() for p in self.committed_files()
                if p.suffix not in {".md"} and not p.relative_to(REPO).as_posix().startswith(("contracts/tests/", "libs/test-vectors/"))
                and p.is_file() and p.stat().st_size < 2_000_000
                and pattern.search(p.read_text(encoding="utf-8", errors="replace"))]
        self.assertEqual(hits, [])

    def test_no_terraform_bucket_resource_derives_its_name_from_a_tenant(self):
        # The only allowed place is the dedicated-bucket exception module of task 7.12.
        for tf in REPO.rglob("*.tf"):
            rel = tf.relative_to(REPO).as_posix()
            if ".terraform" in rel or "/modules/dedicated-bucket" in rel:
                continue
            text = tf.read_text(encoding="utf-8")
            for block in re.findall(r'resource\s+"aws_s3_bucket"\s+"[^"]+"\s*\{(.*?)\n\}', text, re.S):
                with self.subTest(file=rel):
                    self.assertNotRegex(block, r"(?i)tenant")

    def test_tenant_policy_module_creates_no_resource(self):
        text = (STORAGE / "modules/tenant-policy/main.tf").read_text(encoding="utf-8")
        self.assertNotRegex(text, r'(?m)^\s*resource\s+"')

    def test_versions_equal_the_ledger(self):
        ledger = (REPO / "DEPENDENCIES.lock.md").read_text(encoding="utf-8")
        cli = re.search(r"^\| Terraform CLI \| ([^|]+) \|", ledger, re.M).group(1).strip()
        aws = re.search(r"^\| hashicorp/aws \(Terraform provider\) \| ([^|]+) \|", ledger, re.M).group(1).strip()
        versions = (STORAGE / "versions.tf").read_text(encoding="utf-8")
        self.assertIn(f'required_version = "= {cli}"', versions)
        self.assertIn(f'version = "= {aws}"', versions)
        lock = (STORAGE / ".terraform.lock.hcl").read_text(encoding="utf-8")
        self.assertIn(f'version     = "{aws}"', lock)

    def test_no_secret_or_state_in_committed_terraform(self):
        secret = re.compile(r"AKIA[0-9A-Z]{16}|(secret_key|access_key|password|token)\s*=\s*\"[^\"$]", re.I)
        for p in self.committed_files():
            rel = p.relative_to(REPO).as_posix()
            if not rel.startswith("platform/terraform/"):
                continue
            with self.subTest(file=rel):
                self.assertFalse(re.search(r"\.tfstate|\.tfplan$|/\.terraform/", rel), "state, plans, and .terraform are not committed")
                if p.suffix in {".tf", ".tfvars", ".hcl"}:
                    self.assertIsNone(secret.search(p.read_text(encoding="utf-8")))


if __name__ == "__main__":
    unittest.main()
