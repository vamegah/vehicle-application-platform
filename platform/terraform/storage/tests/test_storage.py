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

    def test_data_readiness_has_get_on_its_text_prefix_and_list_of_that_prefix_only(self):
        # The prefix-scoped list right (2026-12-17) makes AWS S3 answer a missing key with 404 instead of 403.
        for t, tid in (("a", TENANT_A), ("b", TENANT_B)):
            with self.subTest(tenant=t):
                st = {s["Sid"]: s for s in self.statements(t, "data-readiness")}
                self.assertEqual(set(st), {"ReadOwnText", "ListOwnTextPrefix"})
                self.assertTrue(all(s["Effect"] == "Allow" for s in st.values()))
                self.assertEqual(st["ReadOwnText"]["Action"], ["s3:GetObject"])
                self.assertEqual(st["ReadOwnText"]["Resource"], [f"arn:aws:s3:::autoreliance-text-staging/{tid}/text/*"])
                self.assertNotIn("Condition", st["ReadOwnText"])
                self.assertEqual(st["ListOwnTextPrefix"]["Action"], ["s3:ListBucket"])
                self.assertEqual(st["ListOwnTextPrefix"]["Resource"], ["arn:aws:s3:::autoreliance-text-staging"])
                self.assertEqual(st["ListOwnTextPrefix"]["Condition"], {"StringLike": {"s3:prefix": [f"{tid}/text/*"]}})
                text = json.dumps(self.aws[t]["data-readiness"])
                self.assertNotIn("autoreliance-raw", text)
                for s in st.values():
                    self.assertFalse(set(s["Action"]) & {"s3:PutObject", "s3:DeleteObject", "s3:*", "*"})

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
        self.assertFalse(dr.allowed("s3:DeleteObject", own_text))
        self.assertTrue(dr.allowed("s3:GetObject", own_text))
        text = "arn:aws:s3:::autoreliance-text-staging"
        self.assertTrue(dr.allowed("s3:ListBucket", text, {"s3:prefix": f"{TENANT_A}/text/documents/"}))
        self.assertFalse(dr.allowed("s3:ListBucket", text, {}), "no list of the whole bucket")
        self.assertFalse(dr.allowed("s3:ListBucket", text, {"s3:prefix": f"{TENANT_B}/text/"}), "no list of another tenant's prefix")
        self.assertFalse(dr.allowed("s3:ListBucket", text, {"s3:prefix": f"{TENANT_A}/raw/"}))

    def test_ceph_statements_give_the_same_decisions_for_their_principal(self):
        a_text = f"arn:aws:s3:::autoreliance-text-staging/{TENANT_A}/text/documents/d1/x.txt"
        b_user = f"arn:aws:iam:::user/{TENANT_B}-data-readiness"
        a_user = f"arn:aws:iam:::user/{TENANT_A}-data-readiness"
        merged = self.ceph["a"]["data-readiness"] + self.ceph["b"]["data-readiness"]
        self.assertFalse(LocalEvaluator(merged, b_user).allowed("s3:GetObject", a_text))
        self.assertTrue(LocalEvaluator(merged, a_user).allowed("s3:GetObject", a_text))


class DedicatedBuckets(unittest.TestCase):
    """modules/dedicated-bucket (open item 5, AWS half): the opt-in exception pair for one tenant. Plans only, nothing is applied.
    Tenant A is the physical-isolation case, tenant B the retention-profile case (versioning and Object Lock)."""
    A_RAW, A_TEXT = f"autoreliance-raw-staging-{TENANT_A}", f"autoreliance-text-staging-{TENANT_A}"
    B_RAW, B_TEXT = f"autoreliance-raw-staging-{TENANT_B}", f"autoreliance-text-staging-{TENANT_B}"
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        storage = copy_storage(cls._tmp.name)
        cls.root = storage / "tests" / "dedicated"
        shutil.copy(storage / ".terraform.lock.hcl", cls.root / ".terraform.lock.hcl")
        (cls.root / "zz_offline_override.tf").write_text(OFFLINE_OVERRIDE, encoding="utf-8")
        init(cls.root)
        terraform("validate", "-no-color", cwd=cls.root)
        plan = cls.root / "dedicated.tfplan"
        terraform("plan", "-input=false", "-refresh=false", "-lock=false", "-no-color", f"-out={plan}", cwd=cls.root, env=OFFLINE_AWS)
        cls.plan = json.loads(terraform("show", "-json", str(plan), cwd=cls.root).stdout)
        cls.out = {t: cls.plan["planned_values"]["outputs"][f"tenant_{t}"]["value"] for t in ("a", "b")}
        cls.aws = {t: {c: json.loads(d) for c, d in cls.out[t]["aws"].items()} for t in ("a", "b")}
    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()
    def changes(self, module: str, rtype: str | None = None) -> list[dict]:
        return [c for c in self.plan["resource_changes"]
                if c["address"].startswith(f"module.{module}.") and not c["address"].startswith(f"module.{module}.module.")
                and (rtype is None or c["type"] == rtype)]
    def run_plan(self, *variables: str) -> subprocess.CompletedProcess:
        exe = os.environ.get("TERRAFORM", "terraform")
        args = [exe, "plan", "-input=false", "-refresh=false", "-lock=false", "-no-color", *[f"-var={v}" for v in variables]]
        return subprocess.run(args, cwd=self.root, capture_output=True, text=True, encoding="utf-8",
                              env={**os.environ, "TF_IN_AUTOMATION": "1", "CHECKPOINT_DISABLE": "1", **OFFLINE_AWS})
    def test_the_plan_names_exactly_the_two_dedicated_buckets_per_tenant(self):
        for module, names in (("tenant_a", [self.A_RAW, self.A_TEXT]), ("tenant_b", [self.B_RAW, self.B_TEXT])):
            with self.subTest(module=module):
                self.assertEqual(sorted(c["change"]["after"]["bucket"] for c in self.changes(module, "aws_s3_bucket")), sorted(names))
                self.assertEqual({k: v for k, v in self.out[module[-1]]["buckets"].items()}, {"raw": names[0], "text": names[1]})
                for name in names:
                    self.assertLessEqual(len(name), 63)
    def test_tenant_a_plans_only_buckets_public_access_blocks_and_ownership_controls(self):
        changes = self.changes("tenant_a")
        self.assertEqual(len(changes), 6)
        self.assertEqual({c["type"] for c in changes}, {"aws_s3_bucket", "aws_s3_bucket_public_access_block", "aws_s3_bucket_ownership_controls"})
        self.assertTrue(all(c["change"]["actions"] == ["create"] for c in changes))
        for c in self.changes("tenant_a", "aws_s3_bucket"):
            self.assertFalse(c["change"]["after"]["object_lock_enabled"])
            self.assertFalse(c["change"]["after"]["force_destroy"])
    def test_every_dedicated_bucket_blocks_public_access_and_enforces_bucket_owner(self):
        for module in ("tenant_a", "tenant_b"):
            blocks = self.changes(module, "aws_s3_bucket_public_access_block")
            self.assertEqual(len(blocks), 2)
            for b in blocks:
                for key in ("block_public_acls", "block_public_policy", "ignore_public_acls", "restrict_public_buckets"):
                    self.assertIs(b["change"]["after"][key], True, key)
            owners = self.changes(module, "aws_s3_bucket_ownership_controls")
            self.assertEqual([o["change"]["after"]["rule"][0]["object_ownership"] for o in owners], ["BucketOwnerEnforced"] * 2)
    def test_no_bucket_default_encryption_in_any_dedicated_plan(self):
        types = {c["type"] for c in self.plan["resource_changes"]}
        self.assertNotIn("aws_s3_bucket_server_side_encryption_configuration", types)
    def test_versioning_and_object_lock_only_for_the_retention_profile_tenant(self):
        self.assertEqual(self.changes("tenant_a", "aws_s3_bucket_versioning"), [])
        self.assertEqual(self.changes("tenant_a", "aws_s3_bucket_object_lock_configuration"), [])
        versioning = self.changes("tenant_b", "aws_s3_bucket_versioning")
        locks = self.changes("tenant_b", "aws_s3_bucket_object_lock_configuration")
        self.assertEqual(len(versioning), 2)
        self.assertEqual(len(locks), 2)
        for v in versioning:
            self.assertEqual(v["change"]["after"]["versioning_configuration"][0]["status"], "Enabled")
        for lock in locks:
            self.assertEqual(lock["change"]["after"]["object_lock_enabled"], "Enabled")
            self.assertFalse(lock["change"]["after"].get("rule"), "no default retention rule: the period is a contract term")
        for c in self.changes("tenant_b", "aws_s3_bucket"):
            self.assertTrue(c["change"]["after"]["object_lock_enabled"])
    def test_buckets_carry_the_approval_reference_and_reason(self):
        for module, ref, reason, tenant in (("tenant_a", "DEC-2026-12-17-example-tenant-a", "physical-isolation", TENANT_A),
                                            ("tenant_b", "DEC-2026-12-17-example-tenant-b", "retention-profile", TENANT_B)):
            for c in self.changes(module, "aws_s3_bucket"):
                tags = c["change"]["after"]["tags"]
                with self.subTest(module=module, bucket=c["change"]["after"]["bucket"]):
                    self.assertEqual(tags["autoreliance:approval-ref"], ref)
                    self.assertEqual(tags["autoreliance:reason"], reason)
                    self.assertEqual(tags["autoreliance:tenant-id"], tenant)
                    self.assertEqual(tags["autoreliance:layout"], "dedicated")
    def test_the_plan_holds_no_credential(self):
        self.assertNotIn(OFFLINE_AWS["AWS_SECRET_ACCESS_KEY"], json.dumps(self.plan))
    # ------------------------------------------------------------------ policies on the dedicated buckets
    def test_policies_name_only_the_tenants_dedicated_buckets_and_keep_the_key_prefixes(self):
        for t, tid, raw, text in (("a", TENANT_A, self.A_RAW, self.A_TEXT), ("b", TENANT_B, self.B_RAW, self.B_TEXT)):
            li = self.aws[t]["legacy-integration"]["Statement"]
            dr = self.aws[t]["data-readiness"]["Statement"]
            with self.subTest(tenant=t):
                objects = [s for s in li if "s3:GetObject" in s["Action"]][0]
                self.assertEqual(sorted(objects["Resource"]), sorted([f"arn:aws:s3:::{raw}/{tid}/raw/*", f"arn:aws:s3:::{text}/{tid}/text/*"]))
                self.assertEqual(len(dr), 2)
                read = [s for s in dr if s["Action"] == ["s3:GetObject"]][0]
                listing = [s for s in dr if s["Action"] == ["s3:ListBucket"]][0]
                self.assertEqual(read["Resource"], [f"arn:aws:s3:::{text}/{tid}/text/*"])
                self.assertEqual(listing["Resource"], [f"arn:aws:s3:::{text}"])
                self.assertEqual(listing["Condition"], {"StringLike": {"s3:prefix": [f"{tid}/text/*"]}})
                self.assertNotIn(raw, json.dumps(self.aws[t]["data-readiness"]))
                for doc in self.aws[t].values():
                    for s in doc["Statement"]:
                        self.assertFalse({"*", "s3:*"} & set(s["Action"]))
                        for r in s["Resource"]:
                            self.assertRegex(r, rf"^arn:aws:s3:::autoreliance-(raw|text)-staging-{tid}(/{tid}/(raw|text)/\*)?$")
    def test_no_dedicated_policy_names_the_other_tenant_or_a_shared_bucket(self):
        for t, other in (("a", TENANT_B), ("b", TENANT_A)):
            text = json.dumps(self.out[t])
            with self.subTest(tenant=t):
                self.assertNotIn(other, text)
                self.assertNotRegex(text, r"autoreliance-(raw|text)-staging[\"/]")
    def test_a_dedicated_tenant_is_denied_on_the_shared_buckets_and_on_the_other_tenants_pair(self):
        shared_raw = f"arn:aws:s3:::autoreliance-raw-staging/{TENANT_A}/raw/documents/d1/x.pdf"
        shared_text = f"arn:aws:s3:::autoreliance-text-staging/{TENANT_A}/text/documents/d1/x.txt"
        b_text = f"arn:aws:s3:::{self.B_TEXT}/{TENANT_B}/text/documents/d1/x.txt"
        for ctx in ("legacy-integration", "data-readiness"):
            a = LocalEvaluator(self.aws["a"][ctx])
            for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject"):
                for res in (shared_raw, shared_text, b_text):
                    with self.subTest(context=ctx, action=action, resource=res):
                        self.assertFalse(a.allowed(action, res))
        own_text = f"arn:aws:s3:::{self.A_TEXT}/{TENANT_A}/text/documents/d1/x.txt"
        self.assertTrue(LocalEvaluator(self.aws["a"]["data-readiness"]).allowed("s3:GetObject", own_text))
        self.assertFalse(LocalEvaluator(self.aws["a"]["data-readiness"]).allowed("s3:PutObject", own_text))
        self.assertFalse(LocalEvaluator(self.aws["a"]["data-readiness"]).allowed(
            "s3:GetObject", f"arn:aws:s3:::{self.A_RAW}/{TENANT_A}/raw/documents/d1/x.pdf"))
        li = LocalEvaluator(self.aws["a"]["legacy-integration"])
        self.assertTrue(li.allowed("s3:ListBucket", f"arn:aws:s3:::{self.A_TEXT}", {"s3:prefix": f"{TENANT_A}/text/d"}))
        self.assertFalse(li.allowed("s3:ListBucket", f"arn:aws:s3:::{self.A_TEXT}", {}))
    def test_ceph_statements_match_the_aws_policy_with_the_tenants_rgw_user(self):
        for t, tid in (("a", TENANT_A), ("b", TENANT_B)):
            for ctx in ("legacy-integration", "data-readiness"):
                with self.subTest(tenant=t, context=ctx):
                    ceph = json.loads(self.out[t]["ceph"][ctx])
                    self.assertEqual([{k: v for k, v in s.items() if k != "Principal"} for s in ceph], self.aws[t][ctx]["Statement"])
                    for s in ceph:
                        self.assertEqual(s["Principal"], {"AWS": [f"arn:aws:iam:::user/{tid}-{ctx}"]})
    def test_vault_paths_are_tenant_scoped(self):
        for t, tid in (("a", TENANT_A), ("b", TENANT_B)):
            self.assertEqual(self.out[t]["vault"], {"legacy-integration": f"kv/tenants/{tid}/storage/legacy-integration",
                                                    "data-readiness": f"kv/tenants/{tid}/storage/data-readiness"})
    # ------------------------------------------------------------------ guards: a bad value is refused at plan time
    def test_each_guard_refuses_a_bad_value(self):
        cases = [
            ("uppercase tenant id", ["tenant_id=" + TENANT_A.upper()], "tenant_id must be a lowercase UUID"),
            ("tenant id that is not a uuid", ["tenant_id=tenant-a"], "tenant_id must be a lowercase UUID"),
            ("unknown environment", ["environment=test"], "environment must be dev, staging, or prod"),
            ("unknown reason", ["reason=because"], "reason must be physical-isolation, cost-allocation, or retention-profile"),
            ("approval reference without a date", ["approval_ref=DEC-example"], "approval_ref must look like"),
            ("approval reference in uppercase", ["approval_ref=DEC-2026-12-17-Example"], "approval_ref must look like"),
            ("approval date that is not a date", ["approved_at=yesterday"], "approved_at must be an ISO-8601 date"),
            ("timestamp without an offset", ["approved_at=2026-12-17T09:30:00"], "approved_at must be an ISO-8601 date"),
            ("object lock for another reason", ["retention_profile=true"], "retention_profile may be true only when reason is retention-profile"),
        ]
        for label, variables, message in cases:
            with self.subTest(case=label):
                proc = self.run_plan(*variables)
                self.assertNotEqual(proc.returncode, 0, "the plan must fail")
                self.assertIn(message, re.sub(r"\s+", " ", proc.stdout + proc.stderr))
    def test_a_retention_profile_reason_with_the_flag_off_plans_without_object_lock(self):
        proc = self.run_plan("reason=retention-profile")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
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

    def test_only_a_test_root_calls_the_dedicated_bucket_module(self):
        # No default path creates a dedicated pair: the storage root and every other module stay free of the module call.
        for tf in STORAGE.rglob("*.tf"):
            rel = tf.relative_to(STORAGE).as_posix()
            if ".terraform" in rel or rel.startswith(("modules/dedicated-bucket/", "tests/dedicated/")):
                continue
            with self.subTest(file=rel):
                self.assertNotRegex(tf.read_text(encoding="utf-8"), r'(?m)^\s*source\s*=\s*"[^"]*dedicated-bucket')
    def test_dedicated_bucket_module_has_no_provider_block_and_only_the_five_bucket_resource_types(self):
        text = (STORAGE / "modules/dedicated-bucket/main.tf").read_text(encoding="utf-8")
        self.assertNotRegex(text, r'(?m)^\s*provider\s+"')
        self.assertEqual(set(re.findall(r'(?m)^resource\s+"([a-z0-9_]+)"', text)),
                         {"aws_s3_bucket", "aws_s3_bucket_public_access_block", "aws_s3_bucket_ownership_controls",
                          "aws_s3_bucket_versioning", "aws_s3_bucket_object_lock_configuration"})
        self.assertNotIn("force_destroy = true", text)
        self.assertNotIn("kms", text.lower().replace("sse-kms", ""))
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
