"""Task 7.13: scripts/verify-tenant-onboarding and docs/runbooks/tenant-onboarding.md (no Docker).

The verification logic with a fake probe: a served tenant passes; a tenant the adapter does not know yet (no document committed) fails
closed with a message that names the tenant; a document in the wrong bucket or under the wrong key fails; a missing object and text that
data-readiness never stored fail; an invalid layout entry fails; the transient document is always removed; no step calls an /admin/
path. The layout rules of the script equal the shared vectors of both adapters. The compose probe passes every secret on stdin. The
runbook lint: the four steps in order, the rollout owner, the verbatim SLA, both verification methods in step 3, the Phase 2 trigger,
and no TTL-based or timer-based refresh and no implemented refresh endpoint. Python 3.12 standard library only.
Run: python -m unittest discover -s scripts/tests -p "test_verify_tenant_onboarding.py"
"""
from __future__ import annotations

import importlib.machinery
import importlib.util
import json
import re
import subprocess
import sys
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "verify-tenant-onboarding"
RUNBOOK = REPO / "docs" / "runbooks" / "tenant-onboarding.md"
TENANT = "5e1f0c2a-7b3d-4e8f-9a6b-1c2d3e4f5a6b"
SLA = ("SLA: 4 business hours from Vault provisioning to verified serving, during platform owner working hours. Vault writes outside "
       "business hours are deferred to the next business day. Owner: platform owner (Phase 1). Revisit trigger: when a second engineer "
       "or on-call rotation is established (Phase 2), replace with an on-call SLA and a documented escalation path.")


def load():
    loader = importlib.machinery.SourceFileLoader("verify_tenant_onboarding", str(SCRIPT))
    spec = importlib.util.spec_from_loader("verify_tenant_onboarding", loader)
    module = importlib.util.module_from_spec(spec)
    sys.modules["verify_tenant_onboarding"] = module  # dataclasses look their module up
    loader.exec_module(module)
    return module


V = load()


class FakeProbe:
    """Records every call; the document appears after `appear_after` polls, in `bucket` (default: where the layout resolves)."""

    def __init__(self, entry=None, appear_after=0, bucket=None, key_tenant=None, exists=True, text_after=0, served=True):
        self.entry, self.appear_after, self.bucket, self.key_tenant = entry, appear_after, bucket, key_tenant
        self.exists, self.text_after, self.served = exists, text_after, served
        self.calls, self.dropped, self.removed, self.polls, self.text_polls = [], [], [], 0, 0

    def layout_entry(self, tenant):
        self.calls.append(f"GET /v1/kv/data/tenants/{tenant}/storage/layout")
        return self.entry

    def drop(self, tenant, name, data):
        assert b"FICTIONAL" in data
        self.dropped.append((tenant, name, data))
        self.calls.append(f"drop {tenant}/onboarding-smoke/{name}")
        return lambda: self.removed.append(name)

    def document(self, tenant, sha):
        self.calls.append("sql legacy_integration.document")
        self.polls += 1
        if not self.served or self.polls <= self.appear_after:
            return None
        raw, _ = V.resolve_buckets("dev", tenant, self.entry)
        key_tenant = self.key_tenant or tenant
        return V.Document("d0c00000-0000-4000-8000-000000000001", self.bucket or raw,
                          f"{key_tenant}/raw/documents/d0c00000-0000-4000-8000-000000000001/{sha}.pdf")

    def object_exists(self, bucket, key):
        self.calls.append("store GetBucketInfo InspectObject")
        return self.exists

    def text_stored(self, tenant, document_id, sha):
        self.calls.append("sql data_readiness.document_extraction")
        self.text_polls += 1
        return self.text_polls > self.text_after


class Clock:
    def __init__(self):
        self.t = 0.0

    def now(self):
        return self.t

    def sleep(self, seconds):
        self.t += seconds


def run(probe, timeout=10.0):
    clock = Clock()
    return V.verify(TENANT, probe, env="dev", timeout=timeout, interval=1.0, clock=clock.now, sleep=clock.sleep, run_id="fictional1")


DEDICATED = {"storage.layout": "dedicated", "storage.layout.reason": "physical-isolation",
             "storage.layout.approval-ref": "DEC-2026-12-14-fictional", "storage.layout.approved-at": "2026-12-14"}


class Verification(unittest.TestCase):
    def test_a_served_tenant_passes_and_its_document_is_removed(self):
        for entry, bucket in ((None, "autoreliance-raw-dev"), (DEDICATED, f"autoreliance-raw-dev-{TENANT}")):
            probe = FakeProbe(entry=entry, appear_after=3, text_after=2)
            result = run(probe)
            self.assertTrue(result.served, result.message)
            self.assertIn(TENANT, result.message)
            self.assertIn(bucket, result.message)
            self.assertEqual(probe.removed, ["fictional1.pdf"])

    def test_a_tenant_the_adapter_does_not_know_fails_closed_naming_the_tenant(self):
        probe = FakeProbe(served=False)
        result = run(probe, timeout=5)
        self.assertFalse(result.served)
        self.assertIn(f"tenant {TENANT} is not served", result.message)
        self.assertIn("rolled out", result.message)
        self.assertEqual(probe.removed, ["fictional1.pdf"])

    def test_a_document_in_the_wrong_bucket_or_under_the_wrong_key_fails(self):
        for probe in (FakeProbe(bucket="autoreliance-raw-dev-" + TENANT), FakeProbe(entry=DEDICATED, bucket="autoreliance-raw-dev"),
                      FakeProbe(key_tenant="7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910")):
            result = run(probe)
            self.assertFalse(result.served)
            self.assertIn(f"tenant {TENANT} is not served correctly", result.message)
            self.assertIn("resolves to", result.message)
            self.assertNotIn("sql data_readiness.document_extraction", probe.calls)
            self.assertEqual(probe.removed, ["fictional1.pdf"])

    def test_a_missing_object_or_unstored_text_fails(self):
        result = run(FakeProbe(exists=False))
        self.assertFalse(result.served)
        self.assertIn("no object at", result.message)
        result = run(FakeProbe(text_after=10_000), timeout=5)
        self.assertFalse(result.served)
        self.assertIn("data-readiness stored no text", result.message)

    def test_an_invalid_layout_entry_fails_before_anything_is_dropped(self):
        probe = FakeProbe(entry={"storage.layout": "dedicated"})
        result = run(probe)
        self.assertFalse(result.served)
        self.assertIn("layout entry is invalid", result.message)
        self.assertEqual(probe.dropped, [])

    def test_no_step_calls_an_admin_path(self):
        probe = FakeProbe(appear_after=2)
        run(probe)
        self.assertFalse([c for c in probe.calls if "/admin/" in c], probe.calls)
        code = SCRIPT.read_text(encoding="utf-8").split("# ---", 1)[1]
        self.assertNotRegex(code.split('def main', 1)[0], r'["\'][^"\']*/admin/')

    def test_the_layout_rules_equal_the_shared_vectors(self):
        document = json.loads((REPO / "libs" / "test-vectors" / "storage-layout.json").read_text(encoding="utf-8"))
        for c in document["cases"]:
            with self.subTest(case=c["name"]):
                if "invalid" in c["expected"]:
                    with self.assertRaises(V.InvalidLayout) as failed:
                        V.resolve_buckets(c["env"], c["tenantId"], c["entry"])
                    self.assertEqual(str(failed.exception), c["expected"]["invalid"])
                else:
                    self.assertEqual(V.resolve_buckets(c["env"], c["tenantId"], c["entry"]), (c["expected"]["raw"], c["expected"]["text"]))

    def test_the_inspect_answer_counts_only_a_complete_newest_version(self):
        self.assertTrue(V.object_present([{"timestamp": "2026-12-14T10:00:00Z", "deleteMarker": False, "uploading": False, "aborted": False}]))
        self.assertFalse(V.object_present([]))
        self.assertFalse(V.object_present([{"timestamp": "2026-12-14T10:00:00Z", "deleteMarker": False},
                                           {"timestamp": "2026-12-14T10:00:01Z", "deleteMarker": True}]))
        self.assertFalse(V.object_present([{"timestamp": "2026-12-14T10:00:00Z", "uploading": True}]))

    def test_the_compose_probe_passes_secrets_on_stdin_only(self):
        seen = []

        def runner(args, **kwargs):
            stdin = kwargs.get("input", b"")
            self.assertIsInstance(stdin, bytes, "the script goes to sh as bytes, so no CRLF reaches it")
            self.assertNotIn(b"\r", stdin)
            seen.append((args, stdin.decode("utf-8")))
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        values = {"PG_LEGACY_INTEGRATION_PASSWORD": "FICTIONAL-PG-SECRET", "PG_DATA_READINESS_PASSWORD": "FICTIONAL-PG-SECRET-2",
                  "GARAGE_ADMIN_TOKEN": "FICTIONAL-GARAGE-TOKEN", "VAULT_DEV_ROOT_TOKEN": "FICTIONAL-ROOT"}
        probe = V.ComposeProbe(values, runner)
        self.assertIsNone(probe.document(TENANT, "ab" * 32))
        self.assertFalse(probe.text_stored(TENANT, "d0c00000-0000-4000-8000-000000000001", "ab" * 32))
        self.assertFalse(probe.object_exists("autoreliance-raw-dev", f"{TENANT}/raw/documents/x/{'ab' * 32}.pdf"))
        self.assertEqual(len(seen), 3)
        for args, stdin in seen:
            joined = " ".join(args)
            for secret in values.values():
                self.assertNotIn(secret, joined)
            self.assertEqual(args[:4], ["docker", "compose", "exec", "-T"])
        self.assertIn("set_config('app.tenant_id', '" + TENANT + "', true)", seen[0][1])
        self.assertIn("FICTIONAL-GARAGE-TOKEN", seen[2][1])
        self.assertNotIn("/admin/", "".join(s for _, s in seen))

    def test_arguments_are_validated(self):
        for argv in ([], ["--tenant", "nope"], ["--tenant", TENANT.upper()], ["--tenant", TENANT, "--env", "Dev-1"],
                     ["--tenant", TENANT, "--timeout", "0"]):
            with self.subTest(argv=argv):
                self.assertEqual(V.main(argv), 2)


class Runbook(unittest.TestCase):
    text = RUNBOOK.read_text(encoding="utf-8")

    def steps(self) -> list[str]:
        section = self.text.split("## Steps", 1)[1].split("\n## ", 1)[0]
        return re.findall(r"(?m)^(\d)\. \*\*(.+?)\*\*", section)

    def test_the_four_steps_are_in_order(self):
        steps = self.steps()
        self.assertEqual([n for n, _ in steps], ["1", "2", "3", "4"])
        titles = [t for _, t in steps]
        self.assertTrue(titles[0].startswith("Provision `kv/tenants/<tenantId>/storage/layout` + credentials + KMS key"))
        self.assertTrue(titles[1].startswith("Trigger the next rollout (automatic on merge, or explicit `kubectl rollout restart`"))
        self.assertTrue(titles[2].startswith("Verify via the `/admin/v1/layout/<tenantId>` read-back or a smoke ingest"))
        self.assertTrue(titles[3].startswith("Confirm the tenant is served"))

    def test_the_rollout_owner_is_the_platform_owner(self):
        step2 = self.text.split("2. **", 1)[1].split("\n3. **", 1)[0]
        self.assertIn("Owner of the rollout trigger: the platform owner", step2)

    def test_the_sla_is_verbatim(self):
        self.assertIn(SLA, self.text)
        self.assertIn("SLA: 4 business hours from Vault provisioning to verified serving, during platform owner working hours.", self.text)

    def test_step_3_names_both_methods_and_the_smoke_ingest_stays(self):
        step3 = self.text.split("3. **", 1)[1].split("\n4. **", 1)[0]
        self.assertIn("scripts/verify-tenant-onboarding", step3)
        self.assertIn("GET /admin/v1/layout/<tenantId>", step3)
        self.assertIn("Either method is enough", step3)
        self.assertIn("The smoke ingest stays a verification method", step3)
        self.assertIn("loadedAt", step3)
        self.assertIn("consistent", step3)
        self.assertIn("recommendation", step3)
        self.assertIn("an unknown tenant is refused", re.sub(r"\s+", " ", self.text))

    def test_the_phase_2_trigger_is_recorded_and_the_refresh_is_explicit_and_not_implemented(self):
        phase2 = self.text.split("## Phase 2 upgrade (ADR-022)", 1)[1]
        self.assertIn("explicit `POST /admin/v1/layout/<tenantId>/refresh` endpoint", phase2)
        self.assertIn("after the operator verifies migration", phase2)
        self.assertIn("explicit and operator-triggered", phase2)
        self.assertIn("tenant count exceeds 20", phase2)
        self.assertIn("onboarding cadence exceeds what the current rollout frequency can support", phase2)
        self.assertIn("not implemented in Phase 1", phase2)

    def test_no_ttl_or_timer_refresh_and_no_implemented_refresh_endpoint_is_described(self):
        flat = re.sub(r"\s+", " ", self.text)
        for sentence in re.split(r"(?<=[.:])\s", flat):
            if re.search(r"(?i)\bttl\b|\btimer\b|\bperiodic", sentence):
                self.assertRegex(sentence, r"\bnot\b", sentence)
        self.assertNotRegex(flat, r"(?i)refresh endpoint (is|was) (implemented|available|deployed)")
        self.assertNotRegex(flat, r"(?i)\b(call|run|use) `?POST /admin/v1/layout/<tenantId>/refresh")


if __name__ == "__main__":
    unittest.main()
