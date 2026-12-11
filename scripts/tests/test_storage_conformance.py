"""Task 7.9c tests (standard library only): the conformance report's verdict (BLOCKED is a failure, never success; NOT_APPLICABLE is
never printed as passed; a smoke test is labelled), and the storage-conformance workflow (its path filter covers the adapter
directories, the bootstrap script, the layout resolvers, and the Garage and SeaweedFS digests; its jobs run the three suites and the
report)."""
from __future__ import annotations
import importlib.util
import json
import re
import tempfile
import unittest
from pathlib import Path
REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".github" / "workflows" / "storage-conformance.yml"
spec = importlib.util.spec_from_file_location("report", REPO / "scripts" / "storage_conformance_report.py")
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)
def results(tmp: str, name: str, checks: dict, evidence: str = "conformance on a development or CI backend; not production evidence") -> Path:
    path = Path(tmp) / f"{name}.json"
    path.write_text(json.dumps({"suite": name, "evidence": evidence, "checks": checks}), encoding="utf-8")
    return path
class Report(unittest.TestCase):
    def test_passed_and_not_applicable_succeed_and_not_applicable_is_never_printed_as_passed(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, lines = report.verdict([results(tmp, "java-garage", {"operations[shared]": {"status": "PASSED"},
                                                                       "store_cross_tenant[shared]": {"status": "NOT_APPLICABLE", "reason": "no prefix policies"}})])
        self.assertEqual(code, 0)
        self.assertIn("  NOT_APPLICABLE store_cross_tenant[shared] (no prefix policies)", lines)
        self.assertFalse([l for l in lines if "PASSED store_cross_tenant" in l])
    def test_blocked_is_a_failure_and_says_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, lines = report.verdict([results(tmp, "java-seaweedfs-smoke", {"store_cross_tenant[shared]": {"status": "BLOCKED", "reason": "digest"}},
                                                  "SMOKE TEST: never release evidence")])
        self.assertEqual(code, 1)
        self.assertTrue(lines[-1].startswith("BLOCKED"))
        self.assertFalse([l for l in lines if "PASSED" in l])
    def test_a_smoke_test_is_labelled_never_release_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, lines = report.verdict([results(tmp, "java-seaweedfs-smoke", {"store_cross_tenant[shared]": {"status": "PASSED"}},
                                                  "SMOKE TEST: never release evidence")])
        self.assertEqual(code, 0)
        self.assertEqual(lines[0], "java-seaweedfs-smoke: SMOKE TEST, never release evidence")
    def test_a_missing_malformed_or_unknown_status_file_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(report.verdict([Path(tmp) / "absent.json"])[0], 1)
            bad = Path(tmp) / "bad.json"
            bad.write_text("{}", encoding="utf-8")
            self.assertEqual(report.verdict([bad])[0], 1)
            self.assertEqual(report.verdict([results(tmp, "x", {"c": {"status": "SKIPPED"}})])[0], 1)
class Workflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = WORKFLOW.read_text(encoding="utf-8")
        cls.paths = re.findall(r'^\s+- "([^"]+)"\s*$', cls.text.split("jobs:", 1)[0], re.M)
    def covered(self, path: str) -> bool:
        def match(pattern: str) -> bool:
            regex = "^" + re.escape(pattern).replace(r"\*\*", ".*").replace(r"\*", "[^/]*") + "$"
            return re.match(regex, path) is not None
        return any(match(p) for p in self.paths)
    def test_the_path_filter_covers_the_adapters_the_bootstrap_the_layout_resolvers_and_the_digests(self):
        for path in ("services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/storage/S3StorageProvider.java",
                     "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/storage/LayoutResolver.java",
                     "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/storageconfig/VaultStorageSecrets.java",
                     "services/legacy-integration/src/test/java/com/autoreliance/legacyintegration/storage/StorageConformanceGarageTest.java",
                     "services/data-readiness/app/data_readiness/storage.py",
                     "services/data-readiness/tests/test_storage_conformance.py",
                     "platform/garage/bootstrap.sh", "platform/garage/garage.toml",
                     "platform/docker-compose.yml", "DEPENDENCIES.lock.md",
                     "scripts/storage_conformance_report.py", ".github/workflows/storage-conformance.yml"):
            with self.subTest(path=path):
                self.assertTrue(self.covered(path), path)
        self.assertEqual(self.text.count("paths:"), 2, "the same filter on pull_request and push")
    def test_the_jobs_run_the_three_suites_and_the_report_on_each(self):
        for job in ("java-garage:", "python-garage:", "seaweedfs-smoke:"):
            self.assertIn(f"  {job}", self.text)
        self.assertIn("-Dtest=StorageConformanceGarageTest", self.text)
        self.assertIn("tests/test_storage_conformance.py", self.text)
        self.assertIn("-Dtest=StorageConformanceSeaweedSmokeTest", self.text)
        self.assertEqual(self.text.count("python scripts/storage_conformance_report.py"), 3)
        self.assertIn("java-seaweedfs-smoke.json", self.text)
        # Task 7.9d: the external-backend mode runs end to end on SeaweedFS in both languages, and its loaders are tested.
        for needle in ("StorageConformanceExternalSeaweedTest", "ExternalBackendTest", "tests/test_storage_conformance_external_seaweed.py",
                       "tests/test_storage_conformance_backend_file.py", "java-seaweedfs-external-mode.json", "python-seaweedfs-external-mode.json"):
            self.assertIn(needle, self.text)
        self.assertNotRegex(self.text, r"continue-on-error:\s*true", "a BLOCKED or failed run is never turned green")
if __name__ == "__main__":
    unittest.main()
