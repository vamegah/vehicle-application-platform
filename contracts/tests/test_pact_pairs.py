"""Task 2.5: the Pact pair registry and its check."""
from __future__ import annotations

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import check_pact_pairs as pairs  # noqa: E402

REPO = pairs.REPO
CONTEXTS = ("data-readiness", "legacy-integration", "integration-intelligence", "configuration-assurance", "release-assurance")


def fixture(tmp: str, done: set[str]) -> Path:
    root = Path(tmp)
    (root / "contracts").mkdir()
    shutil.copy2(REPO / pairs.REGISTRY, root / pairs.REGISTRY)
    tasks = root / pairs.TASKS
    tasks.parent.mkdir(parents=True)
    tasks.write_text("".join(f"  - [{'x' if t in done else ' '}] {t} task\n" for t in ("10.6", "15.3")), encoding="utf-8")
    return root


def touch(root: Path, rel: str) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("// fixture\n", encoding="utf-8")


class Registry(unittest.TestCase):
    def setUp(self):
        self.registry = yaml.safe_load((REPO / pairs.REGISTRY).read_text(encoding="utf-8"))["pairs"]

    def test_graph_facts_pair_and_one_gateway_pair_per_context(self):
        names = [p["name"] for p in self.registry]
        self.assertTrue(any(n.startswith("configuration-assurance -> integration-intelligence") for n in names))
        for ctx in CONTEXTS:
            self.assertTrue(any(n.startswith(f"api-gateway -> {ctx} ") for n in names), ctx)

    def test_no_data_readiness_legacy_integration_pair(self):
        for p in self.registry:
            sides = p["name"].split(" (")[0]
            self.assertNotIn(sides, {"data-readiness -> legacy-integration", "legacy-integration -> data-readiness"})

    def test_repository_check_passes(self):
        problems, _ = pairs.check(REPO)
        self.assertEqual(problems, [])


class Check(unittest.TestCase):
    def test_open_tasks_are_pending_not_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            problems, pending = pairs.check(fixture(tmp, set()))
            self.assertEqual(problems, [])
            self.assertEqual(len(pending), 6)

    def test_a_done_task_without_tests_fails_and_names_the_pair_and_side(self):
        with tempfile.TemporaryDirectory() as tmp:
            problems, _ = pairs.check(fixture(tmp, {"10.6"}))
            self.assertEqual(len(problems), 2)
            self.assertTrue(all("configuration-assurance -> integration-intelligence" in p for p in problems))
            self.assertTrue(any("no consumer" in p for p in problems) and any("no provider" in p for p in problems))

    def test_a_done_task_with_both_tests_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = fixture(tmp, {"10.6"})
            touch(root, "services/configuration-assurance/src/test/java/x/GraphFactsPactConsumerTest.java")
            touch(root, "services/integration-intelligence/src/test/java/x/GraphFactsPactProviderTest.java")
            self.assertEqual(pairs.check(root)[0], [])


if __name__ == "__main__":
    unittest.main()
