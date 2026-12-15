"""Repository check of the CI workflows: a test step whose output is piped through `tee` keeps the test's exit code. In a
GitHub Actions `run` block a pipeline returns the exit code of its last command, so `test ... | tee log` passes even when the test
fails; this hid a failing spring-vault-core dependency-tree test until 2026-12-15. Every `| tee` line must be followed by
`test "${PIPESTATUS[0]}" -eq 0`, or the step must run with `set -o pipefail`. Python 3.12 standard library only.
Run: python -m unittest discover -s scripts/tests -p "test_repository_*.py"
"""
from __future__ import annotations

import re
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def unguarded_tee(text: str) -> list[int]:
    """Line numbers of `| tee` lines whose exit status is lost."""
    lines = text.splitlines()
    bad = []
    for i, line in enumerate(lines):
        if not re.search(r"\|\s*tee\b", line) or line.lstrip().startswith("#"):
            continue
        following = next((l.strip() for l in lines[i + 1:] if l.strip()), "")
        before = "\n".join(lines[max(0, i - 15):i])
        if following.startswith('test "${PIPESTATUS[0]}" -eq 0') or "set -o pipefail" in before or "pipefail" in line:
            continue
        bad.append(i + 1)
    return bad


class Workflows(unittest.TestCase):
    def test_every_piped_test_step_keeps_the_exit_code(self):
        workflows = sorted((REPO / ".github" / "workflows").glob("*.yml"))
        self.assertTrue(workflows)
        found = {w.name: unguarded_tee(w.read_text(encoding="utf-8")) for w in workflows}
        self.assertEqual({k: v for k, v in found.items() if v}, {})

    def test_the_check_finds_an_unguarded_tee_and_accepts_both_guards(self):
        self.assertEqual(unguarded_tee("run: |\n  python -m unittest 2>&1 | tee a.log\n  grep -q skipped a.log && exit 1\n"), [2])
        self.assertEqual(unguarded_tee("run: |\n  python -m unittest 2>&1 | tee a.log\n  test \"${PIPESTATUS[0]}\" -eq 0\n"), [])
        self.assertEqual(unguarded_tee("run: |\n  set -o pipefail\n  python -m unittest 2>&1 | tee a.log\n"), [])


if __name__ == "__main__":
    unittest.main()
