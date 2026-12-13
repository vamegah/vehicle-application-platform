"""Task 7.12 repository check: the storage layout entry lives at `kv/tenants/<tenantId>/storage/layout` (tenant-scoped, beside the
tenant's storage credentials, read-only for the services) and never at `kv/storage/layout/<tenantId>`. No committed code or
configuration file may contain the string `kv/storage/layout`. Markdown (the spec and docs name the forbidden path to forbid it) and
this test are out of scope. Python 3.12 standard library only.
Run: python -m unittest discover -s scripts/tests -p "test_repository_*.py"
"""
from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FORBIDDEN = "kv/storage/layout"
SELF = Path(__file__).resolve()


def violations(root: Path, files: list[Path]) -> list[str]:
    hits = []
    for path in files:
        if path.suffix == ".md" or path.resolve() == SELF or not path.is_file() or path.stat().st_size > 2_000_000:
            continue
        if FORBIDDEN in path.read_text(encoding="utf-8", errors="replace"):
            hits.append(path.relative_to(root).as_posix())
    return hits


def committed_files() -> list[Path]:
    out = subprocess.run(["git", "-C", str(REPO), "ls-files", "-z"], capture_output=True, check=True).stdout
    return [REPO / name for name in out.decode("utf-8").split("\0") if name]


class StorageLayoutPath(unittest.TestCase):
    def test_no_code_or_configuration_names_the_untenanted_layout_path(self):
        self.assertEqual(violations(REPO, committed_files()), [])

    def test_the_check_finds_the_path_in_code_and_ignores_markdown(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "a.py").write_text('PATH = "kv/storage/layout/" + tenant\n', encoding="utf-8")
            (root / "b.yaml").write_text("layout: kv/tenants/x/storage/layout\n", encoding="utf-8")
            (root / "c.md").write_text("never kv/storage/layout/<tenantId>\n", encoding="utf-8")
            self.assertEqual(violations(root, sorted(root.iterdir())), ["a.py"])


if __name__ == "__main__":
    unittest.main()
