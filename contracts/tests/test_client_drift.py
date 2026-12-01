"""Task 2.7: the generated-client drift check (contracts/tools/generate_clients.py) and its CI workflow.

Needs `npm ci` in contracts/ (openapi-typescript, openapi-generator-cli, Redocly) and Java 21 on PATH; a missing tool
fails, it never skips. The runner tests work on a temporary copy of the contracts and the generated clients.
"""
from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

CONTRACTS = Path(__file__).resolve().parents[1]
REPO = CONTRACTS.parent
SCRIPT = CONTRACTS / "tools" / "generate_clients.py"
WORKFLOW = REPO / ".github" / "workflows" / "client-drift.yml"


def run(*args: str, root: Path | None = None) -> subprocess.CompletedProcess:
    cmd = [sys.executable, str(SCRIPT), *args] + (["--root", str(root)] if root else [])
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")


def copy_tree(tmp: str) -> Path:
    root = Path(tmp) / "repo"
    clients = yaml.safe_load((CONTRACTS / "clients.yaml").read_text(encoding="utf-8"))["clients"]
    shutil.copytree(CONTRACTS, root / "contracts", ignore=shutil.ignore_patterns("node_modules", "__pycache__", "tests"))
    for c in clients:
        src = REPO / c["output"]
        if c["generator"] == "java":
            src = src / Path(*c["package"].split("."))
        dst = root / src.relative_to(REPO)
        dst.parent.mkdir(parents=True, exist_ok=True)
        (shutil.copytree if src.is_dir() else shutil.copy2)(src, dst)
    return root


def edit(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert old in text, f"fixture anchor missing in {path.name}: {old}"
    path.write_text(text.replace(old, new, 1), encoding="utf-8")


class CleanTree(unittest.TestCase):
    def test_committed_clients_are_up_to_date(self):
        proc = run("--check")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("generate_clients: OK", proc.stdout)


class Runner(unittest.TestCase):
    """Edit a contract without regenerating: the check fails and names the stale client; regenerating fixes it."""

    def assert_stale_then_fixed(self, root: Path, client: str, output: str) -> None:
        stale = run("--check", "--only", client, root=root)
        self.assertEqual(stale.returncode, 1, stale.stdout + stale.stderr)
        self.assertIn(f"STALE client {client} ({output})", stale.stdout)
        self.assertEqual(run("--only", client, root=root).returncode, 0)
        fixed = run("--check", "--only", client, root=root)
        self.assertEqual(fixed.returncode, 0, fixed.stdout + fixed.stderr)

    def test_gateway_path_edit_makes_the_web_client_stale(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = copy_tree(tmp)
            edit(root / "contracts/openapi/gateway.yaml", "  /api/v1/audit/records:\n", "  /api/v1/audit/entries:\n")
            self.assert_stale_then_fixed(root, "web-gateway", "apps/web/lib/api/gateway.d.ts")

    def test_sidecar_operation_edit_makes_the_java_client_stale(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = copy_tree(tmp)
            edit(root / "contracts/openapi/release-assurance-sidecar.yaml", "operationId: sidecarRankTests", "operationId: sidecarRankTestCandidates")
            self.assert_stale_then_fixed(root, "release-assurance-sidecar",
                                         "services/release-assurance/src/main/java/com/autoreliance/releaseassurance/sidecar/client")

    def test_a_hand_edit_of_generated_code_is_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = copy_tree(tmp)
            target = root / "apps/web/lib/api/gateway.d.ts"
            target.write_text(target.read_text(encoding="utf-8") + "\nexport type HandWritten = string;\n", encoding="utf-8")
            proc = run("--check", "--only", "web-gateway", root=root)
            self.assertEqual(proc.returncode, 1)
            self.assertIn("content differs", proc.stdout)


class Workflow(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
        self.ledger = (REPO / "DEPENDENCIES.lock.md").read_text(encoding="utf-8")

    def triggers(self) -> dict:
        return self.workflow.get("on", self.workflow.get(True))

    def test_path_filter_covers_the_contracts_and_the_generated_output(self):
        for event in ("pull_request", "push"):
            with self.subTest(event=event):
                paths = self.triggers()[event]["paths"]
                self.assertIn("contracts/openapi/**", paths)
                for required in ("contracts/clients.yaml", "contracts/openapitools.json", "contracts/tools/generate_clients.py",
                                 "apps/web/lib/api/**", "services/release-assurance/src/main/java/com/autoreliance/releaseassurance/sidecar/client/**"):
                    self.assertIn(required, paths)

    def ledger_version(self, name: str) -> str:
        m = re.search(rf"^\| {re.escape(name)}[^|]* \| ([^|]+) \|", self.ledger, re.M)
        self.assertIsNotNone(m, name)
        return m.group(1).strip()

    def test_tool_versions_match_the_ledger(self):
        dev = json.loads((CONTRACTS / "package.json").read_text(encoding="utf-8"))["devDependencies"]
        self.assertEqual(dev["openapi-typescript"], self.ledger_version("openapi-typescript"))
        self.assertEqual(dev["@openapitools/openapi-generator-cli"], self.ledger_version("@openapitools/openapi-generator-cli"))
        jar = json.loads((CONTRACTS / "openapitools.json").read_text(encoding="utf-8"))["generator-cli"]["version"]
        self.assertEqual(jar, self.ledger_version("openapi-generator (jar run by the CLI wrapper"))

    def test_job_runs_the_check(self):
        steps = [s.get("run", "") for job in self.workflow["jobs"].values() for s in job["steps"]]
        self.assertTrue(any("generate_clients.py --check" in s for s in steps))
        self.assertTrue(any("test_client_drift.py" in s for s in steps))

    def test_every_client_output_is_in_its_consuming_module(self):
        clients = yaml.safe_load((CONTRACTS / "clients.yaml").read_text(encoding="utf-8"))["clients"]
        self.assertEqual({c["name"] for c in clients}, {"web-gateway", "release-assurance-sidecar"})
        for c in clients:
            with self.subTest(client=c["name"]):
                self.assertTrue(c["output"].startswith(("apps/web/", "services/")))
                self.assertNotEqual(c["generator"], "python", "no Python client in Phase 1 until a consumer exists")


if __name__ == "__main__":
    unittest.main()
