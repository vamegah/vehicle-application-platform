"""Maven test for ADR-010 (task 1.4 item h).

Runs `mvn dependency:tree` on a fixture module and fails unless spring-vault-core resolves to 4.1.2 with no
managed-version conflict and no Spring Cloud Vault starter. A second route to 4.1.2 (Maven: "omitted for
duplicate") is no conflict. The `good` fixture must pass; the three bad
fixtures (4.0.x pinned, version left to the Cloud BOM, Cloud Vault starter present) must each fail.

Needs Maven and network access to Maven Central. If `mvn` is not on PATH the tests are skipped and the CI
workflow (which installs Maven) treats a skip as a failure.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "maven"
EXPECTED = "4.1.2"
MVN = shutil.which("mvn") or shutil.which("mvn.cmd")


def vault_tree_problems(fixture: str, module: str | None = None) -> list[str]:
    """Return the problems found in the dependency tree of the fixture module, or of a repository module given by its
    path from the repository root (empty means it passes). A repository module runs in the root reactor with -am, so
    its in-repository dependencies resolve without an install."""
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "tree.txt"
        args = [MVN, "-B", "-ntp", "-q", "dependency:tree", "-Dverbose", f"-DoutputFile={out}"]
        if module is None:
            work = Path(tmp) / fixture
            shutil.copytree(FIXTURES / fixture, work)
        else:
            work = Path(__file__).resolve().parents[2]
            args += ["-pl", module, "-am", "-DappendOutput=true"]
        proc = subprocess.run(args, cwd=work, capture_output=True, text=True)
        if proc.returncode != 0 or not out.exists():
            return [f"mvn dependency:tree failed: {(proc.stdout + proc.stderr)[-600:]}"]
        tree = out.read_text(encoding="utf-8")
    return tree_problems(tree)


def tree_problems(tree: str) -> list[str]:
    """The problems of a verbose dependency tree. spring-vault-core must resolve to EXPECTED everywhere. A second route to the
    same version is reported by Maven as "omitted for duplicate" and is no conflict: legacy-integration reaches spring-vault-core
    directly and through the tenancy library, both at EXPECTED. An "omitted for conflict", any other version, or the Spring
    Cloud Vault starter fails."""
    problems: list[str] = []
    versions = re.findall(r"org\.springframework\.vault:spring-vault-core:jar:([^:\s]+)", tree)
    if not versions:
        problems.append("spring-vault-core is not in the tree")
    for v in versions:
        if v != EXPECTED:
            problems.append(f"spring-vault-core resolves to {v}, expected {EXPECTED}")
    for line in tree.splitlines():
        if "spring-vault-core" not in line:
            continue
        if "omitted for conflict" in line:
            problems.append(f"spring-vault-core conflict: {line.strip()}")
        elif "omitted for duplicate" in line and f"spring-vault-core:jar:{EXPECTED}:" not in line:
            problems.append(f"spring-vault-core duplicate at another version: {line.strip()}")
    if "spring-cloud-starter-vault-config" in tree:
        problems.append("spring-cloud-starter-vault-config is present")
    return problems


class TreeRules(unittest.TestCase):
    """The rules of tree_problems on verbose tree lines (no Maven needed)."""
    LINE = "+- org.springframework.vault:spring-vault-core:jar:{v}:compile"

    def test_one_route_at_the_expected_version_passes(self):
        self.assertEqual(tree_problems(self.LINE.format(v=EXPECTED)), [])

    def test_a_second_route_to_the_same_version_passes(self):
        # legacy-integration: directly and through the tenancy library, both 4.1.2 (Maven: "omitted for duplicate").
        tree = self.LINE.format(v=EXPECTED) + "\n|  \\- (org.springframework.vault:spring-vault-core:jar:" + EXPECTED + ":compile - omitted for duplicate)"
        self.assertEqual(tree_problems(tree), [])

    def test_a_conflict_another_version_or_the_cloud_starter_fails(self):
        conflict = self.LINE.format(v=EXPECTED) + "\n|  \\- (org.springframework.vault:spring-vault-core:jar:4.0.2:compile - omitted for conflict with 4.1.2)"
        self.assertTrue(any("conflict" in p for p in tree_problems(conflict)), tree_problems(conflict))
        self.assertTrue(tree_problems(self.LINE.format(v="4.0.2")))
        self.assertTrue(tree_problems(self.LINE.format(v=EXPECTED) + "\n+- org.springframework.cloud:spring-cloud-starter-vault-config:jar:5.0.0"))
        self.assertEqual(tree_problems(""), ["spring-vault-core is not in the tree"])


@unittest.skipUnless(MVN, "mvn is not on PATH")
class VaultDependencyTree(unittest.TestCase):
    def test_good_fixture_resolves_4_1_2_with_no_conflict(self):
        self.assertEqual(vault_tree_problems("good"), [])

    def test_fixture_with_4_0_x_fails(self):
        problems = vault_tree_problems("vault-4-0-x")
        self.assertTrue(any("4.0.5" in p for p in problems), problems)

    def test_fixture_leaving_version_to_cloud_bom_fails(self):
        problems = vault_tree_problems("vault-managed-by-cloud")
        self.assertTrue(any("expected 4.1.2" in p for p in problems), problems)

    def test_fixture_with_cloud_vault_starter_fails(self):
        problems = vault_tree_problems("vault-starter")
        self.assertTrue(any("spring-cloud-starter-vault-config" in p for p in problems), problems)

    def test_every_repository_module_that_uses_vault_resolves_4_1_2(self):
        # Task 1.4 (h) for real modules: libs/java/tenancy is the first (task 4.4). Fixtures and verification excluded.
        repo = Path(__file__).resolve().parents[2]
        modules = sorted(pom.parent for root in ("libs", "services", "platform") for pom in (repo / root).rglob("pom.xml")
                         if "spring-vault-core" in pom.read_text(encoding="utf-8") and "target" not in pom.parts)
        self.assertIn(repo / "libs" / "java" / "tenancy", modules)
        for module in modules:
            rel = module.relative_to(repo).as_posix()
            with self.subTest(module=rel):
                self.assertEqual(vault_tree_problems(module.name, rel), [])

    def test_smoke_module_resolves_vault_4_1_2(self):
        smoke = Path(__file__).resolve().parents[1] / "verification" / "dependency-smoke"
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "tree.txt"
            proc = subprocess.run([MVN, "-B", "-ntp", "-q", "dependency:tree", f"-DoutputFile={out}"], cwd=smoke, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stdout[-600:] + proc.stderr[-600:])
            tree = out.read_text(encoding="utf-8")
        self.assertIn("org.springframework.vault:spring-vault-core:jar:4.1.2", tree)
        self.assertNotIn("spring-cloud-starter-vault-config", tree)
        self.assertIn("software.amazon.awssdk:s3:jar:2.59.10", tree)
        self.assertNotIn("com.fasterxml.jackson.core:jackson-databind", tree)


if __name__ == "__main__":
    unittest.main()
