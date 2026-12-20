"""Task 9.1 repository check (Req 21.3): integration-intelligence is the only holder of Neo4j credentials. No other context's code or
configuration, and no configuration-assurance setting of the shared integration-config deployable, names a Neo4j credential, URI, or the
Neo4j driver.

Rules, each failing with the file named:
1. No file under another context (services/<other>/, platform/deployables/<other>/), another library than libs/java/tenancy, the Vault
   init script, or a Kubernetes manifest other than integration-config matches a Neo4j credential pattern (a NEO4J_ variable, an
   autoreliance.neo4j setting, a bolt:// or neo4j:// URI, AuthTokens, GraphDatabase.driver, or the org.neo4j.driver package).
2. In platform/docker-compose.yml only the neo4j service and integration-config match, and integration-config carries only the
   AUTORELIANCE_NEO4J_INTEGRATION_* variables of integration-intelligence.
3. In the integration-config deployable, no configuration-assurance health group includes the graph indicator, and its application.yml
   names Neo4j only as integration-intelligence's.
4. Every pom of a context, library, or deployable that depends on the tenancy library, other than integration-intelligence, excludes the
   Neo4j driver.
Python 3.12 standard library only. Run: python -m unittest discover -s scripts/tests -p "test_repository_*.py"
"""
from __future__ import annotations
import re
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
OWNER = "integration-intelligence"
# A YAML property tree "neo4j:" counts too (autoreliance:\n  neo4j:\n    uri: ...).
CREDENTIAL = re.compile(r"NEO4J_|autoreliance\.neo4j|^\s+neo4j:\s*$|\bbolt(\+s)?://|\bneo4j(\+s)?://|\bAuthTokens\b|GraphDatabase\.driver|org\.neo4j\.driver", re.M)
TEXT = {".java", ".py", ".yml", ".yaml", ".properties", ".xml", ".sh", ".toml", ".cfg", ".ini", ".json", ".env", ".hcl", ".kt", ".ts"}


def files(root: Path):
    for p in sorted(root.rglob("*")):
        if p.is_file() and p.suffix in TEXT and not any(part in {"target", "node_modules", ".venv", "__pycache__", ".pytest_cache"} for part in p.parts):
            yield p


def rule1(repo: Path) -> list[str]:
    """Files outside the owner that name a Neo4j credential, URI, or the driver."""
    roots: list[Path] = []
    roots += [d for d in sorted((repo / "services").iterdir()) if d.is_dir() and d.name != OWNER]
    deployables = repo / "platform" / "deployables"
    if deployables.is_dir():
        roots += [d for d in sorted(deployables.iterdir()) if d.is_dir() and d.name != "integration-config"]
    libs = repo / "libs"
    if libs.is_dir():
        for lang in sorted(libs.iterdir()):
            if lang.is_dir():
                roots += [d for d in sorted(lang.iterdir()) if d.is_dir() and not (lang.name == "java" and d.name == "tenancy")]
    k8s = repo / "platform" / "k8s"
    hits = []
    for root in roots:
        for p in files(root):
            text = p.read_text(encoding="utf-8", errors="replace")
            if p.name == "pom.xml":
                # An exclusion of the driver is the opposite of using it.
                text = re.sub(r"<exclusion>.*?</exclusion>", "", text, flags=re.S)
            if CREDENTIAL.search(text):
                hits.append(p.relative_to(repo).as_posix())
    if k8s.is_dir():
        for p in files(k8s):
            rel = p.relative_to(repo).as_posix()
            if "/integration-config/" not in rel and "/tests/" not in rel and CREDENTIAL.search(p.read_text(encoding="utf-8", errors="replace")):
                hits.append(rel)
    vault = repo / "platform" / "vault" / "init.sh"
    if vault.is_file() and re.search(r"(?i)neo4j", vault.read_text(encoding="utf-8")):
        hits.append(vault.relative_to(repo).as_posix())
    return hits


def compose_services(text: str) -> dict[str, str]:
    body = text.split("\nservices:\n", 1)[1].split("\nvolumes:\n", 1)[0]
    out, name, lines = {}, None, []
    for line in body.splitlines():
        m = re.match(r"^  ([a-z0-9-]+):\s*$", line)
        if m:
            if name:
                out[name] = "\n".join(lines)
            name, lines = m.group(1), []
        elif name:
            lines.append(line)
    if name:
        out[name] = "\n".join(lines)
    return out


def rule2(repo: Path) -> list[str]:
    text = "\n" + (repo / "platform" / "docker-compose.yml").read_text(encoding="utf-8").replace("\r\n", "\n")
    problems = []
    for name, block in compose_services(text).items():
        code = "\n".join(l for l in block.splitlines() if not l.strip().startswith("#"))
        if name in {"neo4j"}:
            continue
        found = sorted(set(re.findall(r"\b[A-Z0-9_]*NEO4J[A-Z0-9_]*\b", code)))
        if name == "integration-config":
            other = [v for v in found if not v.startswith("AUTORELIANCE_NEO4J_INTEGRATION_") and v != "NEO4J_PASSWORD"]
            if other:
                problems.append(f"{name}: {other}")
        elif found or re.search(r"\bbolt(\+s)?://|\bneo4j(\+s)?://", code):
            problems.append(f"{name}: {found or 'a Neo4j URI'}")
    return problems


def rule3(repo: Path) -> list[str]:
    yml = repo / "platform" / "deployables" / "integration-config" / "src" / "main" / "resources" / "application.yml"
    text = yml.read_text(encoding="utf-8").replace("\r\n", "\n")
    problems = []
    group = re.search(r"(?m)^        configuration-assurance:\n          include: (.+)$", text)
    if group and "integrationGraph" in group.group(1):
        problems.append("the configuration-assurance health group includes integrationGraph")
    for line in text.splitlines():
        if re.search(r"(?i)neo4j", line) and not re.search(r"integration-intelligence|AUTORELIANCE_NEO4J_INTEGRATION_|configuration-assurance binds none|user `neo4j`", line):
            problems.append(f"application.yml: {line.strip()}")
        if re.match(r"^\s*neo4j:", line):
            problems.append("application.yml sets a neo4j property tree outside integration-intelligence's settings")
    return problems


def rule4(repo: Path) -> list[str]:
    problems = []
    for pom in sorted(repo.rglob("pom.xml")):
        rel = pom.relative_to(repo).as_posix()
        # Contexts, libraries, and deployables; the task 1.4 dependency smoke verifier under scripts/ exercises the driver on purpose.
        if not rel.startswith(("services/", "libs/", "platform/deployables/")):
            continue
        if "/target/" in rel or rel.startswith(f"services/{OWNER}/") or rel.startswith("libs/java/tenancy/"):
            continue
        text = pom.read_text(encoding="utf-8")
        for dep in re.findall(r"<dependency>(.*?)</dependency>", text, re.S):
            if "<artifactId>tenancy</artifactId>" in dep and "<groupId>org.neo4j.driver</groupId>" not in dep:
                problems.append(f"{rel}: depends on tenancy without excluding org.neo4j.driver")
            if "<groupId>org.neo4j.driver</groupId>" in dep and "<exclusion>" not in dep:
                problems.append(f"{rel}: depends on the Neo4j driver")
    return problems


class Repository(unittest.TestCase):
    def test_no_other_context_library_or_manifest_names_a_neo4j_credential(self):
        self.assertEqual(rule1(REPO), [])

    def test_compose_gives_neo4j_settings_to_integration_intelligence_only(self):
        self.assertEqual(rule2(REPO), [])

    def test_the_shared_deployable_gives_configuration_assurance_no_neo4j_setting(self):
        self.assertEqual(rule3(REPO), [])

    def test_only_integration_intelligence_keeps_the_neo4j_driver(self):
        self.assertEqual(rule4(REPO), [])


class Fixtures(unittest.TestCase):
    """Each rule fails on a tree that breaks it."""

    def tree(self) -> Path:
        tmp = Path(tempfile.mkdtemp())
        (tmp / "services" / OWNER).mkdir(parents=True)
        (tmp / "services" / "configuration-assurance" / "src").mkdir(parents=True)
        (tmp / "libs" / "java" / "tenancy").mkdir(parents=True)
        (tmp / "platform" / "deployables" / "integration-config" / "src" / "main" / "resources").mkdir(parents=True)
        (tmp / "platform" / "deployables" / "integration-config" / "src" / "main" / "resources" / "application.yml").write_text(
            "management:\n  endpoint:\n    health:\n      group:\n        integration-intelligence:\n          include: integrationDatabase, integrationGraph\n"
            "        configuration-assurance:\n          include: configurationDatabase\n", encoding="utf-8")
        (tmp / "platform" / "docker-compose.yml").write_text(
            "services:\n  neo4j:\n    environment:\n      NEO4J_AUTH: neo4j/${NEO4J_PASSWORD:?}\n"
            "  integration-config:\n    environment:\n      AUTORELIANCE_NEO4J_INTEGRATION_URI: bolt://neo4j:7687\n"
            "      AUTORELIANCE_NEO4J_INTEGRATION_PASSWORD: ${NEO4J_PASSWORD:?}\nvolumes:\n  neo4j-data:\n", encoding="utf-8")
        return tmp

    def test_a_clean_tree_passes(self):
        t = self.tree()
        self.assertEqual(rule1(t) + rule2(t) + rule3(t) + rule4(t), [])

    def test_a_neo4j_setting_in_another_context_fails(self):
        t = self.tree()
        (t / "services" / "configuration-assurance" / "src" / "application.yml").write_text("autoreliance:\n  neo4j:\n    uri: x\n", encoding="utf-8")
        (t / "services" / "configuration-assurance" / "src" / "Graph.java").write_text("import org.neo4j.driver.Driver;\n", encoding="utf-8")
        (t / "services" / "configuration-assurance" / "pom.xml").write_text(
            "<project><exclusion><groupId>org.neo4j.driver</groupId></exclusion></project>", encoding="utf-8")
        self.assertEqual(sorted(rule1(t)), ["services/configuration-assurance/src/Graph.java",
                                            "services/configuration-assurance/src/application.yml"], "an exclusion is not a use")

    def test_a_neo4j_variable_on_another_compose_service_or_a_foreign_one_on_integration_config_fails(self):
        t = self.tree()
        compose = t / "platform" / "docker-compose.yml"
        compose.write_text(compose.read_text(encoding="utf-8").replace("volumes:\n", "  release-assurance:\n    environment:\n"
                                                                       "      NEO4J_URI: bolt://neo4j:7687\nvolumes:\n", 1), encoding="utf-8")
        self.assertEqual(len(rule2(t)), 1)
        compose.write_text(compose.read_text(encoding="utf-8").replace("      AUTORELIANCE_NEO4J_INTEGRATION_URI",
                                                                       "      AUTORELIANCE_NEO4J_CONFIGURATION_URI: x\n      AUTORELIANCE_NEO4J_INTEGRATION_URI"), encoding="utf-8")
        self.assertEqual(len(rule2(t)), 2)

    def test_the_graph_indicator_in_the_configuration_assurance_group_fails(self):
        t = self.tree()
        yml = t / "platform" / "deployables" / "integration-config" / "src" / "main" / "resources" / "application.yml"
        yml.write_text(yml.read_text(encoding="utf-8").replace("include: configurationDatabase", "include: configurationDatabase, integrationGraph"),
                       encoding="utf-8")
        self.assertEqual(rule3(t), ["the configuration-assurance health group includes integrationGraph"])

    def test_a_tenancy_dependency_without_the_driver_exclusion_fails(self):
        t = self.tree()
        (t / "services" / "configuration-assurance" / "pom.xml").write_text(
            "<project><dependencies><dependency><groupId>com.autoreliance</groupId><artifactId>tenancy</artifactId></dependency>"
            "</dependencies></project>", encoding="utf-8")
        self.assertEqual(len(rule4(t)), 1)


if __name__ == "__main__":
    unittest.main()
