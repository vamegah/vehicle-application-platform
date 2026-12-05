"""Task 6.11 repository test (no database, no Docker): data-readiness is independent of legacy-integration (ADR-008, ADR-024).
It has no HTTP client, URL, host, base-URL setting, generated client, or schema access for legacy-integration; it imports no
HTTP client library (the only network clients are Kafka, PostgreSQL, Redis, and Vault through hvac); neither its compose services
nor its Kubernetes workloads depend on or name legacy-integration; and no generated client of contracts/clients.yaml points at it.
Data reaches data-readiness only as Kafka events (tasks 6.12 and 6.13)."""
from __future__ import annotations
import ast
import re
from pathlib import Path
import yaml
SERVICE = Path(__file__).resolve().parents[1]
REPO = SERVICE.parents[1]
SKIPPED = {".venv", "__pycache__", ".hypothesis", ".pytest_cache"}
HTTP_CLIENTS = {"requests", "httpx", "aiohttp", "urllib3", "http", "httplib2", "pycurl", "websockets", "grpc", "socket"}
FORBIDDEN = [
    (re.compile(r"(?i)legacy[-_]integration\s*[:/]\s*\d"), "a host and port"),
    (re.compile(r"(?i)https?://[^\s'\"]*legacy"), "a URL"),
    (re.compile(r"(?i)LEGACY_?INTEGRATION_?(URL|URI|HOST|BASE|ENDPOINT|ADDR|PORT)"), "a connection setting"),
    (re.compile(r"(?i)legacy[-_]?integration[-_]?(client|api|sdk|stub)"), "a client"),
    (re.compile(r"LegacyIntegration"), "a client class"),
    (re.compile(r"(?i)/api/v1/legacy-integration"), "a route of the other context"),
]
def own_files():
    for path in sorted(SERVICE.rglob("*")):
        if path.is_file() and not (set(path.relative_to(SERVICE).parts) & SKIPPED) and ".egg-info" not in str(path) \
                and path.suffix in {".py", ".toml", ".ini", ".txt", ".md", ".yaml", ".yml", ".cfg", ".mako", ".json"}:
            yield path
def test_no_file_of_the_service_holds_a_url_host_setting_or_client_for_legacy_integration():
    offenders = []
    for path in own_files():
        if path == Path(__file__).resolve():
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), start=1):
            offenders += [f"{path.relative_to(REPO)}:{number}: {what}: {line.strip()[:100]}" for pattern, what in FORBIDDEN if pattern.search(line)]
    assert offenders == []
def test_the_service_code_imports_no_http_client_library():
    offenders = []
    for path in sorted((SERVICE / "app").rglob("*.py")) + sorted((SERVICE / "migrations").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) and not node.level else []
            offenders += [f"{path.relative_to(REPO)}:{node.lineno}: import {n}" for n in names if n.split(".")[0] in HTTP_CLIENTS]
    assert offenders == []
def test_the_service_never_reads_the_legacy_integration_schema_or_role():
    pattern = re.compile(r"(?i)\blegacy_integration(_relay)?\b")
    offenders = [f"{path.relative_to(REPO)}:{n}: {line.strip()[:100]}" for path in (SERVICE / "app").rglob("*.py")
                 for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1) if pattern.search(line)]
    assert offenders == []
def compose_services() -> dict:
    return yaml.safe_load((REPO / "platform" / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
def test_no_data_readiness_compose_service_depends_on_or_names_legacy_integration():
    for name, service in compose_services().items():
        if not name.startswith("data-readiness"):
            continue
        assert "legacy-integration" not in (service.get("depends_on") or {}), name
        text = yaml.safe_dump(service)
        assert not re.search(r"(?i)legacy[-_]integration", text), f"{name} names legacy-integration"
def test_no_data_readiness_kubernetes_workload_names_legacy_integration():
    for path in sorted((REPO / "platform" / "k8s" / "base" / "data-platform").glob("data-readiness-*.yaml")):
        assert not re.search(r"(?i)legacy[-_]integration", path.read_text(encoding="utf-8")), path.name
def test_the_generated_clients_have_no_consumer_in_data_readiness_and_none_for_legacy_integration():
    clients = yaml.safe_load((REPO / "contracts" / "clients.yaml").read_text(encoding="utf-8"))
    text = yaml.safe_dump(clients)
    assert "data-readiness" not in text and "legacy-integration" not in text.replace("legacy-integration-admin", "")
def test_the_ingest_contract_has_no_server_or_operation_that_calls_the_other_context():
    contract = yaml.safe_load((REPO / "contracts" / "openapi" / "data-readiness.yaml").read_text(encoding="utf-8"))
    assert all("legacy" not in s["url"] for s in contract.get("servers", []))
    assert not [p for p in contract["paths"] if "legacy" in p]
