"""Task 7.18 repository check: the data-path rule of ADR-024. No HTTP client in any service targets another bounded context, except
the one registered /admin/* cache-read client of legacy-integration, which may call only GET /admin/v1/layout-cache/{tenantId} on the
processes of platform/layout-cache-registry.yaml (built by task 7.15; until then the tree holds no such client and the rule for it is
already in force).

Two rules, each failing with the file named:
1. Allowlist (fail closed): an HTTP client (the JDK HttpClient, HttpURLConnection, Spring RestClient, WebClient, RestTemplate, an HTTP
   interface, OkHttp, the Apache HttpClient, the AWS SDK, requests, httpx, aiohttp, urllib.request, http.client) may appear in main code
   only in a listed place, each with its stated target. A client anywhere else fails, even when its target cannot be told.
2. Target scan: no file of a context's main code or configuration names another context: an /api/v1/<other context>/ path, a URL of
   another context's deployable host, or a base-URL setting named after another context; no client file names an /admin/ path other
   than the cache route; and no generated client (contracts/clients.yaml) whose output is in a service is generated from another
   context's contract (an admin.yaml client only in legacy-integration, with exactly the getLayoutCache operation).
Not flagged: the api-gateway (gateway-to-service routing), the gRPC contracts, and the call from the Test_Selector to the inference
sidecar of the same release-assurance context. Python 3.12 standard library only.
Run: python -m unittest discover -s scripts/tests -p "test_repository_*.py"
"""
from __future__ import annotations

import os
import re
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]

# The bounded contexts, the deployable hosts each runs as (compose service names), and the API path segment of each.
CONTEXTS = {
    "data-readiness": {"hosts": ["data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer",
                                 "data-readiness-migrate"], "api": ["data-readiness"]},
    "legacy-integration": {"hosts": ["legacy-integration", "storage-provision"], "api": ["legacy-integration"]},
    "integration-intelligence": {"hosts": ["integration-config"], "api": ["integration-intelligence"]},
    "configuration-assurance": {"hosts": ["integration-config"], "api": ["configuration-assurance"]},
    "release-assurance": {"hosts": ["release-assurance", "release-assurance-sidecar"], "api": ["release-assurance"]},
    "audit-sink": {"hosts": ["audit-sink"], "api": ["audit"]},
    "api-gateway": {"hosts": ["api-gateway"], "api": ["api-gateway"]},
}
# Gateway-to-service routing is not service-initiated cross-context HTTP.
NOT_SCANNED = {"api-gateway"}
# The contract each OpenAPI file belongs to, for generated clients.
CONTRACT_OWNER = {
    "contracts/openapi/data-readiness.yaml": "data-readiness", "contracts/openapi/legacy-integration.yaml": "legacy-integration",
    "contracts/openapi/integration-intelligence.yaml": "integration-intelligence",
    "contracts/openapi/configuration-assurance.yaml": "configuration-assurance",
    "contracts/openapi/release-assurance.yaml": "release-assurance", "contracts/openapi/release-assurance-sidecar.yaml": "release-assurance",
    "contracts/openapi/audit-sink.yaml": "audit-sink", "contracts/openapi/api-gateway.yaml": "api-gateway",
    "contracts/openapi/gateway.yaml": "api-gateway", "contracts/openapi/admin.yaml": "admin",
}
CACHE_ROUTE = "/admin/v1/layout-cache/"
CACHE_OPERATION = "getLayoutCache"
# The one allowed cross-context client (task 7.15): its package, and the only operation it may call.
CACHE_READ_CLIENT = "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/readback/"
CACHE_READ_TARGET = "GET /admin/v1/layout-cache/{tenantId} on the processes of platform/layout-cache-registry.yaml"
# Every other place an HTTP client may be, and what it calls. None of these is another bounded context.
ALLOWED = {
    "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/connector/ci/":
        "the tenant's own CI systems (Azure DevOps, Jenkins; task 7.3c)",
    "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/provision/":
        "the object store's admin API (Garage admin API v2; storage-provision, task 7.12b)",
    "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/storage/":
        "the object store (S3) and AWS KMS (tasks 7.7, 7.10)",
    "services/release-assurance/src/main/java/com/autoreliance/releaseassurance/sidecar/":
        "the inference sidecar of the same release-assurance context (generated client)",
    "libs/java/observability/src/main/java/com/autoreliance/observability/":
        "tracing instrumentation of a client; it targets nothing",
    CACHE_READ_CLIENT: CACHE_READ_TARGET,
}
# The JDK client classes only: java.net.http.HttpTimeoutException (mapped to 504 by the api library) is not a client.
JAVA_CLIENT = re.compile(r"(?m)^\s*import\s+(java\.net\.http\.(HttpClient|HttpRequest|WebSocket|\*)|java\.net\.HttpURLConnection|org\.springframework\.web\.client\.|"
                         r"org\.springframework\.web\.reactive\.function\.client\.|org\.springframework\.web\.service\.|okhttp3\.|"
                         r"org\.apache\.hc\.client5\.|software\.amazon\.awssdk\.)|\bjava\.net\.http\.HttpClient\b|\bnew\s+RestTemplate\b|"
                         r"\bRestClient\.(create|builder)\b|\bWebClient\.(create|builder)\b")
PYTHON_CLIENT = re.compile(r"(?m)^\s*(import|from)\s+(requests|httpx|aiohttp|urllib\.request|http\.client)\b|"
                           r"\burllib\.request\.urlopen\b")
OTHER_METHOD = re.compile(r"\.(POST|PUT|PATCH|DELETE|method)\s*\(|\"(POST|PUT|PATCH|DELETE)\"|HttpMethod\.(POST|PUT|PATCH|DELETE)")


@dataclass(frozen=True)
class Violation:
    path: str
    reason: str

    def __str__(self) -> str:
        return f"{self.path}: {self.reason}"


def context_of(rel: str) -> str | None:
    parts = rel.split("/")
    return parts[1] if len(parts) > 2 and parts[0] == "services" and parts[1] in CONTEXTS else None


def main_files(root: Path) -> list[Path]:
    """Main code and configuration of the services and the libraries; tests, fixtures, and build output are out of scope."""
    skip = {"test", "tests", "target", ".venv", "node_modules", "__pycache__", "migrations", "build", "dist", ".pytest_cache"}
    out = []
    for base in ("services", "libs"):
        for directory, dirs, names in os.walk(root / base):
            dirs[:] = sorted(d for d in dirs if d not in skip and not d.startswith("."))
            for name in sorted(names):
                p = Path(directory) / name
                if p.suffix in {".java", ".py", ".yml", ".yaml", ".properties", ".toml"}:
                    out.append(p)
    return out


def is_client(path: Path, text: str) -> bool:
    if path.suffix == ".java":
        return bool(JAVA_CLIENT.search(text))
    if path.suffix == ".py":
        return bool(PYTHON_CLIENT.search(text))
    return False


def allowed_place(rel: str) -> str | None:
    return next((prefix for prefix in ALLOWED if rel.startswith(prefix)), None)


def foreign_references(own: str, text: str) -> list[str]:
    """What the text names of the other contexts: their API paths, deployable URLs, and base-URL settings."""
    own_hosts = set(CONTEXTS[own]["hosts"])
    found = []
    for other, info in CONTEXTS.items():
        if other == own:
            continue
        for api in info["api"]:
            if f"/api/v1/{api}/" in text:
                found.append(f"/api/v1/{api}/ ({other})")
        for host in info["hosts"]:
            if host in own_hosts:
                continue  # a deployable shared by two contexts (integration-config)
            if re.search(rf"(?i)\b[a-z]+://{re.escape(host)}(?![a-z0-9-])", text):
                found.append(f"a URL of {host} ({other})")
        key = re.escape(other).replace(r"\-", "[-_.]?")
        if re.search(rf"(?i){key}[-_.]?(base[-_.]?)?(url|uri|endpoint|host)\b", text):
            found.append(f"a base-URL setting for {other}")
    return found


def violations(root: Path) -> list[Violation]:
    out: list[Violation] = []
    for path in main_files(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8", errors="replace")
        own = context_of(rel)
        client = is_client(path, text)
        if client and allowed_place(rel) is None:
            out.append(Violation(rel, "an HTTP client outside the listed places (data-path rule, ADR-024)"))
        if own is not None and own not in NOT_SCANNED:
            for ref in foreign_references(own, text):
                out.append(Violation(rel, f"names another bounded context: {ref}"))
        if client:
            admin_paths = set(re.findall(r"/admin/v[0-9]+/[a-z0-9-]+/", text)) - {CACHE_ROUTE}
            if admin_paths:
                out.append(Violation(rel, f"an HTTP client names an /admin/ path other than the cache route: {sorted(admin_paths)}"))
        if rel.startswith(CACHE_READ_CLIENT):
            if CACHE_ROUTE not in text and client:
                out.append(Violation(rel, "the cache-read client names no cache route"))
            if re.search(r"/api/v[0-9]+/", text):
                out.append(Violation(rel, "the cache-read client names an /api/ path"))
            if re.search(r"(?i)\bhttps?://", text):
                out.append(Violation(rel, "the cache-read client has a literal host; its base URLs come from the registry"))
            if OTHER_METHOD.search(text):
                out.append(Violation(rel, "the cache-read client uses a method other than GET"))
    out.extend(generated_client_violations(root))
    return out


def generated_clients(root: Path) -> list[dict]:
    """The entries of contracts/clients.yaml (a flat list of `- key: value` maps, read with the standard library)."""
    path = root / "contracts" / "clients.yaml"
    if not path.is_file():
        return []
    entries, current = [], None
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#") or line.startswith("clients:"):
            continue
        m = re.match(r"^\s*(-\s+)?([a-z][a-z0-9-]*):\s*(.*?)\s*$", line)
        if not m:
            continue
        if m.group(1):
            current = {}
            entries.append(current)
        if current is not None:
            value = m.group(3)
            if value.startswith("[") and value.endswith("]"):
                current[m.group(2)] = [v.strip().strip("'\"") for v in value[1:-1].split(",") if v.strip()]
            else:
                current[m.group(2)] = value.strip("'\"")
    return entries


def generated_client_violations(root: Path) -> list[Violation]:
    out = []
    for entry in generated_clients(root):
        output, source = entry.get("output", ""), entry.get("input", "")
        consumer = context_of(output)
        if consumer is None:
            continue  # apps/web calls the gateway, not a context
        owner = CONTRACT_OWNER.get(source)
        where = f"contracts/clients.yaml ({entry.get('name', '?')})"
        if owner is None:
            out.append(Violation(where, f"a generated client from an unknown contract {source}"))
        elif owner == "admin":
            if consumer != "legacy-integration" or entry.get("operations") != [CACHE_OPERATION]:
                out.append(Violation(where, f"an admin client may be generated only in legacy-integration with operations [{CACHE_OPERATION}]"))
        elif owner != consumer:
            out.append(Violation(where, f"{consumer} has a generated client for {owner}"))
    return out


def allowed_clients(root: Path) -> list[str]:
    """The cross-context clients the tree holds: the cache-read client, when task 7.15 has added it."""
    found = []
    for path in main_files(root):
        rel = path.relative_to(root).as_posix()
        if rel.startswith(CACHE_READ_CLIENT) and is_client(path, path.read_text(encoding="utf-8", errors="replace")):
            found.append(f"{rel}: {CACHE_READ_TARGET}")
    for entry in generated_clients(root):
        if CONTRACT_OWNER.get(entry.get("input", "")) == "admin" and context_of(entry.get("output", "")) == "legacy-integration":
            found.append(f"contracts/clients.yaml ({entry.get('name')}): {CACHE_READ_TARGET}")
    return found


# ------------------------------------------------------------------------------------------------ the tests
class CrossContextHttp(unittest.TestCase):
    def test_the_tree_has_no_cross_context_http_client(self):
        found = violations(REPO)
        self.assertEqual([str(v) for v in found], [])

    def test_the_allowed_client_and_its_single_operation_are_listed(self):
        clients = allowed_clients(REPO)
        print("\ncross-context HTTP clients allowed by the data-path rule (ADR-024):")
        for prefix, target in ALLOWED.items():
            print(f"  {prefix} -> {target}")
        print(f"  present: {clients or ['none yet (task 7.15 adds the cache-read client)']}")
        self.assertLessEqual(len([c for c in clients if not c.startswith("contracts/")]), 1 if clients else 0)
        self.assertEqual(CACHE_READ_TARGET.split(" on ")[0], "GET /admin/v1/layout-cache/{tenantId}")


def fixture(files: dict[str, str]) -> Path:
    root = Path(tempfile.mkdtemp(prefix="cross-context-http-"))
    for rel, text in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text, encoding="utf-8")
    return root


LI = "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/"
DR = "services/data-readiness/app/data_readiness/"
CLEAN = {
    LI + "storage/S3StorageProvider.java": "package x;\nimport software.amazon.awssdk.services.s3.S3Client;\nclass S3StorageProvider {}\n",
    LI + "connector/ci/CiHttp.java": "package x;\nimport java.net.http.HttpClient;\nclass CiHttp {}\n",
    LI + "web/Api.java": "package x;\n@GetMapping(\"/api/v1/legacy-integration/connectors\")\nclass Api {}\n",
    "services/release-assurance/src/main/java/com/autoreliance/releaseassurance/sidecar/client/ApiClient.java":
        "package x;\nimport java.net.http.HttpClient;\nclass ApiClient { String base = \"http://release-assurance-sidecar:8000\"; }\n",
    "services/release-assurance/src/main/resources/application.yml": "sidecar:\n  url: http://release-assurance-sidecar:8000\n",
    "services/api-gateway/src/main/resources/application.yml": "routes:\n  - uri: http://data-readiness-api:8000\n    path: /api/v1/data-readiness/**\n",
    DR + "main.py": "from fastapi import FastAPI\napp = FastAPI()\n@app.get('/api/v1/data-readiness/health')\ndef h(): ...\n",
    "contracts/clients.yaml": "clients:\n  - name: release-assurance-sidecar\n    generator: java\n    input: contracts/openapi/release-assurance-sidecar.yaml\n"
                              "    output: services/release-assurance/src/main/java\n  - name: web-gateway\n    generator: typescript\n"
                              "    input: contracts/openapi/gateway.yaml\n    output: apps/web/lib/api/gateway.d.ts\n",
}
CACHE_CLIENT = ("package x;\nimport java.net.http.HttpClient;\nimport java.net.http.HttpRequest;\nclass LayoutCacheClient {\n"
                "  HttpRequest r(String base, String t) { return HttpRequest.newBuilder(java.net.URI.create(base + \"/admin/v1/layout-cache/\" + t))"
                ".GET().build(); }\n}\n")


class Fixtures(unittest.TestCase):
    def assert_fails(self, extra: dict[str, str], file: str):
        found = violations(fixture({**CLEAN, **extra}))
        self.assertTrue(found, "the fixture must fail")
        self.assertIn(file, {v.path for v in found}, [str(v) for v in found])

    def test_the_clean_tree_passes(self):
        self.assertEqual([str(v) for v in violations(fixture(CLEAN))], [])

    def test_the_clean_tree_with_the_cache_read_client_passes_and_lists_it(self):
        root = fixture({**CLEAN, CACHE_READ_CLIENT + "LayoutCacheClient.java": CACHE_CLIENT})
        self.assertEqual([str(v) for v in violations(root)], [])
        self.assertEqual(allowed_clients(root), [CACHE_READ_CLIENT + "LayoutCacheClient.java: " + CACHE_READ_TARGET])

    def test_an_extra_rest_client_aimed_at_data_readiness_fails(self):
        f = LI + "document/DataReadinessClient.java"
        self.assert_fails({f: "package x;\nimport org.springframework.web.client.RestClient;\nclass C { RestClient c = RestClient.create("
                              "\"http://data-readiness-api:8000\"); String p = \"/api/v1/data-readiness/ingest/erp\"; }\n"}, f)

    def test_a_path_of_another_context_with_a_configured_base_url_fails(self):
        # No host literal: the base URL comes from configuration, but the path names data-readiness.
        f = LI + "storage/Forward.java"
        self.assert_fails({f: "package x;\nclass Forward { String path(String base) { return base + \"/api/v1/data-readiness/ingest/erp\"; } }\n"}, f)

    def test_an_extra_requests_call_aimed_at_legacy_integration_fails(self):
        f = DR + "fetch.py"
        self.assert_fails({f: "import requests\n\ndef runs():\n    return requests.get('http://legacy-integration:8080"
                              "/api/v1/legacy-integration/connectors')\n"}, f)

    def test_a_generated_client_for_another_context_fails(self):
        clients = CLEAN["contracts/clients.yaml"] + ("  - name: dr-from-li\n    generator: java\n    input: contracts/openapi/data-readiness.yaml\n"
                                                    "    output: services/legacy-integration/src/main/java\n")
        self.assert_fails({"contracts/clients.yaml": clients}, "contracts/clients.yaml (dr-from-li)")

    def test_an_admin_client_with_another_operation_or_in_another_context_fails(self):
        for operations, output in (("[getLayoutCache, getTenantLayoutReadback]", "services/legacy-integration/src/main/java"),
                                   ("[getLayoutCache]", "services/data-readiness/app")):
            clients = CLEAN["contracts/clients.yaml"] + (f"  - name: admin-cache\n    generator: java\n    input: contracts/openapi/admin.yaml\n"
                                                        f"    output: {output}\n    operations: {operations}\n")
            self.assert_fails({"contracts/clients.yaml": clients}, "contracts/clients.yaml (admin-cache)")

    def test_a_cache_read_client_that_adds_a_second_operation_fails(self):
        f = CACHE_READ_CLIENT + "LayoutCacheClient.java"
        for extra in ("  String refresh(String t) { return \"/admin/v1/layout/\" + t + \"/refresh\"; }\n",
                      "  Object p = HttpRequest.newBuilder().POST(HttpRequest.BodyPublishers.noBody());\n",
                      "  String other = \"/api/v1/data-readiness/ingest/erp\";\n",
                      "  String host = \"http://data-readiness-consumer:8081\";\n",
                      # a literal host that names no context: only the registry may supply base URLs
                      "  String host = \"http://10.0.0.7:8081\";\n"):
            with self.subTest(extra=extra.strip()):
                self.assert_fails({f: CACHE_CLIENT.replace("\n}\n", "\n" + extra + "}\n")}, f)

    def test_an_http_exception_type_alone_is_not_a_client(self):
        root = fixture({**CLEAN, "libs/java/api/src/main/java/com/autoreliance/api/Problems.java":
                        "package x;\nimport java.net.http.HttpTimeoutException;\nclass Problems {}\n"})
        self.assertEqual([str(v) for v in violations(root)], [])

    def test_a_client_in_a_package_that_is_not_listed_fails(self):
        f = LI + "extraction/Notifier.java"
        self.assert_fails({f: "package x;\nimport java.net.http.HttpClient;\nclass Notifier {}\n"}, f)
        g = DR + "notify.py"
        self.assert_fails({g: "import httpx\n"}, g)

    def test_a_base_url_for_another_context_in_a_configuration_file_fails(self):
        f = "services/legacy-integration/src/main/resources/application.yml"
        self.assert_fails({f: "autoreliance:\n  data-readiness:\n    base-url: http://data-readiness-api:8000\n"}, f)
        g = "services/release-assurance/src/main/resources/application.yml"
        self.assert_fails({g: "integration-intelligence.endpoint: x\n"}, g)


if __name__ == "__main__":
    unittest.main()
