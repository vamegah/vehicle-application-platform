"""Task 6.15 tests of GET /admin/v1/layout-cache/{tenantId} (admin_cache.py) on the PostgreSQL Testcontainer of test_migrations: the real
app, the real PrincipalMiddleware with Internal_Principal tokens signed by a local key, and the real audit writer on the data_readiness
outbox. Also the layout cache registry and the processId rule. All data is fictional. Needs Docker."""
from __future__ import annotations
import ast
import json
import re
import uuid
from datetime import datetime
import pytest
from fastapi.testclient import TestClient
from app.data_readiness import layout_registry
from app.data_readiness.admin_cache import AuditWriter, create_admin_app
from app.data_readiness.storage import LayoutResolver, StorageProvider, StorageSettings
from ingest_support import Signer, rows, tenant_db
from test_migrations import REPO, SCHEMA, SERVICE, database, migrated  # noqa: F401 (fixtures)
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
UNKNOWN = "99999999-8888-4777-8666-555555555555"
PROCESS = "data-readiness/storage-adapter"
TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
DEDICATED = {"storage.layout": "dedicated", "storage.layout.reason": "physical-isolation", "storage.layout.approval-ref": "DEC-2026-11-30-fictional-7",
             "storage.layout.approved-at": "2026-11-30T12:00:00Z"}
LOADED = 1796400000.0
class Vault:
    """Layout entries by tenant, counting the reads."""
    def __init__(self):
        self.reads = 0
        self.entries = {TENANT_B: (DEDICATED, 7)}
    def read(self, tenant):
        self.reads += 1
        return self.entries.get(tenant, (None, None))
@pytest.fixture(scope="module")
def signer():
    return Signer()
@pytest.fixture(scope="module")
def vault():
    return Vault()
@pytest.fixture(scope="module")
def layouts(vault):
    return LayoutResolver("dev", [TENANT_A, TENANT_B], vault.read, lambda: LOADED)
class Failing:
    def __call__(self, *args):
        raise RuntimeError("the outbox is down")
@pytest.fixture(scope="module")
def client(migrated, layouts, signer):
    return TestClient(create_admin_app(layouts, PROCESS, AuditWriter(tenant_db(migrated)), signer.verifier()), raise_server_exceptions=False)
def operator(signer, target: str | None) -> str:
    return signer.token(None, roles=("platform-operator",), **({"targetTenantId": target} if target else {}))
def call(client, tenant: str, bearer: str | None = None, method: str = "GET", **headers):
    h = {"traceparent": TRACEPARENT, **headers}
    if bearer:
        h["authorization"] = f"Bearer {bearer}"
    return client.request(method, f"/admin/v1/layout-cache/{tenant}", headers=h)
def audits(migrated, tenant: str) -> list[dict]:
    return [r[0]["payload"] for r in rows_of(migrated, tenant)]
def rows_of(migrated, tenant):
    db = tenant_db(migrated)
    return db.in_tenant_transaction(tenant, lambda conn: conn.execute(
        f"SELECT payload FROM {SCHEMA}.outbox WHERE event_type = 'audit.event.recorded' AND payload->'payload'->>'action' = 'layout-cache.read' "
        "ORDER BY created_at").fetchall())
def admin_problem(r, status: int, tenant: str | None = None) -> dict:
    assert r.status_code == status, r.text
    assert r.headers["content-type"] == "application/problem+json"
    body = r.json()
    assert body["status"] == status and body["detail"] and body["traceId"] and body["instance"].startswith("/admin/v1/layout-cache/")
    return body
def new_audits(migrated, tenant, before: int) -> list[dict]:
    return audits(migrated, tenant)[before:]
# ------------------------------------------------------------------------------------------------ allowed
def test_a_shared_tenant_gets_its_cached_layout_and_one_audit_event(migrated, client, signer):
    before = len(audits(migrated, TENANT_A))
    r = call(client, TENANT_A, operator(signer, TENANT_A))
    assert r.status_code == 200, r.text
    assert r.json() == {"data": {"process": PROCESS, "value": "shared", "reason": None, "approvalRef": None, "approvedAt": None,
                                 "vaultVersion": None, "loadedAt": r.json()["data"]["loadedAt"]},
                        "meta": {"traceId": "0af7651916cd43dd8448eb211c80319c", "tenantId": None, "targetTenantId": TENANT_A}}
    assert datetime.fromisoformat(r.json()["data"]["loadedAt"].replace("Z", "+00:00")).timestamp() == LOADED
    [audit] = new_audits(migrated, TENANT_A, before)
    assert (audit["action"], audit["result"], audit["route"], audit["targetTenantId"], audit["sourceContext"], audit["traceId"]) == (
        "layout-cache.read", "allowed", "/admin/v1/layout-cache/{tenantId}", TENANT_A, "data-readiness", "0af7651916cd43dd8448eb211c80319c")
    assert audit["operatorPrincipal"].startswith("fictional-user-")
def test_a_dedicated_tenant_gets_its_layout_with_the_reason_approval_and_vault_version(client, signer):
    data = call(client, TENANT_B, operator(signer, TENANT_B)).json()["data"]
    assert (data["value"], data["reason"], data["approvalRef"], data["approvedAt"], data["vaultVersion"]) == (
        "dedicated", "physical-isolation", "DEC-2026-11-30-fictional-7", "2026-11-30T12:00:00Z", 7)
def test_the_audit_event_is_a_valid_operator_audit_event_with_the_target_as_its_tenant(migrated, client, signer):
    from autoreliance_events import Status, validate_inbound
    call(client, TENANT_B, operator(signer, TENANT_B))
    db = tenant_db(migrated)
    [(event,)] = db.in_tenant_transaction(TENANT_B, lambda conn: conn.execute(
        f"SELECT payload FROM {SCHEMA}.outbox WHERE event_type = 'audit.event.recorded' ORDER BY created_at DESC LIMIT 1").fetchall())
    assert validate_inbound(json.dumps(event).encode()).status is Status.VALID
    assert event["tenantId"] == event["payload"]["targetTenantId"] == TENANT_B
def test_the_answer_holds_no_credential_key_or_payload_field(client, signer):
    text = call(client, TENANT_B, operator(signer, TENANT_B)).text.lower()
    for word in ("secret", "accesskey", "access_key", "arn:", "password", "token", "text", "document", "payload", "records", "uri"):
        assert word not in text.replace("traceid", ""), word
def test_the_vault_is_not_read_on_any_call(client, signer, vault):
    reads = vault.reads
    for _ in range(25):
        call(client, TENANT_A, operator(signer, TENANT_A))
        call(client, TENANT_B, operator(signer, TENANT_B))
    assert vault.reads == reads == 2, "one read per tenant, at initialization only"
# ------------------------------------------------------------------------------------------------ denied, refused, failed
def test_a_tenant_principal_is_forbidden_and_audited(migrated, client, signer):
    before = len(audits(migrated, TENANT_A))
    admin_problem(call(client, TENANT_A, signer.token(TENANT_A, roles=("data-engineer",))), 403)
    [audit] = new_audits(migrated, TENANT_A, before)
    assert (audit["result"], audit["targetTenantId"]) == ("denied", TENANT_A)
def test_an_operator_for_another_tenant_is_forbidden_and_audited_under_the_path_tenant(migrated, client, signer):
    before_a, before_b = len(audits(migrated, TENANT_A)), len(audits(migrated, TENANT_B))
    admin_problem(call(client, TENANT_A, operator(signer, TENANT_B)), 403)
    assert [a["result"] for a in new_audits(migrated, TENANT_A, before_a)] == ["denied"]
    assert new_audits(migrated, TENANT_B, before_b) == []
def test_a_tenant_header_on_an_operator_call_is_forbidden_and_audited(migrated, client, signer):
    before = len(audits(migrated, TENANT_A))
    admin_problem(call(client, TENANT_A, operator(signer, TENANT_A), **{"x-tenant-id": TENANT_A}), 403)
    assert [a["result"] for a in new_audits(migrated, TENANT_A, before)] == ["denied"]
@pytest.mark.parametrize("bearer", [None, "not-a-token"])
def test_no_or_an_invalid_principal_is_401_and_audited_as_unauthenticated(migrated, client, bearer):
    before = len(audits(migrated, TENANT_A))
    admin_problem(call(client, TENANT_A, bearer), 401)
    [audit] = new_audits(migrated, TENANT_A, before)
    assert (audit["result"], audit["operatorPrincipal"]) == ("denied", "unauthenticated")
def test_the_wrong_audience_is_401(client, signer):
    admin_problem(call(client, TENANT_A, signer.token(None, roles=("platform-operator",), audience="legacy-integration", targetTenantId=TENANT_A)), 401)
@pytest.mark.parametrize("tenant", ["not-a-uuid", TENANT_A.upper(), "0a1b2c3d4e5f4a6b8c7d9e0f1a2b3c4d"])
def test_a_malformed_tenant_is_400_before_any_principal_check(client, signer, tenant):
    admin_problem(call(client, tenant, operator(signer, TENANT_A)), 400)
    admin_problem(call(client, tenant), 400)
def test_a_tenant_this_process_did_not_load_is_404_and_audited(migrated, client, signer):
    before = len(audits(migrated, UNKNOWN))
    admin_problem(call(client, UNKNOWN, operator(signer, UNKNOWN)), 404)
    assert [a["result"] for a in new_audits(migrated, UNKNOWN, before)] == ["denied"]
def test_an_invalid_layout_entry_stops_the_process_before_the_app_is_built():
    # Task 7.12: an invalid entry no longer refuses one tenant at run time; the resolver, and so the process, does not start.
    from app.data_readiness.storage import LayoutConfigurationError
    with pytest.raises(LayoutConfigurationError):
        LayoutResolver("dev", [TENANT_A, UNKNOWN], lambda t: ({"storage.layout": "dedicated"}, 2) if t == UNKNOWN else (None, None))
@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_only_get_is_allowed(client, signer, method):
    r = call(client, TENANT_A, operator(signer, TENANT_A), method=method)
    assert r.status_code == 405 and r.headers["allow"] == "GET"
def test_a_call_that_cannot_be_audited_is_503_with_no_value(layouts, signer):
    client = TestClient(create_admin_app(layouts, PROCESS, Failing(), signer.verifier()), raise_server_exceptions=False)
    for bearer in (operator(signer, TENANT_A), signer.token(TENANT_A, roles=("data-engineer",)), None):
        body = admin_problem(call(client, TENANT_A, bearer), 503)
        assert "data" not in body
def test_the_app_serves_no_other_route(client, signer):
    for path in ("/api/v1/data-readiness/health", "/admin/v1/layout/" + TENANT_A, "/api/v1/data-readiness/ingest/erp"):
        assert client.get(path, headers={"authorization": f"Bearer {operator(signer, TENANT_A)}"}).status_code == 404
# ------------------------------------------------------------------------------------------------ registry and processId
def test_the_registry_lists_the_two_phase_1_caches_on_the_admin_cache_port():
    registry = layout_registry.load()
    assert sorted(registry) == ["data-readiness/storage-adapter", "legacy-integration/storage-adapter"]
    assert {e.base_url.rsplit(":", 1)[1] for e in registry.values()} == {"8081"}, "every cache is read on its admin-cache port"
    assert registry["data-readiness/storage-adapter"].base_url == "http://data-readiness-consumer:8081"
    assert {e.timeout_ms for e in registry.values()} == {2000}
@pytest.mark.parametrize("bad", [
    '{"caches": [{"process": "x/y", "baseUrl": "http://x:8000", "timeoutMs": 2000}]}',
    '{"caches": [{"process": "x/y", "baseUrl": "http://x:8081", "timeoutMs": 5000}]}',
    '{"caches": [{"process": "x/y", "baseUrl": "http://x:8081", "timeoutMs": 2000}, {"process": "x/y", "baseUrl": "http://x:8081", "timeoutMs": 2000}]}',
    '{"caches": [{"process": "Not An Id", "baseUrl": "http://x:8081", "timeoutMs": 2000}]}'])
def test_a_malformed_registry_is_refused(bad):
    with pytest.raises(ValueError):
        layout_registry.parse(bad)
def test_the_adapter_refuses_to_build_for_a_process_not_on_the_registry(layouts):
    settings = StorageSettings("http://fictional-store:3900", "garage", True)
    with pytest.raises(RuntimeError):
        StorageProvider(layouts, settings, lambda t: ("FICT", "FICT"), process_id="data-readiness/other-cache")
    assert StorageProvider(layouts, settings, lambda t: ("FICT", "FICT"), process_id=PROCESS).process_id == PROCESS
def test_every_python_adapter_construction_names_a_registered_process():
    """A repository check: each `StorageProvider(` call in the service passes a process_id that the registry lists (Python side)."""
    registry = layout_registry.load()
    sites = []
    for path in sorted((SERVICE / "app").rglob("*.py")) + sorted((SERVICE / "tests").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "StorageProvider":
                kw = {k.arg: k.value for k in node.keywords}
                assert "process_id" in kw, f"{path.name}:{node.lineno} builds an adapter without a process_id"
                value = kw["process_id"]
                if isinstance(value, ast.Constant):
                    sites.append((path.name, value.value))
                else:
                    assert ast.unparse(value) in {"layout_registry.PROCESS_ID", "PROCESS"}, f"{path.name}:{node.lineno}"
    assert sites and all(p in registry or p == "data-readiness/other-cache" for _, p in sites), sites
    assert layout_registry.PROCESS_ID in registry
def test_compose_does_not_publish_the_admin_cache_port_and_the_image_carries_the_registry():
    compose = (REPO / "platform" / "docker-compose.yml").read_text(encoding="utf-8")
    assert not re.search(r":8081\"", compose), "the admin-cache port is internal only"
    dockerfile = (REPO / "platform" / "deployables" / "data-platform" / "Dockerfile.data-readiness").read_text(encoding="utf-8")
    assert "COPY platform/layout-cache-registry.yaml" in dockerfile and "AUTORELIANCE_LAYOUT_CACHE_REGISTRY=/app/layout-cache-registry.yaml" in dockerfile
# ------------------------------------------------------------------------------------------------ the contract
def test_the_admin_app_serves_exactly_the_contracted_admin_operation_and_every_answer_conforms(client, layouts, signer):
    from fastapi.routing import APIRoute
    from openapi_support import errors, operations
    from test_openapi_conformance import ADMIN_PATHS
    ops = {op: o for op, o in operations().items() if o["path"] in ADMIN_PATHS}
    served = {(r.path.replace("{tenant_id}", "{tenantId}"), m.lower(), r.operation_id) for r in client.app.routes if isinstance(r, APIRoute) for m in r.methods}
    assert served == {(o["path"], o["method"], op) for op, o in ops.items()}
    (op,) = ops
    contracted = ops[op]["responses"]
    answers = [call(client, TENANT_A, operator(signer, TENANT_A)), call(client, TENANT_B, operator(signer, TENANT_B)),
               call(client, "not-a-uuid", operator(signer, TENANT_A)), call(client, TENANT_A),
               call(client, TENANT_A, signer.token(TENANT_A, roles=("data-engineer",))), call(client, UNKNOWN, operator(signer, UNKNOWN)),
               # 503: the audit record cannot be written
               call(TestClient(create_admin_app(layouts, PROCESS, Failing(), signer.verifier()), raise_server_exceptions=False), TENANT_A,
                    operator(signer, TENANT_A))]
    seen = set()
    for r in answers:
        status = str(r.status_code)
        assert status in contracted, status
        media = r.headers["content-type"].split(";")[0]
        schema = contracted[status]["content"][media]["schema"]
        assert errors(schema, r.json()) == [], (status, r.text)
        seen.add(status)
    assert seen == set(contracted), sorted(set(contracted) - seen)