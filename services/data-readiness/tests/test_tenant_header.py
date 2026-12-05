"""Task 6.11: the tenant of a request is the tenant of the verified Internal_Principal and nothing else (Requirements 15.10 and
15.11). For every operation of the contract except the internal health probe, through the real ASGI app on PostgreSQL
(Testcontainers; fixtures of test_migrations): a bare X-Tenant-Id without a principal is a 401, a header that differs from the
principal's tenant is a 403, a matching header is only informational, and neither a header, a query parameter, nor the
body can move a request into another tenant. A platform operator has no tenant and cannot call a tenant route. All data is
fictional. Needs Docker."""
from __future__ import annotations
import pytest
from fastapi.testclient import TestClient
from app.data_readiness.main import create_app
from ingest_support import TENANT_A, TENANT_B, Signer, ingest, runtime, scalar, token, vehicle
from openapi_support import operations
from test_ingestion_api import assert_problem
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
OPS = {op: o for op, o in operations().items() if "/admin/" not in o["path"] and o["path"] != "/api/v1/data-readiness/health"}
UNKNOWN = "11111111-2222-4333-8444-555555555555"
@pytest.fixture(scope="module")
def signer():
    return Signer()
@pytest.fixture(scope="module")
def rt(migrated, signer):
    return runtime(migrated, signer)
@pytest.fixture(scope="module")
def client(rt):
    return TestClient(create_app(lambda: rt), raise_server_exceptions=False)
def call(client, op: str, headers: dict, system: str = "FICT-HDR"):
    path = OPS[op]["path"].replace("{sourceType}", "erp").replace("{ingestionId}", UNKNOWN).replace("{sourceSystem}", system)
    if OPS[op]["method"] == "post":
        return client.post(path, headers=headers, json={"sourceSystem": system, "records": [vehicle()]})
    return client.get(path, headers=headers)
def bearer(signer, tenant=TENANT_A, roles=("data-engineer",)) -> dict:
    return {"Authorization": f"Bearer {signer.token(tenant, roles)}"}
def test_the_contract_has_four_tenant_operations():
    assert set(OPS) == {"dataReadinessIngest", "dataReadinessGetIngestion", "dataReadinessListQualityReports", "dataReadinessGetQualityReport"}
@pytest.mark.parametrize("op", sorted(OPS))
def test_a_bare_tenant_header_without_a_principal_is_a_401_on_every_operation(client, op):
    for headers in ({"X-Tenant-Id": TENANT_A}, {"x-tenant-id": TENANT_B}, {"X-Tenant-Id": ""}, {"X-Tenant-Id": TENANT_A, "Authorization": "Bearer"},
                    {"X-Tenant-Id": TENANT_A, "Authorization": "Basic dXNlcjpwYXNz"}, {}):
        response = call(client, op, headers)
        assert_problem(response, 401)
@pytest.mark.parametrize("op", sorted(OPS))
def test_a_header_that_differs_from_the_principal_tenant_is_a_403_on_every_operation(client, signer, op):
    assert_problem(call(client, op, {**bearer(signer, TENANT_A), "X-Tenant-Id": TENANT_B}), 403)
    assert_problem(call(client, op, {**bearer(signer, TENANT_B), "X-Tenant-Id": TENANT_A}), 403)
    assert_problem(call(client, op, {**bearer(signer, TENANT_A), "X-Tenant-Id": "not-a-tenant"}), 403)
@pytest.mark.parametrize("op", sorted(OPS))
def test_a_matching_or_absent_header_is_accepted_and_never_chooses_the_tenant(client, signer, op):
    for headers in (bearer(signer, TENANT_A), {**bearer(signer, TENANT_A), "X-Tenant-Id": TENANT_A}):
        assert call(client, op, headers).status_code in {200, 202, 404}, op
def test_the_tenant_of_the_stored_data_is_the_principals_whatever_the_request_names(client, signer, rt):
    system = f"FICT-HDR-{token()}"
    response = client.post("/api/v1/data-readiness/ingest/erp", headers={**bearer(signer, TENANT_A), "X-Tenant-Id": TENANT_A},
                           params={"tenantId": TENANT_B, "tenant_id": TENANT_B}, json={"sourceSystem": system, "records": [vehicle()]})
    assert response.status_code == 202 and response.json()["meta"]["tenantId"] == TENANT_A
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.ingestion WHERE source_system = %s", (system,)) == 1
    assert scalar(rt, TENANT_B, f"SELECT count(*) FROM {SCHEMA}.ingestion WHERE source_system = %s", (system,)) == 0
    mismatch = client.post("/api/v1/data-readiness/ingest/erp", headers={**bearer(signer, TENANT_A), "X-Tenant-Id": TENANT_B}, json={"sourceSystem": system + "-2", "records": [vehicle()]})
    assert mismatch.status_code == 403
    for tenant in (TENANT_A, TENANT_B):
        assert scalar(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.ingestion WHERE source_system = %s", (system + "-2",)) == 0, "a rejected request stores nothing"
def test_a_query_parameter_cannot_read_another_tenants_reports(client, signer, rt):
    mine, theirs = f"FICT-HDR-A-{token()}", f"FICT-HDR-B-{token()}"
    ingest(rt, TENANT_A, [vehicle()], mine)
    ingest(rt, TENANT_B, [vehicle()], theirs)
    for params in ({}, {"tenantId": TENANT_B}, {"tenant_id": TENANT_B}, {"tenant": TENANT_B}):
        names = [r["sourceSystem"] for r in client.get("/api/v1/data-readiness/quality-reports", params={"limit": 200, **params}, headers=bearer(signer, TENANT_A)).json()["data"]]
        assert mine in names and theirs not in names, params
    assert client.get(f"/api/v1/data-readiness/quality-reports/{theirs}", params={"tenantId": TENANT_B}, headers=bearer(signer, TENANT_A)).status_code == 404
@pytest.mark.parametrize("op", sorted(OPS))
def test_a_platform_operator_without_a_tenant_cannot_call_a_tenant_route(client, signer, op):
    operator = {"Authorization": f"Bearer {signer.token(None, ('platform-operator',), targetTenantId=TENANT_A)}"}
    assert_problem(call(client, op, operator), 403)
    assert_problem(call(client, op, {**operator, "X-Tenant-Id": TENANT_A}), 403)
