"""Task 6.11: the data-readiness REST API conforms to contracts/openapi/data-readiness.yaml (Requirements 12.9 to 12.11, 15.10).
The real ASGI app runs on PostgreSQL (Testcontainers; fixtures of test_migrations). For every operation the contract defines,
the test makes a request for each response status the service can produce, then checks the status, the media type, and the
whole body against the response schema of the contract (the { data, meta } envelope, the problem+json body, the cursor page).
It also checks that the implemented routes, operation IDs, roles, and limits are the contract's. No broker is involved.
All data is fictional. Needs Docker."""
from __future__ import annotations
import json
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
import pytest
from app.data_readiness import api, can_log
from app.data_readiness.ingest_schema import MAX_BODY_BYTES, MAX_RECORDS, SOURCE_SYSTEM, SOURCE_TYPES
from app.data_readiness.main import create_app
from autoreliance_api import paging
from can_fixtures import DBC, build_mdf, standard_log
from ingest_support import TENANT_A, TENANT_B, Signer, component, ingest, runtime, token, vehicle
from openapi_support import CONTRACT, errors, operations, resolve
from test_ingestion_api import auth
from test_migrations import database, migrated  # noqa: F401 (fixtures)
OPS = operations()
NOT_PRODUCED_HERE = {"503", "504"}  # a health probe that is down, and a dependency that times out: not reproducible in a test
ADMIN_PATHS = {"/admin/v1/layout-cache/{tenantId}"}  # served by the admin-cache app on 8081, not by the API (test_admin_cache.py)
ROLES = {"dataReadinessIngest": api.INGEST_ROLES, "dataReadinessGetIngestion": api.READ_ROLES,
         "dataReadinessListQualityReports": api.READ_ROLES, "dataReadinessGetQualityReport": api.READ_ROLES}
@pytest.fixture(scope="module")
def signer():
    return Signer()
@pytest.fixture(scope="module")
def rt(migrated, signer):
    return runtime(migrated, signer)
@pytest.fixture(scope="module")
def client(rt):
    return TestClient(create_app(lambda: rt), raise_server_exceptions=False)
def normalize(path: str) -> str:
    import re
    return re.sub(r"\{[^}]+\}", "{}", path)
# ---------------------------------------------------------------------------------------------- the surface
def test_the_implemented_routes_are_exactly_the_contracted_ones(client):
    app = client.app
    implemented = {(normalize(r.path), m.lower(), r.operation_id) for r in app.routes if isinstance(r, APIRoute) for m in r.methods}
    contracted = {(normalize(o["path"]), o["method"], op) for op, o in OPS.items() if o["path"] not in ADMIN_PATHS}
    assert implemented == contracted
    assert {o["path"] for o in OPS.values()} - ADMIN_PATHS == {o["path"] for o in OPS.values() if o["path"] not in ADMIN_PATHS}
def test_the_roles_of_each_operation_are_the_contracted_roles():
    for operation, roles in ROLES.items():
        assert OPS[operation]["roles"] == set(roles), operation
def test_the_service_limits_are_the_contract_limits():
    schemas = CONTRACT["components"]["schemas"]
    batch, record = schemas["SourceRecordBatch"], schemas["SourceRecord"]
    assert batch["properties"]["records"]["maxItems"] == MAX_RECORDS and batch["properties"]["records"]["minItems"] == 1
    assert record["properties"]["sourceRecordKey"]["minLength"] == 1 and record["properties"]["sourceRecordKey"]["maxLength"] == 256
    assert set(record["properties"]["entityType"]["enum"]) == {"vehicle", "component-instance", "software-artifact", "configuration-snapshot"}
    assert tuple(schemas["SourceType"]["enum"]) == SOURCE_TYPES
    assert batch["properties"]["sourceSystem"]["pattern"].replace("$", r"\Z") == SOURCE_SYSTEM.pattern
    assert CONTRACT["components"]["parameters"]["SourceSystem"]["schema"]["pattern"].replace("$", r"\Z") == SOURCE_SYSTEM.pattern
    limit = resolve({"$ref": next(p["$ref"] for p in CONTRACT["paths"]["/api/v1/data-readiness/quality-reports"]["get"]["parameters"]
                                  if p["$ref"].endswith("/Limit"))})["schema"]
    assert (limit["minimum"], limit["maximum"], limit["default"]) == (1, paging.MAX_LIMIT, paging.DEFAULT_LIMIT)
    assert MAX_BODY_BYTES == 5 * 1024 * 1024 and can_log.MAX_MDF_BYTES == 16 * 1024 * 1024 and can_log.MAX_DBC_BYTES == 1024 * 1024
# ---------------------------------------------------------------------------------------------- every response conforms
def conforms(operation: str, response, seen: set) -> None:
    status = str(response.status_code)
    contracted = OPS[operation]["responses"]
    assert status in contracted, f"{operation}: {status} is not a contracted response ({sorted(contracted)})"
    content = contracted[status].get("content", {})
    media = response.headers.get("content-type", "").split(";")[0].strip()
    assert media in content, f"{operation} {status}: {media!r} is not a contracted media type ({sorted(content)})"
    problems = errors(content[media]["schema"], response.json())
    assert not problems, f"{operation} {status}: the body does not match the contract: {problems}\n{response.text[:300]}"
    seen.add((operation, status))
def test_every_response_of_every_operation_conforms_to_the_contract(client, signer, rt):
    seen: set = set()
    name = f"FICT-OA-{token()}"
    systems = [f"{name}-{k}" for k in range(3)]
    for s in systems:
        ingest(rt, TENANT_A, [vehicle(), component()], s)
    other_tenant_system = f"{name}-B"
    ingest(rt, TENANT_B, [vehicle()], other_tenant_system)
    batch = {"sourceSystem": f"{name}-ingest", "records": [vehicle(), component(), {"entityType": "vehicle"}]}
    contract_batch = CONTRACT["components"]["schemas"]["SourceRecordBatch"]
    valid_batch = {"sourceSystem": f"{name}-ingest", "records": [vehicle(), component()]}
    assert errors(contract_batch, valid_batch) == [], "the request used below is a valid contract request"
    unknown = "11111111-2222-4333-8444-555555555555"
    # ---- POST /ingest/{sourceType}
    r = client.post("/api/v1/data-readiness/ingest/erp", headers=auth(signer), json=batch)
    assert r.status_code == 202
    conforms("dataReadinessIngest", r, seen)
    ingestion = r.json()["data"]["ingestionId"]
    r = client.post("/api/v1/data-readiness/ingest/can-log", headers=auth(signer), data={"sourceSystem": f"{name}-can"},
                    files={"mdf": ("a.mf4", build_mdf(standard_log(2)), "application/octet-stream"), "dbc": ("a.dbc", DBC, "application/octet-stream")})
    assert r.status_code == 202 and r.json()["data"]["status"] == "completed"
    conforms("dataReadinessIngest", r, seen)
    for r in (client.post("/api/v1/data-readiness/ingest/erp", headers=auth(signer), content=b"{not json", ),
              client.post("/api/v1/data-readiness/ingest/erp", headers={**auth(signer), "Content-Type": "application/json"}, content=b'{"records": []}'),
              client.post("/api/v1/data-readiness/ingest/fax", headers=auth(signer), json=valid_batch)):
        assert r.status_code == 400
        conforms("dataReadinessIngest", r, seen)
    r = client.post("/api/v1/data-readiness/ingest/erp", json=valid_batch)
    assert r.status_code == 401
    conforms("dataReadinessIngest", r, seen)
    r = client.post("/api/v1/data-readiness/ingest/erp", headers=auth(signer, roles=("auditor",)), json=valid_batch)
    assert r.status_code == 403
    conforms("dataReadinessIngest", r, seen)
    r = client.post("/api/v1/data-readiness/ingest/erp", headers={**auth(signer), "Content-Type": "application/json"}, content=b"[" + b" " * MAX_BODY_BYTES + b"]")
    assert r.status_code == 413
    conforms("dataReadinessIngest", r, seen)
    # ---- GET /ingestions/{ingestionId}
    r = client.get(f"/api/v1/data-readiness/ingestions/{ingestion}", headers=auth(signer))
    assert r.status_code == 200
    conforms("dataReadinessGetIngestion", r, seen)
    for r, status in ((client.get("/api/v1/data-readiness/ingestions/not-a-uuid", headers=auth(signer)), 400),
                      (client.get(f"/api/v1/data-readiness/ingestions/{ingestion}"), 401),
                      (client.get(f"/api/v1/data-readiness/ingestions/{ingestion}", headers=auth(signer, roles=("release-manager",))), 403),
                      (client.get(f"/api/v1/data-readiness/ingestions/{unknown}", headers=auth(signer)), 404),
                      (client.get(f"/api/v1/data-readiness/ingestions/{ingestion}", headers=auth(signer, TENANT_B)), 404)):
        assert r.status_code == status
        conforms("dataReadinessGetIngestion", r, seen)
    # ---- GET /quality-reports (cursor pagination) and /quality-reports/{sourceSystem}
    pages, cursor = [], None
    while True:
        r = client.get("/api/v1/data-readiness/quality-reports", params={"limit": 2, **({"cursor": cursor} if cursor else {})}, headers=auth(signer))
        assert r.status_code == 200
        conforms("dataReadinessListQualityReports", r, seen)
        pages.append(r.json())
        cursor = r.json()["meta"]["nextCursor"]
        if cursor is None:
            break
    assert len(pages) >= 2 and all(len(p["data"]) <= 2 for p in pages)
    assert all(p["meta"]["nextCursor"] for p in pages[:-1]) and pages[-1]["meta"]["nextCursor"] is None
    listed = [row["sourceSystem"] for p in pages for row in p["data"]]
    assert listed == sorted(listed) and set(systems) <= set(listed) and other_tenant_system not in listed
    for params in ({"limit": 0}, {"limit": 201}, {"offset": 3}, {"cursor": "tampered"}):
        r = client.get("/api/v1/data-readiness/quality-reports", params=params, headers=auth(signer))
        assert r.status_code == 400
        conforms("dataReadinessListQualityReports", r, seen)
    r = client.get("/api/v1/data-readiness/quality-reports")
    assert r.status_code == 401
    conforms("dataReadinessListQualityReports", r, seen)
    r = client.get("/api/v1/data-readiness/quality-reports", headers=auth(signer, roles=("release-manager",)))
    assert r.status_code == 403
    conforms("dataReadinessListQualityReports", r, seen)
    r = client.get(f"/api/v1/data-readiness/quality-reports/{systems[0]}", headers=auth(signer))
    assert r.status_code == 200
    conforms("dataReadinessGetQualityReport", r, seen)
    for r, status in ((client.get("/api/v1/data-readiness/quality-reports/-bad", headers=auth(signer)), 400),
                      (client.get(f"/api/v1/data-readiness/quality-reports/{systems[0]}"), 401),
                      (client.get(f"/api/v1/data-readiness/quality-reports/{systems[0]}", headers=auth(signer, roles=("release-manager",))), 403),
                      (client.get(f"/api/v1/data-readiness/quality-reports/{other_tenant_system}", headers=auth(signer)), 404)):
        assert r.status_code == status
        conforms("dataReadinessGetQualityReport", r, seen)
    # ---- GET /health
    r = client.get("/api/v1/data-readiness/health")
    assert r.status_code == 200
    conforms("dataReadinessHealth", r, seen)
    # ---- every contracted response of every implemented operation was produced and checked
    for operation, data in OPS.items():
        if data["path"] in ADMIN_PATHS:
            continue
        produced = {status for op, status in seen if op == operation}
        assert set(data["responses"]) - NOT_PRODUCED_HERE <= produced, (operation, sorted(set(data["responses"]) - NOT_PRODUCED_HERE - produced))
def test_a_role_the_contract_lists_is_accepted_and_every_other_role_is_not(client, signer):
    valid = {"sourceSystem": f"FICT-OA-{token()}", "records": [vehicle()]}
    for operation, roles in ROLES.items():
        data = OPS[operation]
        for role in ("data-engineer", "auditor", "release-manager", "firmware-engineer", "configuration-engineer", "tenant-administrator"):
            headers = auth(signer, roles=(role,))
            if operation == "dataReadinessIngest":
                response = client.post("/api/v1/data-readiness/ingest/erp", headers=headers, json=valid)
            elif operation == "dataReadinessGetIngestion":
                response = client.get("/api/v1/data-readiness/ingestions/11111111-2222-4333-8444-555555555555", headers=headers)
            elif operation == "dataReadinessListQualityReports":
                response = client.get(data["path"], headers=headers)
            else:
                response = client.get(data["path"].replace("{sourceSystem}", "FICT-NONE"), headers=headers)
            allowed = role in data["roles"]
            assert (response.status_code != 403) == allowed, (operation, role, response.status_code)
