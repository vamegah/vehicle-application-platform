"""Task 6.7a tests of the two ingestion routes through the real ASGI app: the Internal_Principal middleware with a local
Ed25519 key, the shared envelope and problem+json, the Celery normalization task run eagerly, and PostgreSQL
(Testcontainers; fixtures of test_migrations). No broker or Vault is involved. All data is fictional. Needs Docker."""
from __future__ import annotations
import dataclasses
import json
import pytest
from fastapi.testclient import TestClient
from app.data_readiness import runtime as runtime_module
from app.data_readiness import tasks
from app.data_readiness.ingest_schema import MAX_BODY_BYTES
from app.data_readiness.main import HEALTH_PATH, create_app
from ingest_support import TENANT_A, TENANT_B, TRACE_ID, Signer, component, runtime, scalar, software, token, vehicle
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
INGEST = "/api/v1/data-readiness/ingest/erp"
INGESTION = "/api/v1/data-readiness/ingestions/"
@pytest.fixture(scope="module")
def signer():
    return Signer()
@pytest.fixture(scope="module")
def rt(migrated, signer):
    resources = runtime(migrated, signer, lambda tenant, ingestion: tasks.normalize_ingestion.apply(args=[tenant, ingestion], throw=True))
    patch = pytest.MonkeyPatch()
    patch.setattr(runtime_module, "default", lambda: resources)  # the Celery task reads its resources from runtime.default()
    yield resources
    patch.undo()
@pytest.fixture(scope="module")
def client(rt):
    return TestClient(create_app(lambda: rt), raise_server_exceptions=False)
def auth(signer, tenant=TENANT_A, roles=("data-engineer",), **claims) -> dict:
    return {"Authorization": f"Bearer {signer.token(tenant, roles, **claims)}"}
def batch(records, source_system=None) -> dict:
    return {"sourceSystem": source_system or f"FICT-SYS-{token()}", "records": records}
def post(client, signer, payload, path=INGEST, tenant=TENANT_A, roles=("data-engineer",), headers=None, content=None):
    kwargs = {"content": content} if content is not None else {"json": payload}
    return client.post(path, headers={**auth(signer, tenant, roles), **(headers or {})}, **kwargs)
def assert_problem(response, status):
    assert response.status_code == status
    assert response.headers["content-type"].startswith("application/problem+json")
    body = response.json()
    assert body["status"] == status and body["title"] and body["type"].startswith("https://errors.autoreliance.example/")
    assert "correlationId" in body and "instance" not in body
    return body
# ---------------------------------------------------------------------------------------------- the normal flow
def test_ingest_returns_202_and_the_ingestion_completes(client, signer, rt):
    records = [vehicle(), component(), software()]
    response = post(client, signer, batch(records))
    assert response.status_code == 202 and response.headers["content-type"].startswith("application/json")
    body = response.json()
    assert set(body) == {"data", "meta"} and body["meta"] == {"traceId": TRACE_ID, "tenantId": TENANT_A}
    data = body["data"]
    assert data["status"] == "accepted" and data["sourceType"] == "erp" and data["completedAt"] is None
    assert data["counts"] == {"received": 3, "accepted": 0, "rejected": 0, "ambiguous": 0, "duplicate": 0}
    done = client.get(INGESTION + data["ingestionId"], headers=auth(signer))
    assert done.status_code == 200 and done.json()["meta"] == body["meta"]
    assert done.json()["data"]["status"] == "completed"
    assert done.json()["data"]["counts"] == {"received": 3, "accepted": 3, "rejected": 0, "ambiguous": 0, "duplicate": 0}
    assert set(done.json()["data"]) == {"ingestionId", "sourceType", "sourceSystem", "status", "receivedAt", "completedAt", "counts"}
def test_invalid_records_in_a_batch_do_not_fail_the_request(client, signer):
    response = post(client, signer, batch([vehicle(), {"entityType": "vehicle"}, "x", component()]))
    assert response.status_code == 202
    done = client.get(INGESTION + response.json()["data"]["ingestionId"], headers=auth(signer)).json()["data"]
    assert done["status"] == "completed" and done["counts"] == {"received": 4, "accepted": 2, "rejected": 2, "ambiguous": 0, "duplicate": 0}
def test_a_resubmission_is_reported_as_duplicates(client, signer):
    payload = batch([vehicle(), component()])
    first = post(client, signer, payload).json()["data"]["ingestionId"]
    second = post(client, signer, payload)
    assert second.status_code == 202 and second.json()["data"]["status"] == "completed", "nothing is left to normalize"
    assert second.json()["data"]["counts"]["duplicate"] == 2
    assert client.get(INGESTION + first, headers=auth(signer)).json()["data"]["counts"]["accepted"] == 2
def test_the_tenant_comes_from_the_principal_and_never_from_the_body(client, signer, rt):
    s = f"FICT-SYS-{token()}"
    response = post(client, signer, batch([vehicle()], s), tenant=TENANT_B)
    assert response.status_code == 202 and response.json()["meta"]["tenantId"] == TENANT_B
    assert scalar(rt, TENANT_B, f"SELECT count(*) FROM {SCHEMA}.raw_record WHERE source_system = %s", (s,)) == 1
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.raw_record WHERE source_system = %s", (s,)) == 0
    attempt = post(client, signer, {**batch([vehicle()]), "tenantId": TENANT_A}, tenant=TENANT_B)
    assert_problem(attempt, 400)
    assert "/tenantId" in [e["pointer"] for e in attempt.json()["errors"]]
def test_an_ingestion_of_another_tenant_is_a_plain_404(client, signer):
    ingestion = post(client, signer, batch([vehicle()])).json()["data"]["ingestionId"]
    other = client.get(INGESTION + ingestion, headers=auth(signer, TENANT_B))
    missing = client.get(INGESTION + "11111111-2222-4333-8444-555555555555", headers=auth(signer, TENANT_B))
    a, b = assert_problem(other, 404), assert_problem(missing, 404)
    assert {k: v for k, v in a.items() if k != "correlationId"} == {k: v for k, v in b.items() if k != "correlationId"}
# ---------------------------------------------------------------------------------------------- authentication and roles
def test_no_principal_is_a_401(client):
    for response in (client.post(INGEST, json=batch([vehicle()])), client.get(INGESTION + "11111111-2222-4333-8444-555555555555"),
                     client.get("/api/v1/data-readiness/quality-reports")):
        assert response.status_code == 401 and response.headers["content-type"].startswith("application/problem+json")
def test_a_bare_tenant_header_is_never_accepted_in_place_of_a_principal(client, rt):
    s = f"FICT-SYS-{token()}"
    response = client.post(INGEST, json=batch([vehicle()], s), headers={"X-Tenant-Id": TENANT_A})
    assert response.status_code == 401
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.ingestion WHERE source_system = %s", (s,)) == 0
def test_a_tenant_header_that_differs_from_the_principal_is_a_403(client, signer, rt):
    s = f"FICT-SYS-{token()}"
    response = post(client, signer, batch([vehicle()], s), headers={"X-Tenant-Id": TENANT_B})
    assert response.status_code == 403
    assert post(client, signer, batch([vehicle()], s), headers={"X-Tenant-Id": TENANT_A}).status_code == 202
def test_a_token_for_another_audience_or_an_expired_one_is_a_401(client, signer):
    wrong_audience = {"Authorization": f"Bearer {signer.token(TENANT_A, audience='release-assurance')}"}
    expired = {"Authorization": f"Bearer {signer.token(TENANT_A, iat=1, exp=2)}"}
    for headers in (wrong_audience, expired, {"Authorization": "Bearer not-a-token"}):
        assert client.post(INGEST, json=batch([vehicle()]), headers=headers).status_code == 401
def test_roles_decide_who_may_ingest_and_who_may_read(client, signer):
    ingestion = post(client, signer, batch([vehicle()])).json()["data"]["ingestionId"]
    assert_problem(post(client, signer, batch([vehicle()]), roles=("auditor",)), 403)
    assert_problem(post(client, signer, batch([vehicle()]), roles=("release-manager",)), 403)
    assert client.get(INGESTION + ingestion, headers=auth(signer, roles=("auditor",))).status_code == 200
    assert_problem(client.get(INGESTION + ingestion, headers=auth(signer, roles=("release-manager",))), 403)
# ---------------------------------------------------------------------------------------------- bad requests
def test_a_malformed_body_is_a_400_with_pointers(client, signer):
    assert_problem(post(client, signer, None, content=b"not json", headers={"Content-Type": "application/json"}), 400)
    body = assert_problem(post(client, signer, {"records": []}), 400)
    assert {e["pointer"] for e in body["errors"]} == {"/sourceSystem", "/records"}
def test_other_content_types_unknown_source_types_and_can_logs_are_a_400(client, signer):
    assert_problem(post(client, signer, None, content=json.dumps(batch([vehicle()])).encode(), headers={"Content-Type": "text/plain"}), 400)
    assert_problem(post(client, signer, batch([vehicle()]), path="/api/v1/data-readiness/ingest/fax"), 400)
    can = assert_problem(post(client, signer, batch([vehicle()]), path="/api/v1/data-readiness/ingest/can-log"), 400)
    assert "multipart" in can["detail"]
def test_a_body_over_the_limit_is_a_413(client, signer):
    response = post(client, signer, None, content=b"[" + b" " * MAX_BODY_BYTES + b"]", headers={"Content-Type": "application/json"})
    assert_problem(response, 413)
def test_an_ingestion_id_that_is_not_a_uuid_is_a_400(client, signer):
    body = assert_problem(client.get(INGESTION + "not-a-uuid", headers=auth(signer)), 400)
    assert body["errors"][0]["pointer"] == "/ingestionId"
# ---------------------------------------------------------------------------------------------- independence and failure
def test_the_health_probe_needs_no_principal(client):
    assert client.get(HEALTH_PATH).json() == {"status": "up", "context": "data-readiness"}
def test_an_ingestion_stays_accepted_when_the_broker_is_down(migrated, signer, rt):
    def boom(tenant, ingestion):
        raise ConnectionError("broker down")
    down = TestClient(create_app(lambda: dataclasses.replace(rt, enqueue=boom)), raise_server_exceptions=False)
    response = post(down, signer, batch([vehicle()]))
    assert response.status_code == 202, "the batch is stored; a worker or the sweep picks it up later"
    view = down.get(INGESTION + response.json()["data"]["ingestionId"], headers=auth(signer)).json()["data"]
    assert view["status"] == "accepted" and view["counts"]["received"] == 1
