"""Task 6.7b tests of the data quality report routes (Requirement 2.8) through the real ASGI app on PostgreSQL
(Testcontainers; fixtures of test_migrations): the counts are the sums of the ingestion counts and agree with the stored
rows, the list is cursor-paginated without gaps or repeats, cursors are signed and tenant-bound, and one tenant never
sees another's reports. No broker or Vault is involved. All data is fictional. Needs Docker."""
from __future__ import annotations
from datetime import datetime
import pytest
from fastapi.testclient import TestClient
from app.data_readiness import pipeline
from app.data_readiness.ingest_schema import Batch
from app.data_readiness.main import create_app
from ingest_support import TENANT_A, TENANT_B, Signer, component, ingest, runtime, scalar, software, token, vehicle
from test_ingestion_api import assert_problem, auth
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
LIST = "/api/v1/data-readiness/quality-reports"
ZERO = {"received": 0, "accepted": 0, "rejected": 0, "ambiguous": 0, "duplicate": 0}
@pytest.fixture(scope="module")
def signer():
    return Signer()
@pytest.fixture(scope="module")
def rt(migrated, signer):
    return runtime(migrated, signer)
@pytest.fixture(scope="module")
def client(rt):
    return TestClient(create_app(lambda: rt), raise_server_exceptions=False)
def system(label: str = "QR") -> str:
    return f"FICT-{label}-{token()}"
def walk(client, signer, tenant=TENANT_A, limit=2, roles=("data-engineer",)) -> tuple[list[dict], int]:
    """Every report of the tenant, page by page; returns the reports and the number of pages."""
    items, pages, cursor = [], 0, None
    while True:
        params = {"limit": limit, **({"cursor": cursor} if cursor else {})}
        response = client.get(LIST, params=params, headers=auth(signer, tenant, roles))
        assert response.status_code == 200, response.text
        body = response.json()
        assert len(body["data"]) <= limit
        items += body["data"]
        pages += 1
        cursor = body["meta"]["nextCursor"]
        assert pages < 100
        if cursor is None:
            return items, pages
# ---------------------------------------------------------------------------------------------- the counts
def test_a_report_sums_the_ingestion_counts_and_agrees_with_the_stored_rows(client, signer, rt):
    s = system()
    ingest(rt, TENANT_A, [vehicle(), component(), {"entityType": "vehicle"}, vehicle(vin="1FTEST0000FX0000I")], s)
    repeated = vehicle()
    ingest(rt, TENANT_A, [repeated], s)
    ingest(rt, TENANT_A, [repeated, software()], s)
    response = client.get(f"{LIST}/{s}", headers=auth(signer))
    assert response.status_code == 200
    body = response.json()
    assert body["meta"] == {"traceId": "0af7651916cd43dd8448eb211c80319c", "tenantId": TENANT_A}
    report = body["data"]
    assert set(report) == {"sourceSystem", "counts", "generatedAt"} and report["sourceSystem"] == s
    assert report["counts"] == {"received": 7, "accepted": 4, "rejected": 2, "ambiguous": 0, "duplicate": 1}
    assert abs((datetime.fromisoformat(report["generatedAt"].replace("Z", "+00:00")) - datetime.now().astimezone()).total_seconds()) < 120
    # the counts match the stored data
    assert report["counts"]["rejected"] == scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.dead_letter_ingestion WHERE source_system = %s", (s,))
    resolved = scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.data_lineage l JOIN {SCHEMA}.normalized_record n ON n.id = l.normalized_record_id "
                                    "WHERE l.source_system = %s AND n.outcome = 'resolved'", (s,))
    assert report["counts"]["accepted"] == resolved == 4
    stored = scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.raw_record WHERE source_system = %s", (s,))
    assert stored == report["counts"]["accepted"] + report["counts"]["rejected"] - 1, "the one schema-invalid record has no raw record"
def test_an_ingestion_that_is_still_waiting_counts_as_received_only(client, signer, rt):
    s = system()
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.submit(conn, rt.keys, TENANT_A, "erp", Batch(s, [vehicle(), component(), "x"])))
    counts = client.get(f"{LIST}/{s}", headers=auth(signer)).json()["data"]["counts"]
    assert counts == {**ZERO, "received": 3, "rejected": 1}
# ---------------------------------------------------------------------------------------------- paging
def test_the_list_is_ordered_complete_and_cursor_paginated(client, signer, rt):
    names = sorted(system(f"QR{k}") for k in range(5))
    for name in reversed(names):
        ingest(rt, TENANT_A, [vehicle()], name)
    items, pages = walk(client, signer, limit=2)
    found = [r["sourceSystem"] for r in items]
    assert found == sorted(found) and len(found) == len(set(found)), "ordered, with no repeat"
    assert set(names) <= set(found)
    assert pages >= 3
    assert all(set(r) == {"sourceSystem", "counts", "generatedAt"} and r["counts"]["received"] >= 1 for r in items)
    whole, one_page = walk(client, signer, limit=200)
    assert one_page == 1 and [r["sourceSystem"] for r in whole] == found, "any page size gives the same walk"
def test_the_last_page_has_no_next_cursor_and_the_default_limit_applies(client, signer):
    body = client.get(LIST, headers=auth(signer)).json()
    assert set(body["meta"]) == {"traceId", "tenantId", "nextCursor"} and len(body["data"]) <= 50
def test_cursors_are_signed_tenant_bound_and_the_only_way_to_page(client, signer, rt):
    for name in (system(), system(), system()):
        ingest(rt, TENANT_A, [vehicle()], name)
        ingest(rt, TENANT_B, [vehicle()], name)
    first = client.get(LIST, params={"limit": 1}, headers=auth(signer))
    cursor = first.json()["meta"]["nextCursor"]
    assert cursor
    assert client.get(LIST, params={"limit": 1, "cursor": cursor}, headers=auth(signer)).status_code == 200
    other = client.get(LIST, params={"limit": 1, "cursor": cursor}, headers=auth(signer, TENANT_B))
    assert_problem(other, 400)
    assert other.json()["errors"][0]["pointer"] == "/cursor"
    body, signature = cursor.split(".")
    for bad in (f"{body}.{signature[::-1]}", f"{body[::-1]}.{signature}", "x.y", cursor + cursor, "not-a-cursor"):
        assert_problem(client.get(LIST, params={"cursor": bad}, headers=auth(signer)), 400)
    for params in ({"offset": 1}, {"page": 2}, {"limit": 0}, {"limit": 201}, {"limit": "abc"}, {"limit": -1}):
        response = assert_problem(client.get(LIST, params=params, headers=auth(signer)), 400)
        assert response["errors"]
    assert_problem(client.get(f"{LIST}?cursor={cursor}&cursor={cursor}", headers=auth(signer)), 400)
# ---------------------------------------------------------------------------------------------- one report, tenants, roles
def test_a_report_of_another_tenant_or_an_unknown_system_is_the_same_404(client, signer, rt):
    s = system()
    ingest(rt, TENANT_A, [vehicle()], s)
    assert client.get(f"{LIST}/{s}", headers=auth(signer)).status_code == 200
    mine, theirs, unknown = (client.get(f"{LIST}/{name}", headers=auth(signer, tenant)) for name, tenant in
                             ((system(), TENANT_A), (s, TENANT_B), (system(), TENANT_B)))
    bodies = [{k: v for k, v in assert_problem(r, 404).items() if k != "correlationId"} for r in (mine, theirs, unknown)]
    assert bodies[0] == bodies[1] == bodies[2]
def test_each_tenant_lists_only_its_own_reports(client, signer, rt):
    only_a, only_b = system("A"), system("B")
    ingest(rt, TENANT_A, [vehicle()], only_a)
    ingest(rt, TENANT_B, [vehicle()], only_b)
    a, _ = walk(client, signer, TENANT_A, 50)
    b, _ = walk(client, signer, TENANT_B, 50)
    assert only_a in [r["sourceSystem"] for r in a] and only_b not in [r["sourceSystem"] for r in a]
    assert only_b in [r["sourceSystem"] for r in b] and only_a not in [r["sourceSystem"] for r in b]
def test_the_same_source_system_in_two_tenants_has_separate_counts(client, signer, rt):
    s = system()
    ingest(rt, TENANT_A, [vehicle(), component()], s)
    ingest(rt, TENANT_B, [vehicle()], s)
    assert client.get(f"{LIST}/{s}", headers=auth(signer, TENANT_A)).json()["data"]["counts"]["accepted"] == 2
    assert client.get(f"{LIST}/{s}", headers=auth(signer, TENANT_B)).json()["data"]["counts"]["accepted"] == 1
def test_roles_and_principals(client, signer, rt):
    s = system()
    ingest(rt, TENANT_A, [vehicle()], s)
    assert client.get(f"{LIST}/{s}", headers=auth(signer, roles=("auditor",))).status_code == 200
    assert client.get(LIST, headers=auth(signer, roles=("auditor",))).status_code == 200
    assert_problem(client.get(f"{LIST}/{s}", headers=auth(signer, roles=("release-manager",))), 403)
    assert_problem(client.get(LIST, headers=auth(signer, roles=("release-manager",))), 403)
    assert client.get(LIST).status_code == 401
    assert client.get(f"{LIST}/{s}", headers={"X-Tenant-Id": TENANT_A}).status_code == 401
def test_a_source_system_name_that_breaks_the_pattern_is_a_400(client, signer):
    body = assert_problem(client.get(f"{LIST}/-bad", headers=auth(signer)), 400)
    assert body["errors"][0]["pointer"] == "/sourceSystem"
