"""Task 6.10 integration tests of the CAN log upload (POST /ingest/can-log) through the real ASGI app on PostgreSQL
(Testcontainers; fixtures of test_migrations): the decoded signals are stored linked to the source file ID, a repeat is a
duplicate, nothing is stored for an upload that cannot be decoded, and one tenant never sees another's signals. The MDF
fixtures are fictional and built by can_fixtures. Needs Docker."""
from __future__ import annotations
import json
import pytest
from fastapi.testclient import TestClient
from app.data_readiness import can_log
from app.data_readiness.main import create_app
from can_fixtures import DBC, Frame, brake, build_mdf, engine, standard_log
from ingest_support import TENANT_A, TENANT_B, Signer, runtime, scalar, token
from test_ingestion_api import assert_problem, auth
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
PATH = "/api/v1/data-readiness/ingest/can-log"
@pytest.fixture(scope="module")
def signer():
    return Signer()
@pytest.fixture(scope="module")
def rt(migrated, signer):
    return runtime(migrated, signer)
@pytest.fixture(scope="module")
def client(rt):
    return TestClient(create_app(lambda: rt), raise_server_exceptions=False)
def system() -> str:
    return f"FICT-CAN-{token()}"
def upload(client, signer, mdf: bytes, dbc: bytes = DBC, source_system: str | None = None, tenant=TENANT_A, roles=("data-engineer",), fields=None,
           extra_files=None):
    files = {"mdf": ("fictional.mf4", mdf, "application/octet-stream"), "dbc": ("fictional.dbc", dbc, "application/octet-stream"), **(extra_files or {})}
    return client.post(PATH, headers=auth(signer, tenant, roles), files=files, data=fields if fields is not None else {"sourceSystem": source_system or system()})
def counts(rt, tenant) -> tuple:
    return tuple(scalar(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.{t}") for t in ("ingestion", "can_log", "decoded_signal", "dead_letter_ingestion"))
def sha(data: bytes) -> str:
    import hashlib
    return hashlib.sha256(data).hexdigest()
# ---------------------------------------------------------------------------------------------- the normal flow
def test_a_fixture_log_is_decoded_and_its_signals_are_linked_to_the_file_id(client, signer, rt):
    s, mdf = system(), build_mdf(standard_log(5))
    response = upload(client, signer, mdf, source_system=s)
    assert response.status_code == 202 and response.headers["content-type"].startswith("application/json")
    body = response.json()
    assert body["meta"] == {"traceId": "0af7651916cd43dd8448eb211c80319c", "tenantId": TENANT_A}
    data = body["data"]
    assert data["sourceType"] == "can-log" and data["sourceSystem"] == s and data["status"] == "completed" and data["completedAt"]
    assert data["counts"] == {"received": 11, "accepted": 10, "rejected": 1, "ambiguous": 0, "duplicate": 0}
    file_id = can_log.file_id(TENANT_A, s, sha(mdf), sha(DBC))
    row = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: conn.execute(
        f"SELECT id::text, ingestion_id::text, mdf_sha256, dbc_sha256, mdf_size, dbc_size, frame_count, decoded_frame_count, signal_sample_count, "
        f"started_at FROM {SCHEMA}.can_log WHERE source_system = %s", (s,)).fetchall())
    assert len(row) == 1
    assert row[0][:9] == (file_id, data["ingestionId"], sha(mdf), sha(DBC), len(mdf), len(DBC), 11, 10, 20) and row[0][9] is not None
    signals = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: conn.execute(
        f"SELECT channel, time_offset, message, signal, value, unit, label FROM {SCHEMA}.decoded_signal WHERE can_log_id = %s ORDER BY sample_index",
        (file_id,)).fetchall())
    assert len(signals) == 20
    speed = [r for r in signals if r[3] == "EngineSpeed"]
    assert [r[4] for r in speed] == [800.0, 900.0, 1000.0, 1100.0, 1200.0] and {r[5] for r in speed} == {"rpm"}
    assert [r[4] for r in signals if r[3] == "CoolantTemp"] == [20.0, 21.0, 22.0, 23.0, 24.0]
    assert [r[4] for r in signals if r[3] == "BrakePressure"] == pytest.approx([10.5, 11.5, 12.5, 13.5, 14.5])
    assert {(r[4], r[6]) for r in signals if r[3] == "GearState"} == {(3.0, "Drive")}
    assert [r[1] for r in signals] == sorted(r[1] for r in signals) and {r[0] for r in signals} == {0}
def test_the_frame_no_dbc_message_defines_is_rejected_and_summarised_without_bytes(client, signer, rt):
    s = system()
    response = upload(client, signer, build_mdf(standard_log(2) + [Frame(2.0, 999, b"\xde\xad"), Frame(2.01, 999, b"\xbe\xef")]), source_system=s)
    assert response.json()["data"]["counts"] == {"received": 7, "accepted": 4, "rejected": 3, "ambiguous": 0, "duplicate": 0}
    ingestion = response.json()["data"]["ingestionId"]
    dead = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: conn.execute(
        f"SELECT payload_bytes, errors, record_index FROM {SCHEMA}.dead_letter_ingestion WHERE ingestion_id = %s ORDER BY record_index", (ingestion,)).fetchall())
    assert len(dead) == 1 and dead[0][2] == 0
    file_id = scalar(rt, TENANT_A, f"SELECT id::text FROM {SCHEMA}.can_log WHERE source_system = %s", (s,))
    assert json.loads(bytes(dead[0][0])) == {"arbitrationId": 999, "canLogFileId": file_id, "channel": 0, "extended": False, "frames": 3}, \
        "one summary for the three frames, with no payload bytes"
    assert dead[0][1] == [{"pointer": "/frames", "message": can_log.UNKNOWN_MESSAGE}]
def test_the_report_and_status_routes_see_the_upload(client, signer):
    s = system()
    ingestion = upload(client, signer, build_mdf(standard_log(3)), source_system=s).json()["data"]["ingestionId"]
    assert client.get(f"/api/v1/data-readiness/ingestions/{ingestion}", headers=auth(signer)).json()["data"]["counts"]["accepted"] == 6
    report = client.get(f"/api/v1/data-readiness/quality-reports/{s}", headers=auth(signer)).json()["data"]
    assert report["counts"] == {"received": 7, "accepted": 6, "rejected": 1, "ambiguous": 0, "duplicate": 0}
# ---------------------------------------------------------------------------------------------- duplicates and tenants
def test_the_same_file_with_the_same_dbc_is_a_duplicate_and_stores_nothing_again(client, signer, rt):
    s, mdf = system(), build_mdf(standard_log(4))
    first = upload(client, signer, mdf, source_system=s).json()["data"]
    before = counts(rt, TENANT_A)
    again = upload(client, signer, mdf, source_system=s)
    assert again.status_code == 202
    assert again.json()["data"]["counts"] == {"received": 9, "accepted": 0, "rejected": 0, "ambiguous": 0, "duplicate": 9}
    assert again.json()["data"]["status"] == "completed" and again.json()["data"]["ingestionId"] != first["ingestionId"]
    after = counts(rt, TENANT_A)
    assert after == (before[0] + 1, before[1], before[2], before[3]), "only the ingestion row is new"
def test_another_dbc_or_another_source_system_is_a_new_file(client, signer, rt):
    s, mdf = system(), build_mdf(standard_log(2))
    upload(client, signer, mdf, source_system=s)
    other_dbc = upload(client, signer, mdf, dbc=DBC + b"\nCM_ \"a comment that changes the file hash\";\n", source_system=s)
    other_system = upload(client, signer, mdf, source_system=system())
    assert other_dbc.json()["data"]["counts"]["accepted"] == 4 and other_system.json()["data"]["counts"]["accepted"] == 4
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.can_log WHERE source_system = %s", (s,)) == 2
def test_each_tenant_stores_and_sees_only_its_own_signals(client, signer, rt):
    s, mdf = system(), build_mdf(standard_log(3))
    a = upload(client, signer, mdf, source_system=s, tenant=TENANT_A)
    b = upload(client, signer, mdf, source_system=s, tenant=TENANT_B)
    assert a.json()["data"]["counts"]["accepted"] == b.json()["data"]["counts"]["accepted"] == 6, "the same file in another tenant is not a duplicate"
    id_a, id_b = (can_log.file_id(t, s, sha(mdf), sha(DBC)) for t in (TENANT_A, TENANT_B))
    assert id_a != id_b
    for tenant, own, other in ((TENANT_A, id_a, id_b), (TENANT_B, id_b, id_a)):
        assert scalar(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.decoded_signal WHERE can_log_id = %s", (own,)) == 12
        assert scalar(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.decoded_signal WHERE can_log_id = %s", (other,)) == 0
        assert scalar(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.can_log WHERE id = %s", (other,)) == 0
        assert {r[0] for r in rt.tenant_db.in_tenant_transaction(tenant, lambda conn: conn.execute(f"SELECT DISTINCT tenant_id::text FROM {SCHEMA}.decoded_signal").fetchall())} == {tenant}
# ---------------------------------------------------------------------------------------------- authorization and bad input
def test_only_a_data_engineer_may_upload(client, signer):
    mdf = build_mdf([engine(0)])
    assert_problem(upload(client, signer, mdf, roles=("auditor",)), 403)
    assert_problem(upload(client, signer, mdf, roles=("release-manager",)), 403)
    assert client.post(PATH, files={"mdf": ("a", mdf), "dbc": ("b", DBC)}, data={"sourceSystem": "FICT"}).status_code == 401
    assert client.post(PATH, files={"mdf": ("a", mdf), "dbc": ("b", DBC)}, data={"sourceSystem": "FICT"}, headers={"X-Tenant-Id": TENANT_A}).status_code == 401
def test_an_upload_that_cannot_be_decoded_is_a_400_and_stores_nothing(client, signer, rt):
    from test_can_log_unit import plain_mdf
    before = counts(rt, TENANT_A)
    good = build_mdf([engine(0)])
    for mdf, dbc, detail in ((b"not an mdf file", DBC, "MDF file cannot be read"), (plain_mdf(), DBC, "no CAN bus logging"),
                             (build_mdf([]), DBC, "holds no CAN"), (good, b"not a dbc", "DBC file cannot be parsed"),
                             (good, b'VERSION ""\n', "defines no messages")):
        body = assert_problem(upload(client, signer, mdf, dbc), 400)
        assert detail in body["detail"] and body["errors"][0]["pointer"] == "/mdf"
    assert counts(rt, TENANT_A) == before
def test_a_malformed_request_is_a_400_with_pointers(client, signer, rt):
    before, mdf = counts(rt, TENANT_A), build_mdf([engine(0)])
    missing = assert_problem(client.post(PATH, headers=auth(signer), files={"mdf": ("a.mf4", mdf)}, data={"sourceSystem": "FICT-X"}), 400)
    assert [e["pointer"] for e in missing["errors"]] == ["/dbc"]
    extra = assert_problem(upload(client, signer, mdf, fields={"sourceSystem": "FICT-X", "tenantId": TENANT_B}), 400)
    assert [e["pointer"] for e in extra["errors"]] == ["/tenantId"]
    no_system = assert_problem(upload(client, signer, mdf, fields={}), 400)
    assert [e["pointer"] for e in no_system["errors"]] == ["/sourceSystem"]
    assert assert_problem(upload(client, signer, mdf, fields={"sourceSystem": "-bad name"}), 400)["errors"][0]["pointer"] == "/sourceSystem"
    as_text = assert_problem(client.post(PATH, headers=auth(signer), files={"sourceSystem": (None, "FICT-X"), "mdf": (None, "text"), "dbc": (None, "text")}), 400)
    assert {e["pointer"] for e in as_text["errors"]} == {"/mdf", "/dbc"}
    assert_problem(client.post(PATH, headers=auth(signer), data={"sourceSystem": "FICT-X"}), 400)  # urlencoded, not multipart
    assert_problem(client.post(PATH, headers=auth(signer), json={"sourceSystem": "FICT-X", "records": []}), 400)
    assert_problem(upload(client, signer, b"", DBC), 400)
    assert_problem(upload(client, signer, mdf, b""), 400)
    assert counts(rt, TENANT_A) == before
def test_files_over_the_limits_are_a_413(client, signer, rt, monkeypatch):
    before = counts(rt, TENANT_A)
    assert_problem(upload(client, signer, b"\x00" * (can_log.MAX_MDF_BYTES + 1)), 413)
    assert_problem(upload(client, signer, build_mdf([engine(0)]), b"x" * (can_log.MAX_DBC_BYTES + 1)), 413)
    assert_problem(upload(client, signer, b"\x00" * (can_log.MAX_MDF_BYTES + 200_000)), 413)
    monkeypatch.setattr(can_log, "MAX_SAMPLES", 8)
    body = assert_problem(upload(client, signer, build_mdf(standard_log(5))), 413)
    assert "signal samples" in body["detail"]
    assert counts(rt, TENANT_A) == before
def test_a_big_decoded_log_is_stored_in_bulk(client, signer, rt):
    frames = [f for i in range(2000) for f in (engine(i % 50, i * 0.01), brake(i % 50, i * 0.01 + 0.005))]
    s = system()
    response = upload(client, signer, build_mdf(frames), source_system=s)
    assert response.json()["data"]["counts"] == {"received": 4000, "accepted": 4000, "rejected": 0, "ambiguous": 0, "duplicate": 0}
    assert scalar(rt, TENANT_A, f"SELECT signal_sample_count FROM {SCHEMA}.can_log WHERE source_system = %s", (s,)) == 8000
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.decoded_signal d JOIN {SCHEMA}.can_log c ON c.id = d.can_log_id "
                                "WHERE c.source_system = %s", (s,)) == 8000
