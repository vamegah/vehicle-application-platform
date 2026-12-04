"""Task 6.7a integration tests of the Ingestion_Pipeline on PostgreSQL (Testcontainers, the image pinned in compose,
migrated with Alembic as the data_readiness role; fixtures of test_migrations): raw preservation, normalization,
lineage, dead-lettering with continuation, duplicate and changed resubmission, resumable processing, and tenant A
versus tenant B for every tenant-scoped query. No broker is involved. All data is fictional. Needs Docker."""
from __future__ import annotations
import hashlib
import json
import pytest
from app.data_readiness import pipeline
from app.data_readiness.ingest_schema import Batch, raw_bytes
from app.data_readiness.resolver import Resolution
from ingest_support import (TENANT_A, TENANT_B, component, ingest, rows, runtime, scalar, snapshot, software, token, vehicle)
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
SECRET = "SECRETVALUE"
@pytest.fixture(scope="module")
def rt(migrated):
    return runtime(migrated)
def system() -> str:
    return f"FICT-SYS-{token()}"
def counts(view: dict) -> dict:
    return view["counts"]
def hash_of(record: dict) -> str:
    return hashlib.sha256(raw_bytes(record)).hexdigest()
def by_system(rt, tenant, table, source_system, columns="count(*)"):
    return rows(rt, tenant, f"SELECT {columns} FROM {SCHEMA}.{table} WHERE source_system = %s", (source_system,))
def events(rt, tenant) -> int:
    return scalar(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = 'vehicle.identity.resolved'")
# ---------------------------------------------------------------------------------------------- the normal path
def test_every_entity_type_is_stored_raw_normalized_and_linked(rt):
    s = system()
    records = [vehicle(), component(), software(), snapshot()]
    view = ingest(rt, TENANT_A, records, s)
    assert view["status"] == "completed" and view["completedAt"] and view["sourceType"] == "erp" and view["sourceSystem"] == s
    assert counts(view) == {"received": 4, "accepted": 4, "rejected": 0, "ambiguous": 0, "duplicate": 0}
    raw = rows(rt, TENANT_A, f"SELECT payload_bytes, record_index, content_hash, source_system, ingested_at FROM {SCHEMA}.raw_record "
                             "WHERE ingestion_id = %s ORDER BY record_index", (view["ingestionId"],))
    assert len(raw) == 4
    for (payload, index, content, source, ingested_at), record in zip(raw, records):
        assert json.loads(bytes(payload)) == record, "the record is stored with every value unchanged"
        assert bytes(payload) == raw_bytes(record) and content == hash_of(record) and source == s and ingested_at is not None
    for table, column in (("raw_record", "id"), ("normalized_record", "id")):
        assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.{table} WHERE source_system = %s", (s,)) == 4
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.data_lineage WHERE source_system = %s", (s,)) == 4
    # every raw record has exactly one lineage row, to one normalized record of the same source system
    links = rows(rt, TENANT_A, f"SELECT r.id, count(l.raw_record_id), min(n.source_system), min(n.outcome) FROM {SCHEMA}.raw_record r "
                               f"LEFT JOIN {SCHEMA}.data_lineage l ON l.raw_record_id = r.id LEFT JOIN {SCHEMA}.normalized_record n "
                               "ON n.id = l.normalized_record_id WHERE r.ingestion_id = %s GROUP BY r.id", (view["ingestionId"],))
    assert len(links) == 4 and all(c == 1 and sys == s and outcome == "resolved" for _, c, sys, outcome in links)
    normalized = rows(rt, TENANT_A, f"SELECT entity_type, canonical_id::text, fields FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,))
    assert sorted(n[0] for n in normalized) == ["component-instance", "configuration-snapshot", "software-artifact", "vehicle"]
    assert all(n[1] for n in normalized), "every resolved record has its Canonical_ID"
    vin = records[0]["attributes"]["vin"]
    assert all(vin not in json.dumps(n[2]) for n in normalized), "no raw VIN in the normalized fields"
    fields = {n[0]: n[2] for n in normalized}
    assert fields["vehicle"] == {"modelYear": 2027, "trim": "FICTIONAL-TRIM", "plant": "FICTIONAL-PLANT", "buildDate": "2026-11-02"}
    assert fields["component-instance"]["partNumber"] == records[1]["attributes"]["partNumber"]
    assert fields["configuration-snapshot"]["region"] == "FICT-EU" and len(fields["configuration-snapshot"]["software"]) == 2
    canonical = {n[1] for n in normalized}
    published = {r[0] for r in rows(rt, TENANT_A, f"SELECT payload->'payload'->>'canonicalId' FROM {SCHEMA}.outbox "
                                                   "WHERE event_type = 'vehicle.identity.resolved'")}
    assert canonical <= published, "each canonical entity was published through the outbox"
def test_the_ingestion_counts_always_add_up_when_completed(rt):
    s = system()
    view = ingest(rt, TENANT_A, [vehicle(), "x", vehicle(attributes=None), component(), component(vin=None)], s)
    c = counts(view)
    assert view["status"] == "completed"
    assert c["received"] == 5 == c["accepted"] + c["rejected"] + c["ambiguous"] + c["duplicate"]
# ---------------------------------------------------------------------------------------------- dead letters
def test_invalid_records_are_dead_lettered_and_the_batch_continues(rt):
    s = system()
    bad = [("not an object"), {"sourceRecordKey": "K", "entityType": SECRET, "attributes": {}},
           {**vehicle(), "extra": 1}, {"sourceRecordKey": "", "entityType": "vehicle", "attributes": {}},
           {"sourceRecordKey": "K2", "entityType": "vehicle", "attributes": {"vin": [SECRET]}}]
    good = [vehicle(), component()]
    records = [bad[0], good[0], bad[1], bad[2], good[1], bad[3], bad[4]]
    view = ingest(rt, TENANT_A, records, s)
    assert view["status"] == "completed"
    assert counts(view) == {"received": 7, "accepted": 2, "rejected": 5, "ambiguous": 0, "duplicate": 0}
    dead = rows(rt, TENANT_A, f"SELECT record_index, payload_bytes, errors FROM {SCHEMA}.dead_letter_ingestion WHERE ingestion_id = %s "
                              "ORDER BY record_index", (view["ingestionId"],))
    assert [d[0] for d in dead] == [0, 2, 3, 5, 6]
    for (index, payload, errors), record in zip(dead, [bad[0], bad[1], bad[2], bad[3], bad[4]]):
        assert json.loads(bytes(payload)) == record, "the dead-lettered record is kept as received"
        assert errors and all(set(e) == {"pointer", "message"} for e in errors)
        assert SECRET not in json.dumps(errors), "an error names the field, never the value"
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,)) == 2
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.raw_record WHERE source_system = %s", (s,)) == 2, "invalid records are not raw records"
def test_a_batch_of_only_invalid_records_completes_without_a_worker(rt):
    view, pending = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.submit(
        conn, rt.keys, TENANT_A, "mes", Batch(system(), [5, "x", {}])))
    assert pending is False and view["status"] == "completed" and view["sourceType"] == "mes"
    assert counts(view) == {"received": 3, "accepted": 0, "rejected": 3, "ambiguous": 0, "duplicate": 0}
def test_records_that_cannot_be_normalized_or_resolved_are_rejected_with_a_dead_letter(rt):
    s = system()
    unknown = vehicle(colour="red")
    bad_vin = vehicle(vin="1FTEST0000FX0000I")
    no_year = vehicle(modelYear=None)
    snapshot_gap = snapshot(**{"software.5.ecu": "x"})
    good = vehicle()
    entities_before = scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.canonical_vehicle")
    view = ingest(rt, TENANT_A, [unknown, bad_vin, no_year, snapshot_gap, good], s)
    assert counts(view) == {"received": 5, "accepted": 1, "rejected": 4, "ambiguous": 0, "duplicate": 0}
    outcomes = {r[0]: r[1:] for r in rows(rt, TENANT_A, f"SELECT n.natural_key_hash, n.outcome, n.canonical_id, n.fields FROM {SCHEMA}.normalized_record n "
                                                         "WHERE n.source_system = %s", (s,))}
    assert sorted(o[0] for o in outcomes.values()) == ["rejected"] * 4 + ["resolved"]
    assert all(o[1] is None and o[2] == {} for o in outcomes.values() if o[0] == "rejected")
    dead = rows(rt, TENANT_A, f"SELECT errors FROM {SCHEMA}.dead_letter_ingestion WHERE ingestion_id = %s ORDER BY record_index", (view["ingestionId"],))
    assert len(dead) == 4
    assert dead[0][0][0]["message"] == "is not an attribute of this entity type"
    assert dead[1][0] == [{"pointer": "/attributes", "message": "malformed-identifier:vin"}]
    assert dead[2][0] == [{"pointer": "/attributes", "message": "missing-attribute:modelYear"}]
    assert dead[3][0] == [{"pointer": "/attributes", "message": "software indexes must run from 0 without gaps"}]
    assert SECRET not in json.dumps(dead)
    # the resolver stored its own reasons for the two it rejected; every raw record still has its lineage row
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.identity_resolution_issue WHERE source_system = %s AND status = 'rejected'", (s,)) == 2
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.raw_record r WHERE r.source_system = %s AND NOT EXISTS "
                                f"(SELECT 1 FROM {SCHEMA}.data_lineage l WHERE l.raw_record_id = r.id)", (s,)) == 0
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.canonical_vehicle") == entities_before + 1
def test_an_ambiguous_resolution_is_recorded_as_such_without_a_canonical_id(rt):
    class Ambiguous:
        def resolve(self, conn, tenant, source_system, record):
            return Resolution("ambiguous", "vehicle", reason="multiple-matches", candidates=("a", "b"), issue_id=None)
    s = system()
    submitted, _ = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.submit(conn, rt.keys, TENANT_A, "erp", Batch(s, [vehicle(), vehicle()])))
    ingestion = submitted["ingestionId"]
    assert pipeline.process(rt.tenant_db, Ambiguous(), rt.keys, TENANT_A, ingestion) == "completed"
    view = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.get_ingestion(conn, ingestion))
    assert counts(view) == {"received": 2, "accepted": 0, "rejected": 0, "ambiguous": 2, "duplicate": 0}
    assert {r[0] for r in by_system(rt, TENANT_A, "normalized_record", s, "outcome || ':' || coalesce(canonical_id::text, 'none')")} == {"ambiguous:none"}
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.dead_letter_ingestion WHERE ingestion_id = %s", (ingestion,)) == 0
# ---------------------------------------------------------------------------------------------- resubmission
def test_an_identical_resubmission_is_a_duplicate_and_changes_nothing(rt):
    s = system()
    record = vehicle()
    first = ingest(rt, TENANT_A, [record], s)
    assert counts(first)["accepted"] == 1
    before = (events(rt, TENANT_A), scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.raw_record WHERE source_system = %s", (s,)))
    again = ingest(rt, TENANT_A, [record, record], s)
    assert again["status"] == "completed" and counts(again) == {"received": 2, "accepted": 0, "rejected": 0, "ambiguous": 0, "duplicate": 2}
    assert (events(rt, TENANT_A), scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.raw_record WHERE source_system = %s", (s,))) == before
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,)) == 1
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.data_lineage WHERE source_system = %s", (s,)) == 1
def test_the_same_key_twice_in_one_batch_is_one_normalized_record(rt):
    s = system()
    record = vehicle()
    view = ingest(rt, TENANT_A, [record, dict(record), component()], s)
    assert counts(view) == {"received": 3, "accepted": 2, "rejected": 0, "ambiguous": 0, "duplicate": 1}
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,)) == 2
def test_changed_content_updates_the_one_normalized_record_and_the_entity_version(rt):
    s = system()
    original = vehicle()
    changed = {**original, "attributes": {**original["attributes"], "trim": "FICTIONAL-TRIM-2"}}
    ingest(rt, TENANT_A, [original], s)
    first = rows(rt, TENANT_A, f"SELECT id::text, canonical_id::text, raw_record_id::text FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,))
    view = ingest(rt, TENANT_A, [changed], s)
    assert counts(view) == {"received": 1, "accepted": 1, "rejected": 0, "ambiguous": 0, "duplicate": 0}
    after = rows(rt, TENANT_A, f"SELECT id::text, canonical_id::text, raw_record_id::text, content_hash, fields FROM {SCHEMA}.normalized_record "
                               "WHERE source_system = %s", (s,))
    assert len(after) == 1 and after[0][:2] == first[0][:2] and after[0][2] != first[0][2], "one normalized record, newest raw record"
    assert after[0][3] == hash_of(changed) and after[0][4]["trim"] == "FICTIONAL-TRIM-2"
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.raw_record WHERE source_system = %s", (s,)) == 2
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.data_lineage WHERE normalized_record_id::text = %s", (after[0][0],)) == 2
    assert scalar(rt, TENANT_A, f"SELECT version FROM {SCHEMA}.canonical_vehicle WHERE canonical_id::text = %s", (after[0][1],)) == 2
    changes = [r[0] for r in rows(rt, TENANT_A, f"SELECT payload->'payload'->>'change' FROM {SCHEMA}.outbox WHERE payload->'payload'->>'canonicalId' = %s "
                                                "ORDER BY created_at", (after[0][1],))]
    assert changes == ["created", "updated"]
    back = ingest(rt, TENANT_A, [original], s)
    assert counts(back)["accepted"] == 1, "content that differs from the stored one is processed, even if seen before"
    assert scalar(rt, TENANT_A, f"SELECT content_hash FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,)) == hash_of(original)
def test_the_same_key_twice_in_a_batch_with_different_content_keeps_the_later_one(rt):
    s = system()
    one = vehicle()
    two = {**one, "attributes": {**one["attributes"], "plant": "FICTIONAL-PLANT-2"}}
    view = ingest(rt, TENANT_A, [one, two], s)
    assert counts(view)["accepted"] == 2
    assert rows(rt, TENANT_A, f"SELECT content_hash, fields->>'plant' FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,)) == [
        (hash_of(two), "FICTIONAL-PLANT-2")]
def test_the_record_key_is_scoped_by_source_system_and_entity_type(rt):
    key = f"FICT-KEY-{token()}"
    a, b = system(), system()
    ingest(rt, TENANT_A, [vehicle(key)], a)
    ingest(rt, TENANT_A, [vehicle(key)], b)
    ingest(rt, TENANT_A, [{**component(key)}], a)
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.normalized_record WHERE source_system IN (%s, %s)", (a, b)) == 3
def test_a_source_record_key_is_not_stored_in_clear_outside_the_raw_record(rt):
    s = system()
    key = f"FICT-KEY-{token()}"
    ingest(rt, TENANT_A, [vehicle(key)], s)
    text = rows(rt, TENANT_A, f"SELECT row_to_json(n)::text FROM {SCHEMA}.normalized_record n WHERE source_system = %s", (s,))[0][0]
    assert key not in text
# ---------------------------------------------------------------------------------------------- processing
def test_processing_resumes_where_it_stopped_and_is_idempotent(rt):
    s = system()
    records = [vehicle(), component(), software()]
    view, pending = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.submit(conn, rt.keys, TENANT_A, "erp", Batch(s, records)))
    assert pending and view["status"] == "accepted" and counts(view)["received"] == 3
    ingestion = view["ingestionId"]
    pending_ids = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.pending_raw_ids(conn, ingestion))
    assert len(pending_ids) == 3
    # a worker that crashed after the first record
    assert rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.start(conn, ingestion)) == "accepted"
    assert rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.normalize_one(conn, rt.resolver, rt.keys, TENANT_A, pending_ids[0])) == "resolved"
    assert rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.get_ingestion(conn, ingestion))["status"] == "processing"
    assert pipeline.process(rt.tenant_db, rt.resolver, rt.keys, TENANT_A, ingestion) == "completed"
    done = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.get_ingestion(conn, ingestion))
    assert done["status"] == "completed" and counts(done) == {"received": 3, "accepted": 3, "rejected": 0, "ambiguous": 0, "duplicate": 0}
    snapshot_of = lambda: (events(rt, TENANT_A), scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.data_lineage WHERE source_system = %s", (s,)))  # noqa: E731
    before = snapshot_of()
    assert pipeline.process(rt.tenant_db, rt.resolver, rt.keys, TENANT_A, ingestion) == "completed"
    assert rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.normalize_one(conn, rt.resolver, rt.keys, TENANT_A, pending_ids[1])) == "skipped"
    assert snapshot_of() == before == (before[0], 3)
def test_a_failed_ingestion_is_left_alone_and_an_unknown_one_is_ignored(rt):
    s = system()
    view, _ = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.submit(conn, rt.keys, TENANT_A, "erp", Batch(s, [vehicle()])))
    ingestion = view["ingestionId"]
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.fail(conn, ingestion))
    failed = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.get_ingestion(conn, ingestion))
    assert failed["status"] == "failed" and failed["completedAt"]
    assert pipeline.process(rt.tenant_db, rt.resolver, rt.keys, TENANT_A, ingestion) == "failed"
    assert scalar(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.normalized_record WHERE source_system = %s", (s,)) == 0
    assert pipeline.process(rt.tenant_db, rt.resolver, rt.keys, TENANT_A, "11111111-2222-4333-8444-555555555555") is None
# ---------------------------------------------------------------------------------------------- tenant isolation
def test_tenant_a_and_tenant_b_never_see_each_others_ingestions_or_records(rt):
    s = system()
    record = vehicle()
    view_a = ingest(rt, TENANT_A, [record, component()], s)
    view_b = ingest(rt, TENANT_B, [record], s)
    assert counts(view_a)["accepted"] == 2 and counts(view_b)["accepted"] == 1, "the same record in another tenant is not a duplicate"
    for owner, other, view in ((TENANT_A, TENANT_B, view_a), (TENANT_B, TENANT_A, view_b)):
        assert rt.tenant_db.in_tenant_transaction(other, lambda conn: pipeline.get_ingestion(conn, view["ingestionId"])) is None
        assert rt.tenant_db.in_tenant_transaction(owner, lambda conn: pipeline.get_ingestion(conn, view["ingestionId"])) == view
        assert pipeline.process(rt.tenant_db, rt.resolver, rt.keys, other, view["ingestionId"]) is None, "a tenant cannot run another's ingestion"
        for table in ("ingestion", "raw_record", "normalized_record", "data_lineage", "dead_letter_ingestion"):
            tenants = {r[0] for r in rows(rt, owner, f"SELECT tenant_id::text FROM {SCHEMA}.{table}")}
            assert tenants <= {owner}, (table, tenants)
    canonical_a = scalar(rt, TENANT_A, f"SELECT canonical_id::text FROM {SCHEMA}.normalized_record WHERE source_system = %s AND entity_type = 'vehicle'", (s,))
    canonical_b = scalar(rt, TENANT_B, f"SELECT canonical_id::text FROM {SCHEMA}.normalized_record WHERE source_system = %s AND entity_type = 'vehicle'", (s,))
    assert canonical_a != canonical_b
