"""Task 6.9 property test (Hypothesis, 100 examples): the real Ingestion_Pipeline on PostgreSQL (Testcontainers; fixtures of
test_migrations), no broker. Each example submits fictional records of all four entity types two to five times each,
spread over one to three ingestions with invalid records mixed in, in one or both seed tenants, either processing every
ingestion before the next submission (sequential) or submitting them all first and processing in shuffled order
(interleaved, which exercises the worker's own duplicate check). Whatever the number, grouping, and order, a source
record is exactly one normalized record (Req 2.6): the counts add up, the Canonical_ID is the one a single submission
gives, and one `created` event is published and no other. Vehicles may also change content between submissions, which
still gives one normalized record and a version that moves only with the content. All data is fictional. Needs Docker."""
from __future__ import annotations
# Feature: autoreliance-phase1-foundation-release-wedge, Property 6: Duplicate submission yields exactly one normalized record
import copy
import itertools
import json
from datetime import datetime, timezone
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from app.data_readiness import pipeline
from app.data_readiness.ingest_schema import Batch
from ingest_support import TENANT_A, TENANT_B, component, rows, runtime, snapshot, software, vehicle
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
MAKERS = {"vehicle": vehicle, "component-instance": component, "software-artifact": software, "configuration-snapshot": snapshot}
SYSTEMS = itertools.count(1)
@pytest.fixture(scope="module")
def rt(migrated):
    return runtime(migrated)
@st.composite
def plans(draw):
    return {"kinds": draw(st.lists(st.sampled_from(sorted(MAKERS)), min_size=1, max_size=4)),
            "times": [draw(st.integers(2, 5)) for _ in range(4)], "changes": draw(st.booleans()),
            "mode": draw(st.sampled_from(["sequential", "interleaved"])), "batches": draw(st.integers(1, 3)),
            "tenants": draw(st.sampled_from([(TENANT_A,), (TENANT_B,), (TENANT_A, TENANT_B)])), "noise": draw(st.integers(0, 2)),
            "random": draw(st.randoms(use_true_random=False))}
def changed(record: dict) -> dict:
    other = copy.deepcopy(record)
    other["attributes"]["trim"] = "FICTIONAL-TRIM-CHANGED"
    return other
def batches_of(plan: dict, records: list[dict]) -> tuple[list[list], int]:
    """The submissions of one tenant, shuffled into ingestions, and the number of valid submissions."""
    random = plan["random"]
    items = []
    for record, times in zip(records, plan["times"]):
        for _ in range(times):
            items.append(changed(record) if plan["changes"] and record["entityType"] == "vehicle" and random.random() < 0.5 else record)
    random.shuffle(items)
    batches = [[] for _ in range(plan["batches"])]
    for item in items:
        batches[random.randrange(len(batches))].append(item)
    for _ in range(plan["noise"]):
        batches[random.randrange(len(batches))].append("not a record")
    return [b for b in batches if b], len(items)
def run(rt, plan: dict, tenant: str, system: str, batches: list[list]) -> None:
    submitted = []
    for batch in batches:
        view, pending = rt.tenant_db.in_tenant_transaction(
            tenant, lambda conn, batch=batch: pipeline.submit(conn, rt.keys, tenant, "erp", Batch(system, batch)))
        if pending and plan["mode"] == "sequential":
            pipeline.process(rt.tenant_db, rt.resolver, rt.keys, tenant, view["ingestionId"])
        elif pending:
            submitted.append(view["ingestionId"])
    plan["random"].shuffle(submitted)
    for ingestion in submitted:
        pipeline.process(rt.tenant_db, rt.resolver, rt.keys, tenant, ingestion)
def group(rt, tenant, sql, params=()):
    return rows(rt, tenant, sql, params)
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(plan=plans())
def test_submitting_a_record_more_than_once_yields_exactly_one_normalized_record(rt, plan):
    system = f"FICT-DUP-{next(SYSTEMS):05d}"
    records = [MAKERS[kind]() for kind in plan["kinds"]]
    for tenant in plan["tenants"]:
        batches, valid = batches_of(plan, records)
        run(rt, plan, tenant, system, batches)
        distinct = len(records)
        wanted = {pipeline.natural_key_hash(rt.keys, tenant, r["entityType"], r["sourceRecordKey"]): r for r in records}
        normalized = group(rt, tenant, f"SELECT id::text, natural_key_hash, content_hash, canonical_id::text, raw_record_id::text, outcome "
                                       f"FROM {SCHEMA}.normalized_record WHERE source_system = %s", (system,))
        assert len(normalized) == distinct and {n[1] for n in normalized} == set(wanted), "exactly one normalized record per source record"
        assert all(n[5] == "resolved" for n in normalized)
        by_hash = {n[1]: n for n in normalized}
        raw = group(rt, tenant, f"SELECT id::text, payload_bytes, content_hash FROM {SCHEMA}.raw_record WHERE source_system = %s", (system,))
        lineage = {r[0]: r[1] for r in group(rt, tenant, f"SELECT raw_record_id::text, normalized_record_id::text FROM {SCHEMA}.data_lineage "
                                                         "WHERE source_system = %s", (system,))}
        assert set(lineage) == {r[0] for r in raw}, "every stored raw record has exactly one lineage row"
        for raw_id, payload, _ in raw:
            body = json.loads(bytes(payload))
            key = pipeline.natural_key_hash(rt.keys, tenant, body["entityType"], body["sourceRecordKey"])
            assert lineage[raw_id] == by_hash[key][0], "the lineage row points at the one normalized record of the key"
        counts = group(rt, tenant, f"SELECT sum(received)::int, sum(accepted)::int, sum(rejected)::int, sum(ambiguous)::int, sum(duplicate)::int "
                                   f"FROM {SCHEMA}.ingestion WHERE source_system = %s", (system,))[0]
        if plan["changes"]:  # changed content is accepted again, identical content is a duplicate: nothing is lost or counted twice
            assert (counts[0], counts[2], counts[3]) == (valid + plan["noise"], plan["noise"], 0)
            assert counts[1] + counts[4] == valid and counts[1] >= distinct
        else:
            assert counts == (valid + plan["noise"], distinct, plan["noise"], 0, valid - distinct), "one accepted per record, the rest duplicates"
        canonical = [n[3] for n in normalized]
        events = group(rt, tenant, f"SELECT payload->'payload'->>'canonicalId', payload->'payload'->>'change', (payload->'payload'->>'entityVersion')::int "
                                   f"FROM {SCHEMA}.outbox WHERE payload->'payload'->>'canonicalId' = ANY(%s) ORDER BY created_at", (canonical,))
        for canonical_id in canonical:
            mine = [(e[1], e[2]) for e in events if e[0] == canonical_id]
            assert [c for c, _ in mine].count("created") == 1 and mine[0] == ("created", 1)
            assert [v for _, v in mine] == list(range(1, len(mine) + 1)), "versions only move forward, one event each"
        stored = {n[1]: n for n in normalized}
        for key, record in wanted.items():
            contents = {r[2] for r in raw if json.loads(bytes(r[1]))["sourceRecordKey"] == record["sourceRecordKey"]}
            assert stored[key][2] in contents, "the normalized record holds the content of a submitted raw record"
        if not plan["changes"]:
            assert all(len([e for e in events if e[0] == c]) == 1 for c in canonical), "identical submissions publish exactly one event"
            if plan["mode"] == "sequential":
                assert len(raw) == distinct, "an identical resubmission after processing stores no new raw record"
            # the Canonical_ID is the one a single submission gives: a control submission in another source system resolves to it
            control = f"{system}-CONTROL"
            view, pending = rt.tenant_db.in_tenant_transaction(
                tenant, lambda conn: pipeline.submit(conn, rt.keys, tenant, "erp", Batch(control, records)))
            pipeline.process(rt.tenant_db, rt.resolver, rt.keys, tenant, view["ingestionId"])
            single = {r[0]: r[1] for r in group(rt, tenant, f"SELECT natural_key_hash, canonical_id::text FROM {SCHEMA}.normalized_record "
                                                            "WHERE source_system = %s", (control,))}
            assert single == {n[1]: n[3] for n in normalized}
            assert len(group(rt, tenant, f"SELECT 1 FROM {SCHEMA}.outbox WHERE payload->'payload'->>'canonicalId' = ANY(%s)", (canonical,))) == len(events), \
                "the control submission changes nothing"
