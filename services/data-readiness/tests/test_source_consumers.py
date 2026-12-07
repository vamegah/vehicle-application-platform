"""Task 6.13a Testcontainers tests of the four ERP and MES consumers: PostgreSQL and Kafka from the images pinned in
platform/docker-compose.yml, the topics of platform/kafka/topics.txt, the real InboxConsumer (one per topic and group), the real
handlers and the real Entity_Resolver. Each test works on its own record (a fresh naturalKey), so the tests do not depend on each other.
All data is fictional. Needs Docker."""
from __future__ import annotations
import dataclasses
import itertools
import json
import secrets
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Callable
import psycopg
import pytest
from autoreliance_events import content_hash, natural_key, partition_key, source_record_event_id
from autoreliance_events.inbox import FailureKind, InboxConsumer, Kind, consumer_config
from autoreliance_events.outbox import producer_config
from confluent_kafka import Consumer, Producer
from app.data_readiness import source_erp_masterdata, source_erp_purchaseorder, source_mes_quality, source_mes_workorder
from app.data_readiness.resolver import EntityResolver
from app.data_readiness.source_handler import SourceHandler, SourceTopic
from ingest_support import Keys, fictional_vin
from test_ingest_to_kafka import kafka  # noqa: F401 (the kafka fixture)
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
SOURCE = "FICTIONAL-SRC"
SPECS = {m.SPEC.topic: m.SPEC for m in (source_erp_masterdata, source_erp_purchaseorder, source_mes_workorder, source_mes_quality)}
TOPICS = sorted(SPECS)
def ts(n: int) -> str:
    return f"2026-11-02T10:00:{n:02d}.000Z"
# ------------------------------------------------------------------------------------------------ one record of each topic
@dataclass(frozen=True)
class Record:
    topic: str
    nk: str
    payload: Callable[[int], dict]  # variant -> payload; a different variant is different content
    effects: dict  # the first application's expected change of counts()
def record(topic: str, tag: str | None = None) -> Record:
    tag = tag or uuid.uuid4().hex[:10].upper()
    t = "2026-11-02T09:00:00.000Z"
    if topic == "erp.masterdata.changed":
        part = f"FICT-PN-{tag}"
        return Record(topic, natural_key(SOURCE, "part", part, "FICT-PLANT"), lambda v: {
            "masterDataType": "part", "changeType": "updated", "changedAt": t, "partNumber": part, "description": f"fictional revision {v}"},
            {"components": 0, "software": 0, "events": 0, "issues": 0})
    if topic == "erp.purchaseorder.updated":
        po = f"FICT-PO-{tag}"
        return Record(topic, natural_key(SOURCE, po), lambda v: {
            "purchaseOrderNumber": po, "supplierCode": "FICT-SUP", "status": "open", "updatedAt": t,
            "lines": [{"lineNumber": 1, "partNumber": f"FICT-PN-{tag}", "supplierBatch": f"FICT-BATCH-{tag}", "quantityOrdered": 10,
                       "quantityDelivered": v}]}, {"components": 1, "software": 0, "events": 1, "issues": 0})
    if topic == "mes.workorder.reported":
        wo, vin = f"FICT-WO-{tag}", fictional_vin()
        return Record(topic, natural_key(SOURCE, "FICT-PLANT", wo), lambda v: {
            "workOrderNumber": wo, "plant": "FICT-PLANT", "vin": vin, "status": "in-progress", "reportedAt": ts(v % 60),
            "installedSoftware": [{"ecu": f"FICT-ECU-{tag}-{i}", "firmwareVersion": "1.0.0", "calibrationId": f"FICT-CAL-{tag}-{i}"}
                                  for i in range(2)]}, {"components": 0, "software": 2, "events": 2, "issues": 1})
    inspection, vin = f"FICT-INS-{tag}", fictional_vin()
    return Record(topic, natural_key(SOURCE, "FICT-PLANT", inspection), lambda v: {
        "inspectionId": inspection, "workOrderNumber": f"FICT-WO-{tag}", "station": f"FICT-STATION-{v}", "result": "pass", "vin": vin,
        "inspectedAt": t}, {"components": 0, "software": 0, "events": 0, "issues": 1})
def event(rec: Record, tenant: str, variant: int, at: int, version: int | None = None, **overrides) -> dict:
    payload = rec.payload(variant)
    digest, extracted = content_hash(payload), ts(at)
    e = {"eventId": source_record_event_id(tenant, rec.topic, rec.nk, digest, extracted), "eventType": rec.topic, "version": 1,
         "tenantId": tenant, "occurredAt": extracted, "sourceSystem": SOURCE, "naturalKey": rec.nk, "contentHash": digest,
         "extractedAt": extracted, "payload": payload}
    if version is not None:
        e["sourceRecordVersion"] = version
    e.update(overrides)
    return e
def resend(e: dict, **changes) -> dict:
    """The same event with changed fields and the eventId recomputed (the schema checks it)."""
    e = {**e, **changes}
    e["eventId"] = source_record_event_id(e["tenantId"], e["eventType"], e["naturalKey"], e["contentHash"], e["extractedAt"])
    return e
# ------------------------------------------------------------------------------------------------ the consumers under test
def connect(db: dict) -> psycopg.Connection:
    return psycopg.connect(host=db["host"], port=db["port"], dbname="autoreliance", user=SCHEMA, password=db["credentials"][SCHEMA])
def q(db: dict, tenant: str, sql: str, params=()) -> list:
    with connect(db) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
            return conn.execute(sql, params).fetchall()
class State:
    """What a test changes: the resolver, the apply step, and the authorized tenants. The consumers live for the module."""
    def __init__(self):
        self.reset()
    def reset(self):
        self.resolver = EntityResolver(Keys())
        self.metrics: list[tuple[str, str]] = []
        self.replace: dict[str, SourceTopic] = {}
        self.authorized = (TENANT_A, TENANT_B)
    def handler(self, topic: str):
        spec = self.replace.get(topic, SPECS[topic])
        return SourceHandler(spec, self.resolver, lambda name, t: self.metrics.append((name, t)))
@pytest.fixture(scope="module")
def state():
    return State()
@pytest.fixture(autouse=True)
def fresh_state(state):
    state.reset()
    yield
    state.reset()
@pytest.fixture(scope="module")
def producer(kafka):
    p = Producer(producer_config(kafka, "source-consumers-test"))
    yield p
    p.flush(10)
@pytest.fixture(scope="module")
def consumers(migrated, kafka, producer, state):
    out, kafka_consumers = {}, []
    for topic, spec in SPECS.items():
        kc = Consumer(consumer_config(kafka, spec.group, f"{spec.group}-test"))
        kafka_consumers.append(kc)
        out[topic] = InboxConsumer(lambda: connect(migrated), spec.inbox_settings(max_attempts=3, backoff=0.01, dead_letter_timeout=10.0),
                                   lambda: set(state.authorized), kc, producer,
                                   lambda conn, e, topic=topic: state.handler(topic)(conn, e))
        out[topic].subscribe()
    yield out
    for kc in kafka_consumers:
        kc.close()
def publish(producer, e: dict, key_tenant: str | None = None) -> None:
    errors = []
    key = partition_key(key_tenant or e["tenantId"], e["naturalKey"])
    producer.produce(e["eventType"], value=json.dumps(e).encode(), key=key.encode(), on_delivery=lambda err, _m: errors.append(err))
    producer.flush(30)
    assert errors == [None]
def run(consumers, producer, events: list[dict], key_tenant: str | None = None, wait: float = 60.0) -> list:
    """Publish the events, in order, to their topics; consume until each has an outcome. Returns the outcomes by topic and arrival."""
    for e in events:
        publish(producer, e, key_tenant)
    expected = {t: sum(1 for e in events if e["eventType"] == t) for t in {e["eventType"] for e in events}}
    got: dict[str, list] = {t: [] for t in expected}
    deadline = time.monotonic() + wait
    while any(len(got[t]) < n for t, n in expected.items()) and time.monotonic() < deadline:
        for t in expected:
            if len(got[t]) < expected[t]:
                got[t] += consumers[t].poll_once(0.3)
    assert all(len(got[t]) == n for t, n in expected.items()), {t: len(v) for t, v in got.items()}
    return [o for t in expected for o in got[t]]
def one(consumers, producer, e: dict, **kw):
    [outcome] = run(consumers, producer, [e], **kw)
    return outcome
def dead_letter(kafka, topic: str, event_id: str, wait: float = 30.0) -> dict:
    c = Consumer({"bootstrap.servers": kafka, "group.id": f"dlt-reader-{uuid.uuid4()}", "auto.offset.reset": "earliest"})
    c.subscribe([f"dlt.{SPECS[topic].group}"])
    deadline = time.monotonic() + wait
    try:
        while time.monotonic() < deadline:
            m = c.poll(0.5)
            if m is not None and m.error() is None:
                record_ = json.loads(m.value())
                if record_["originalEventId"] == event_id:
                    return record_
    finally:
        c.close()
    raise AssertionError(f"no dead letter for {event_id}")
def counts(db: dict, tenant: str) -> dict:
    one_ = lambda sql: q(db, tenant, sql)[0][0]  # noqa: E731
    return {"components": one_(f"SELECT count(*) FROM {SCHEMA}.canonical_component_instance"),
            "software": one_(f"SELECT count(*) FROM {SCHEMA}.canonical_software_artifact"),
            "events": one_(f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = 'vehicle.identity.resolved'"),
            "issues": one_(f"SELECT count(*) FROM {SCHEMA}.identity_resolution_issue"),
            "states": one_(f"SELECT count(*) FROM {SCHEMA}.source_record_state"),
            "inbox": one_(f"SELECT count(*) FROM {SCHEMA}.inbox_event")}
def delta(before: dict, after: dict) -> dict:
    return {k: after[k] - before[k] for k in before}
NOTHING = {"components": 0, "software": 0, "events": 0, "issues": 0, "states": 0, "inbox": 0}
def stored(db: dict, tenant: str, rec: Record) -> tuple | None:
    rows = q(db, tenant, f"SELECT source_record_version, extracted_at, content_hash FROM {SCHEMA}.source_record_state "
                         "WHERE topic = %s AND natural_key = %s", (rec.topic, rec.nk))
    return None if not rows else (rows[0][0], rows[0][1].strftime("%Y-%m-%dT%H:%M:%S.000Z"), rows[0][2])
def winner(rec: Record, variant: int, at: int, version: int | None = None) -> tuple:
    return (version, ts(at), content_hash(rec.payload(variant)))
# ------------------------------------------------------------------------------------------------ the valid path and redelivery
@pytest.mark.parametrize("topic", TOPICS)
def test_a_valid_event_writes_its_state_and_the_expected_canonical_rows_and_identity_events(migrated, consumers, producer, topic):
    rec = record(topic)
    before = counts(migrated, TENANT_A)
    e = event(rec, TENANT_A, 0, 1)
    outcome = one(consumers, producer, e)
    assert (outcome.kind, outcome.attempts) == (Kind.PROCESSED, 1)
    assert delta(before, counts(migrated, TENANT_A)) == {**rec.effects, "states": 1, "inbox": 1}
    assert stored(migrated, TENANT_A, rec) == winner(rec, 0, 1)
@pytest.mark.parametrize("topic", TOPICS)
def test_a_redelivered_event_changes_nothing(migrated, consumers, producer, topic):
    rec = record(topic)
    e = event(rec, TENANT_A, 0, 1)
    assert one(consumers, producer, e).kind is Kind.PROCESSED
    before = counts(migrated, TENANT_A)
    assert one(consumers, producer, e).kind is Kind.DUPLICATE
    assert delta(before, counts(migrated, TENANT_A)) == NOTHING
# ------------------------------------------------------------------------------------------------ ordering
@pytest.mark.parametrize("topic", TOPICS)
def test_a_lower_version_after_a_higher_one_changes_nothing(migrated, consumers, producer, topic):
    rec = record(topic)
    run(consumers, producer, [event(rec, TENANT_A, 1, 1, version=2)])
    before = counts(migrated, TENANT_A)
    run(consumers, producer, [event(rec, TENANT_A, 0, 5, version=1)])  # later in time but a lower version
    assert stored(migrated, TENANT_A, rec) == winner(rec, 1, 1, 2)
    assert delta(before, counts(migrated, TENANT_A)) == {**NOTHING, "inbox": 1}
@pytest.mark.parametrize("topic", TOPICS)
def test_an_earlier_extraction_after_a_later_one_changes_nothing_when_versions_are_absent(migrated, consumers, producer, topic):
    rec = record(topic)
    run(consumers, producer, [event(rec, TENANT_A, 1, 5)])
    run(consumers, producer, [event(rec, TENANT_A, 0, 2)])
    assert stored(migrated, TENANT_A, rec) == winner(rec, 1, 5)
@pytest.mark.parametrize("topic", TOPICS)
def test_an_equal_content_hash_changes_nothing_but_a_later_one_advances_the_stored_position(migrated, consumers, producer, topic):
    rec = record(topic)
    run(consumers, producer, [event(rec, TENANT_A, 0, 5)])
    before = counts(migrated, TENANT_A)
    assert one(consumers, producer, event(rec, TENANT_A, 0, 9)).kind is Kind.PROCESSED
    assert stored(migrated, TENANT_A, rec) == winner(rec, 0, 9), "the same content extracted later advances the position (ADVANCE)"
    assert delta(before, counts(migrated, TENANT_A)) == {**NOTHING, "inbox": 1}, "and changes nothing else"
    assert one(consumers, producer, event(rec, TENANT_A, 0, 2)).kind is Kind.PROCESSED
    assert stored(migrated, TENANT_A, rec) == winner(rec, 0, 9), "the same content extracted earlier is a no-op"
@pytest.mark.parametrize("topic", TOPICS)
def test_a_revert_delivered_out_of_order_ends_on_the_latest_content(migrated, consumers, producer, topic):
    """A@1, B@2, A@3 in time order and as A@1, A@3, B@2 end in the same state, A@3 (the ADR-016 amendment of 2026-12-05)."""
    in_time, shuffled = record(topic), record(topic)
    run(consumers, producer, [event(in_time, TENANT_A, 0, 1), event(in_time, TENANT_A, 1, 2), event(in_time, TENANT_A, 0, 3)])
    run(consumers, producer, [event(shuffled, TENANT_A, 0, 1), event(shuffled, TENANT_A, 0, 3), event(shuffled, TENANT_A, 1, 2)])
    assert stored(migrated, TENANT_A, in_time) == winner(in_time, 0, 3)
    assert stored(migrated, TENANT_A, shuffled) == winner(shuffled, 0, 3)
@pytest.mark.parametrize("topic", TOPICS)
def test_an_a_to_b_to_a_revert_is_applied(migrated, consumers, producer, topic):
    rec = record(topic)
    run(consumers, producer, [event(rec, TENANT_A, 0, 1), event(rec, TENANT_A, 1, 2)])
    assert stored(migrated, TENANT_A, rec) == winner(rec, 1, 2)
    run(consumers, producer, [event(rec, TENANT_A, 0, 3)])
    assert stored(migrated, TENANT_A, rec) == winner(rec, 0, 3)
@pytest.mark.parametrize("topic", TOPICS)
def test_events_delivered_in_any_order_end_in_the_same_final_state(migrated, consumers, producer, topic):
    permutations = list(itertools.permutations(range(3)))
    records = [record(topic) for _ in permutations]
    batch = []
    for rec, order in zip(records, permutations):
        events = [event(rec, TENANT_A, v, v + 1) for v in range(3)]  # variant v is extracted at v + 1: the last variant wins
        batch += [events[i] for i in order]
    run(consumers, producer, batch)
    for rec in records:
        assert stored(migrated, TENANT_A, rec) == winner(rec, 2, 3)
@pytest.mark.parametrize("topic", TOPICS)
def test_mixed_presence_of_the_version_is_ordered_by_extraction_time_and_counted(migrated, consumers, producer, state, topic):
    rec = record(topic)
    run(consumers, producer, [event(rec, TENANT_A, 0, 1, version=9)])
    assert state.metrics == []
    run(consumers, producer, [event(rec, TENANT_A, 1, 2)])  # no version, later: applied by extractedAt
    assert stored(migrated, TENANT_A, rec) == winner(rec, 1, 2)
    assert state.metrics == [("source_version_mixed", topic)]
    run(consumers, producer, [resend(event(rec, TENANT_A, 0, 1, version=9), extractedAt=ts(0), occurredAt=ts(0))])  # a versioned event extracted earlier
    assert stored(migrated, TENANT_A, rec) == winner(rec, 1, 2) and state.metrics.count(("source_version_mixed", topic)) == 2
@pytest.mark.parametrize("topic", TOPICS)
def test_equal_versions_with_different_content_are_counted_and_ordered_by_extraction_time(migrated, consumers, producer, state, topic):
    rec = record(topic)
    run(consumers, producer, [event(rec, TENANT_A, 0, 1, version=3), event(rec, TENANT_A, 1, 2, version=3)])
    assert stored(migrated, TENANT_A, rec) == winner(rec, 1, 2, 3)
    assert state.metrics == [("source_version_conflict", topic)]
# ------------------------------------------------------------------------------------------------ dead letters
@pytest.mark.parametrize("topic", TOPICS)
def test_a_schema_invalid_event_goes_to_its_groups_dead_letter_topic(migrated, kafka, consumers, producer, topic):
    rec = record(topic)
    e = event(rec, TENANT_A, 0, 1)
    del e["payload"][next(iter(e["payload"]))]  # a required field (the first of each payload is required)
    outcome = one(consumers, producer, e)
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.SCHEMA_INVALID)
    assert dead_letter(kafka, topic, e["eventId"])["failureKind"] == "schema-invalid"
@pytest.mark.parametrize("topic", TOPICS)
def test_an_unsupported_version_goes_to_its_groups_dead_letter_topic(migrated, kafka, consumers, producer, topic):
    e = event(record(topic), TENANT_A, 0, 1)
    e["version"] = 2
    outcome = one(consumers, producer, e)
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.UNSUPPORTED_VERSION)
    assert dead_letter(kafka, topic, e["eventId"])["failureKind"] == "unsupported-version"
@pytest.mark.parametrize("topic", TOPICS)
def test_a_wrong_tenant_event_goes_to_the_dead_letter_topic_with_an_audit_event(migrated, kafka, consumers, producer, state, topic):
    state.authorized = (TENANT_B,)
    rec = record(topic)
    e = event(rec, TENANT_A, 0, 1)
    before = counts(migrated, TENANT_A)
    outcome = one(consumers, producer, e)
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.TENANT_MISMATCH)
    assert dead_letter(kafka, topic, e["eventId"])["failureKind"] == "tenant-mismatch"
    audits = q(migrated, TENANT_A, f"SELECT payload->'payload'->>'action' FROM {SCHEMA}.outbox WHERE event_type = 'audit.event.recorded' "
                                   "AND payload->'payload'->>'resourceId' = %s", (e["eventId"],))
    assert audits == [("event.tenant-mismatch",)]
    assert stored(migrated, TENANT_A, rec) is None and delta(before, counts(migrated, TENANT_A))["states"] == 0
@pytest.mark.parametrize("topic", TOPICS)
def test_a_natural_key_that_disagrees_with_the_payload_is_dead_lettered_at_once(migrated, kafka, consumers, producer, topic):
    rec = record(topic)
    other = record(topic)
    e = event(rec, TENANT_A, 0, 1, naturalKey=other.nk)  # a well-formed key of another record
    e = resend(e)
    outcome = one(consumers, producer, e)
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 1, FailureKind.SCHEMA_INVALID)
    assert dead_letter(kafka, topic, e["eventId"])["failureReason"] == "natural-key-mismatch"
    assert stored(migrated, TENANT_A, other) is None
@pytest.mark.parametrize("topic", TOPICS)
def test_a_content_hash_that_is_not_the_hash_of_the_payload_is_dead_lettered_at_once(migrated, kafka, consumers, producer, topic):
    """The envelope validation of the inbox library already checks contentHash against the payload; the handler checks it again."""
    rec = record(topic)
    e = resend(event(rec, TENANT_A, 0, 1), contentHash=secrets.token_hex(32))
    outcome = one(consumers, producer, e)
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 1, FailureKind.SCHEMA_INVALID)
    assert any("contentHash" in message for message in dead_letter(kafka, topic, e["eventId"])["validationErrors"])
    assert stored(migrated, TENANT_A, rec) is None
@pytest.mark.parametrize("topic", TOPICS)
def test_the_handler_itself_refuses_a_content_hash_that_is_not_the_hash_of_the_payload(migrated, topic):
    from autoreliance_events import TraceContext
    from autoreliance_events.inbox import HandlerFailure, InboundEvent
    rec = record(topic)
    e = resend(event(rec, TENANT_A, 0, 1), contentHash=secrets.token_hex(32))
    inbound = InboundEvent(e, e["eventId"], TENANT_A, topic, 1, topic, 0, 0, None,
                           TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"))
    with connect(migrated) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (TENANT_A,))
            with pytest.raises(HandlerFailure) as refused:
                SourceHandler(SPECS[topic], EntityResolver(Keys()))(conn, inbound)
    assert (refused.value.reason, refused.value.retry) == ("content-hash-mismatch", False)
@pytest.mark.parametrize("topic", TOPICS)
def test_a_failure_after_the_state_is_written_is_retried_then_dead_lettered_with_nothing_kept(migrated, kafka, consumers, producer, state, topic):
    spec = SPECS[topic]
    def failing(conn, resolver, tenant, source_system, payload):
        spec.apply(conn, resolver, tenant, source_system, payload)  # the real work first, then the failure
        raise RuntimeError("simulated failure after the state change")
    state.replace[topic] = dataclasses.replace(spec, apply=failing)
    rec = record(topic)
    e = event(rec, TENANT_A, 0, 1)
    before = counts(migrated, TENANT_A)
    outcome = one(consumers, producer, e)
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 3, FailureKind.PROCESSING_FAILED)
    assert dead_letter(kafka, topic, e["eventId"])["failureKind"] == "processing-failed"
    assert stored(migrated, TENANT_A, rec) is None
    assert delta(before, counts(migrated, TENANT_A)) == NOTHING, "no state, canonical row, event, issue, or inbox row remains"
# ------------------------------------------------------------------------------------------------ tenants
@pytest.mark.parametrize("topic", TOPICS)
def test_two_tenants_keep_separate_state_for_the_same_natural_key(migrated, consumers, producer, topic):
    rec = record(topic)
    run(consumers, producer, [event(rec, TENANT_A, 0, 1, version=1)])
    run(consumers, producer, [event(rec, TENANT_B, 1, 5, version=7)])
    run(consumers, producer, [event(rec, TENANT_A, 2, 2, version=2)])  # tenant B's higher version does not decide tenant A's order
    assert stored(migrated, TENANT_A, rec) == winner(rec, 2, 2, 2)
    assert stored(migrated, TENANT_B, rec) == winner(rec, 1, 5, 7)
# ------------------------------------------------------------------------------------------------ a known VIN, and the four groups
def test_a_known_vin_is_found_and_nothing_is_created_or_published_for_it(migrated, consumers, producer, state):
    from ingest_support import runtime, ingest, vehicle
    vin = fictional_vin()
    rt = runtime(migrated)
    state.resolver = rt.resolver
    ingest(rt, TENANT_A, [vehicle(vin=vin)])
    rec = record("mes.quality.inspection.recorded")
    payload = rec.payload
    rec = dataclasses.replace(rec, payload=lambda v: {**payload(v), "vin": vin})
    before = counts(migrated, TENANT_A)
    assert one(consumers, producer, event(rec, TENANT_A, 0, 1)).kind is Kind.PROCESSED
    assert delta(before, counts(migrated, TENANT_A)) == {**NOTHING, "states": 1, "inbox": 1}, "no issue, no vehicle event"
def test_a_failing_topic_does_not_hold_up_the_other_three(migrated, kafka, consumers, producer, state):
    """The masterdata handler sleeps and fails on every attempt; the other three groups keep consuming meanwhile."""
    spec = SPECS["erp.masterdata.changed"]
    def stuck(conn, resolver, tenant, source_system, payload):
        time.sleep(2.0)
        raise RuntimeError("simulated poison message")
    state.replace[spec.topic] = dataclasses.replace(spec, apply=stuck)
    poison = event(record(spec.topic), TENANT_A, 0, 1)
    healthy = [event(record(t), TENANT_A, 0, 1) for t in TOPICS if t != spec.topic]
    for e in [poison, *healthy]:
        publish(producer, e)
    done: dict[str, float] = {}
    def drain(topic: str):
        want = 1
        while want and time.monotonic() < start + 90:
            for o in consumers[topic].poll_once(0.3):
                done[topic], want = time.monotonic(), want - 1
    start = time.monotonic()
    threads = [threading.Thread(target=drain, args=(t,)) for t in TOPICS]
    for t in threads:
        t.start()
    for t in threads:
        t.join(100)
    assert set(done) == set(TOPICS)
    assert all(done[t] < done[spec.topic] for t in TOPICS if t != spec.topic), "the three healthy topics finished while masterdata was still retrying"
    assert dead_letter(kafka, spec.topic, poison["eventId"])["failureKind"] == "processing-failed"
    for e in healthy:
        assert stored(migrated, TENANT_A, Record(e["eventType"], e["naturalKey"], lambda v: {}, {})) is not None
