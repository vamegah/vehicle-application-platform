"""Task 4.3 Testcontainers tests (PostgreSQL and Kafka, the images pinned in platform/docker-compose.yml) of the Python
inbox consumer against the real `release` schema migrations (V1 to V3 of release-assurance), the same tables the Java
library's tests use. Every test uses its own topic and consumer group. All data is fictional. Needs Docker."""
from __future__ import annotations

import base64
import copy
import json
import secrets
import time
import uuid
from itertools import count

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from testcontainers.core.container import DockerContainer

from autoreliance_events import TraceContext, inject_trace
from autoreliance_events.inbox import (FailureKind, HandlerFailure, InboxConsumer, Kind, Settings, TRACE_EVENT_ID, TRACE_ORIGIN,
                                       consumer_config, dead_letter_errors, dead_letter_topic, subscribed_topics)
from autoreliance_events.outbox import producer_config, write
from autoreliance_events.trace import valid_traceparent
from test_outbox import LOGIN_ROLES, PLATFORM, REPO, VECTORS, compose_image, connect, kafka  # noqa: F401  (kafka fixture)

SCHEMA, EVENT_TYPE = "release", "release.risk.scored"
TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
DERIVED_NS = uuid.UUID("0d9c3b1e-6f2a-4c8d-9b7e-1a2f3c4d5e6f")
SEED_TENANTS = ("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910")
SEQ = count(1)


@pytest.fixture(scope="module")
def db():
    creds = {r: secrets.token_hex(16) for r in LOGIN_ROLES}
    c = (DockerContainer(compose_image("postgres")).with_env("POSTGRES_DB", "autoreliance").with_env("POSTGRES_USER", "postgres")
         .with_env("POSTGRES_PASSWORD", secrets.token_hex(16))
         .with_volume_mapping(str(PLATFORM / "postgres" / "bootstrap"), "/bootstrap", "ro").with_exposed_ports(5432))
    c.start()
    try:
        deadline = time.monotonic() + 120
        while c.exec(["pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]).exit_code != 0:
            assert time.monotonic() < deadline
            time.sleep(1)
        cmd = ["psql", "-v", "ON_ERROR_STOP=1", "--no-psqlrc", "-q", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]
        for role, value in creds.items():
            cmd += ["-v", f"{role}_password={value}"]
        result = c.exec(cmd + ["-f", "/bootstrap/bootstrap.sql"])
        assert result.exit_code == 0, result.output.decode(errors="replace")
        info = {"host": c.get_container_host_ip(), "port": int(c.get_exposed_port(5432)), "creds": creds}
        with connect(info, SCHEMA) as conn:
            migrations = REPO / "services/release-assurance/src/main/resources/db/migration/release"
            for name in ("V1__baseline.sql", "V2__outbox_relay.sql", "V3__inbox_key.sql"):
                conn.execute((migrations / name).read_text(encoding="utf-8"))
            conn.execute("CREATE TABLE release.inbox_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL, event_id uuid NOT NULL)")
            conn.execute("SELECT platform.enable_tenant_rls('release.inbox_probe')")
        yield info
    finally:
        c.stop()


@pytest.fixture(scope="module")
def admin(kafka):
    return AdminClient({"bootstrap.servers": kafka})


@pytest.fixture(scope="module")
def producer(kafka):
    p = Producer(producer_config(kafka, "inbox-test-py"))
    yield p
    p.flush(10)


TENANT = next(v["event"] for v in VECTORS["validEvents"] if v["event"]["eventType"] == EVENT_TYPE)["tenantId"]
OTHER = next(t for t in SEED_TENANTS if t != TENANT)


def event() -> dict:
    e = copy.deepcopy(next(v["event"] for v in VECTORS["validEvents"] if v["event"]["eventType"] == EVENT_TYPE))
    e["eventId"] = str(uuid.uuid4())
    return e


def key_of(e) -> str:
    return f"{e['tenantId']}:{e['payload']['softwareArtifactCanonicalId']}"


def lane(admin) -> tuple[str, str]:
    n = next(SEQ)
    topic, group = f"inbox-py-test-{n}-{uuid.uuid4()}", f"data-readiness.test-{n}"
    for f in admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1),
                                  NewTopic(dead_letter_topic(group), num_partitions=1, replication_factor=1)]).values():
        f.result(30)
    return topic, group


def send(producer, topic, key, value: bytes, trace: TraceContext | None = None):
    headers = inject_trace([], trace) if trace else []
    errors = []
    producer.produce(topic, value=value, key=key.encode() if key is not None else None, headers=headers,
                     on_delivery=lambda err, _m: errors.append(err))
    producer.flush(30)
    assert errors == [None]


def send_event(producer, topic, e, trace=None, key=None):
    send(producer, topic, key or key_of(e), json.dumps(e).encode(), trace)


class ProbeHandler:
    """One probe row per event and one derived event in the outbox, both in the inbox transaction."""

    def __init__(self, fail_first: int = 0):
        self.calls, self.seen, self.fail_first = 0, [], fail_first

    def __call__(self, conn, e):
        self.calls += 1
        self.seen.append(e)
        conn.execute("INSERT INTO release.inbox_probe (id, tenant_id, event_id) VALUES (%s, %s, %s)",
                     (str(uuid.uuid4()), e.tenant_id, e.event_id))
        derived = copy.deepcopy(e.envelope)
        derived["eventId"] = str(uuid.uuid5(DERIVED_NS, e.event_id))
        write(conn, SCHEMA, derived, e.trace)
        if self.calls <= self.fail_first:
            raise RuntimeError(f"simulated failure after the state change, call {self.calls}")


def make_consumer(kafka, group):
    return Consumer(consumer_config(kafka, group, f"{group}-client"))


def inbox(db, kafka, producer, topic, group, handler, authorized, consumer=None, max_attempts=3):
    consumer = consumer or make_consumer(kafka, group)
    ic = InboxConsumer(lambda: connect(db, SCHEMA, autocommit=False),
                       Settings(SCHEMA, group, "data-readiness", frozenset({topic}), max_attempts, 0.01, 10.0),
                       lambda: set(authorized), consumer, producer, handler)
    ic.subscribe()
    return ic, consumer


def drain(ic, at_least, wait=30.0):
    out, deadline = [], time.monotonic() + wait
    while time.monotonic() < deadline and len(out) < at_least:
        out += ic.poll_once(0.5)
    out += ic.poll_once(0.5)
    return out


def tenant_count(db, tenant, sql, param) -> int:
    with connect(db, SCHEMA, autocommit=False) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
            return conn.execute(sql, (param,)).fetchone()[0]


def probes(db, tenant, event_id):
    return tenant_count(db, tenant, "SELECT count(*) FROM release.inbox_probe WHERE event_id = %s", event_id)


def inbox_rows(db, tenant, event_id):
    return tenant_count(db, tenant, "SELECT count(*) FROM release.inbox_event WHERE event_id = %s", event_id)


def derived_events(db, tenant, event_id):
    return tenant_count(db, tenant, "SELECT count(*) FROM release.outbox WHERE id = %s", str(uuid.uuid5(DERIVED_NS, event_id)))


def audit_payloads(db, tenant, event_id) -> list[dict]:
    with connect(db, SCHEMA, autocommit=False) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
            rows = conn.execute("SELECT payload FROM release.outbox WHERE event_type = 'audit.event.recorded' "
                                "AND payload->'payload'->>'resourceId' = %s", (event_id,)).fetchall()
    return [r[0]["payload"] for r in rows]


def dead_letters(kafka, group, at_least, wait=20.0) -> list:
    c = Consumer({"bootstrap.servers": kafka, "group.id": f"dlt-reader-{uuid.uuid4()}", "auto.offset.reset": "earliest"})
    c.subscribe([dead_letter_topic(group)])
    out, deadline = [], time.monotonic() + wait
    try:
        while time.monotonic() < deadline and len(out) < at_least:
            m = c.poll(0.5)
            if m is not None and m.error() is None:
                out.append(m)
        settle = time.monotonic() + 1.5
        while time.monotonic() < settle:
            m = c.poll(0.5)
            if m is not None and m.error() is None:
                out.append(m)
    finally:
        c.close()
    return out


def only_dead_letter(kafka, topic, group) -> dict:
    records = dead_letters(kafka, group, 1)
    assert len(records) == 1
    record = json.loads(records[0].value())
    assert dead_letter_errors(record) == []
    assert record["consumerGroup"] == group and record["originalTopic"] == topic
    assert (records[0].key().decode() if records[0].key() is not None else None) == record["originalKey"]
    return record


def committed(admin, kafka, topic, group) -> int:
    c = make_consumer(kafka, group)
    try:
        offset = c.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
    finally:
        c.close()
    return max(offset, 0)


# ---------------------------------------------------------------------- idempotency and atomicity

def test_a_redelivered_event_changes_no_state_and_publishes_nothing(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e, TraceContext(TRACEPARENT))
    send_event(producer, topic, e, TraceContext(TRACEPARENT))
    handler = ProbeHandler()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        assert [o.kind for o in drain(ic, 2)] == [Kind.PROCESSED, Kind.DUPLICATE]
    finally:
        consumer.close()
    assert handler.calls == 1
    assert probes(db, TENANT, e["eventId"]) == 1
    assert derived_events(db, TENANT, e["eventId"]) == 1
    assert inbox_rows(db, TENANT, e["eventId"]) == 1
    assert committed(admin, kafka, topic, group) == 2
    # Rewind the group's offset (a crash before the offset commit): a restarted consumer changes nothing.
    rewinder = make_consumer(kafka, group)
    try:
        rewinder.commit(offsets=[TopicPartition(topic, 0, 0)], asynchronous=False)
    finally:
        rewinder.close()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        assert [o.kind for o in drain(ic, 2)] == [Kind.DUPLICATE, Kind.DUPLICATE]
    finally:
        consumer.close()
    assert handler.calls == 1
    assert probes(db, TENANT, e["eventId"]) == 1
    assert derived_events(db, TENANT, e["eventId"]) == 1


def test_a_failed_attempt_leaves_no_partial_state_and_the_retry_succeeds(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e, TraceContext(TRACEPARENT))
    handler = ProbeHandler(fail_first=1)
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert (o.kind, o.attempts) == (Kind.PROCESSED, 2)
    assert handler.calls == 2
    assert probes(db, TENANT, e["eventId"]) == 1
    assert derived_events(db, TENANT, e["eventId"]) == 1
    assert inbox_rows(db, TENANT, e["eventId"]) == 1


def test_retries_up_to_the_limit_then_dead_letters_with_the_reason_and_no_state(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e, TraceContext(TRACEPARENT))
    handler = ProbeHandler(fail_first=10**6)
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert (o.kind, o.failure_kind, o.attempts) == (Kind.DEAD_LETTERED, FailureKind.PROCESSING_FAILED, 3)
    assert handler.calls == 3
    assert probes(db, TENANT, e["eventId"]) == 0
    assert derived_events(db, TENANT, e["eventId"]) == 0
    assert inbox_rows(db, TENANT, e["eventId"]) == 0
    assert committed(admin, kafka, topic, group) == 1
    dl = only_dead_letter(kafka, topic, group)
    assert dl["failureKind"] == "processing-failed" and dl["attempts"] == 3
    assert "simulated failure after the state change" in dl["failureReason"]
    assert dl["originalEventId"] == e["eventId"] and dl["tenantId"] == TENANT
    assert dl["originalHeaders"]["traceparent"] == TRACEPARENT
    assert json.loads(dl["originalValue"]) == e


# ---------------------------------------------------------------------- routing to the dead-letter topic

def test_an_invalid_event_is_dead_lettered_at_once_with_the_validation_errors(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    e["payload"]["score"] = 101
    send_event(producer, topic, e)
    handler = ProbeHandler()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.failure_kind is FailureKind.SCHEMA_INVALID and handler.calls == 0
    dl = only_dead_letter(kafka, topic, group)
    assert dl["failureKind"] == "schema-invalid" and dl["attempts"] == 1
    assert any("$.payload.score" in err for err in dl["validationErrors"])


def test_an_unsupported_version_is_dead_lettered(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    e["version"] = 2
    send_event(producer, topic, e)
    handler = ProbeHandler()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.failure_kind is FailureKind.UNSUPPORTED_VERSION and handler.calls == 0
    dl = only_dead_letter(kafka, topic, group)
    assert dl["failureKind"] == "unsupported-version" and dl["originalVersion"] == 2
    assert "version 2 is not supported" in dl["failureReason"]


def test_a_value_that_is_not_utf8_is_dead_lettered_base64_with_the_key_tenant(db, kafka, admin, producer):
    topic, group = lane(admin)
    value = bytes([0xFF, 0xFE, 0x00, 0x41])
    send(producer, topic, f"{TENANT}:fictional-artifact", value)
    ic, consumer = inbox(db, kafka, producer, topic, group, ProbeHandler(), {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.failure_kind is FailureKind.SCHEMA_INVALID
    dl = only_dead_letter(kafka, topic, group)
    assert dl["tenantId"] == TENANT and dl["originalEventId"] is None
    assert dl["originalValueEncoding"] == "base64" and base64.b64decode(dl["originalValue"]) == value


def test_a_record_with_no_determinable_tenant_is_counted_and_not_dead_lettered(db, kafka, admin, producer):
    topic, group = lane(admin)
    send(producer, topic, None, b"not json")
    ic, consumer = inbox(db, kafka, producer, topic, group, ProbeHandler(), {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.kind is Kind.UNDELIVERABLE and ic.undeliverable_count == 1
    assert committed(admin, kafka, topic, group) == 1
    assert dead_letters(kafka, group, 0, wait=0) == []


# ---------------------------------------------------------------------- tenant mismatch

def test_an_unauthorized_tenant_is_dead_lettered_and_audited(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e, TraceContext(TRACEPARENT))
    handler = ProbeHandler()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {OTHER})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.failure_kind is FailureKind.TENANT_MISMATCH and handler.calls == 0
    assert probes(db, TENANT, e["eventId"]) == 0
    assert inbox_rows(db, TENANT, e["eventId"]) == 0, "no inbox row, so a forged record cannot pre-empt the eventId"
    [audit] = audit_payloads(db, TENANT, e["eventId"])
    assert (audit["action"], audit["result"], audit["resourceType"]) == ("event.tenant-mismatch", "denied", "event")
    assert audit["actor"] == {"type": "service", "id": group}
    assert audit["traceId"] == TRACEPARENT[3:35]
    dl = only_dead_letter(kafka, topic, group)
    assert dl["failureKind"] == "tenant-mismatch" and "is not authorized" in dl["failureReason"]
    assert dl["tenantId"] == TENANT


def test_a_key_tenant_prefix_that_differs_from_the_envelope_is_a_tenant_mismatch(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e, key=f"{OTHER}:{e['payload']['softwareArtifactCanonicalId']}")
    handler = ProbeHandler()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT, OTHER})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.failure_kind is FailureKind.TENANT_MISMATCH and handler.calls == 0
    assert len(audit_payloads(db, TENANT, e["eventId"])) == 1
    assert audit_payloads(db, OTHER, e["eventId"]) == []
    assert "differs from the envelope tenantId" in only_dead_letter(kafka, topic, group)["failureReason"]


# ---------------------------------------------------------------------- trace context, reserved types, offsets

def test_a_missing_trace_context_starts_a_new_trace_with_the_link_attributes(db, kafka, admin, producer):
    topic, group = lane(admin)
    without, with_trace = event(), event()
    send_event(producer, topic, without)
    send_event(producer, topic, with_trace, TraceContext(TRACEPARENT, "vendor=fictional"))
    handler = ProbeHandler()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        assert {o.kind for o in drain(ic, 2)} == {Kind.PROCESSED}
    finally:
        consumer.close()
    first, second = handler.seen
    assert first.trace_generated and valid_traceparent(first.trace.traceparent)
    assert first.trace_attributes == {TRACE_ORIGIN: "missing-context", TRACE_EVENT_ID: without["eventId"]}
    assert not second.trace_generated and second.trace == TraceContext(TRACEPARENT, "vendor=fictional")


def test_a_reserved_event_type_is_acknowledged_without_failing(db, kafka, admin, producer):
    topic, group = lane(admin)
    reserved = {"eventId": str(uuid.uuid4()), "eventType": "warranty.claim.ingested", "version": 1, "tenantId": TENANT,
                "occurredAt": "2026-12-02T10:00:00Z", "payload": {"note": "fictional reserved Phase 2 event"}}
    send(producer, topic, f"{TENANT}:fictional-claim", json.dumps(reserved).encode())
    handler = ProbeHandler()
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.kind is Kind.RESERVED_IGNORED and handler.calls == 0
    assert committed(admin, kafka, topic, group) == 1
    assert dead_letters(kafka, group, 0, wait=0) == []


class _FailingProducer:
    def produce(self, *args, **kwargs):
        raise BufferError("simulated full producer queue")

    def flush(self, timeout=None):
        return 0


def test_an_offset_is_not_committed_when_the_dead_letter_send_fails_and_the_record_is_redelivered(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    e["version"] = 2
    send_event(producer, topic, e)
    consumer = make_consumer(kafka, group)
    settings = Settings(SCHEMA, group, "data-readiness", frozenset({topic}), 3, 0.01, 5.0)
    connect_db = lambda: connect(db, SCHEMA, autocommit=False)
    broken = InboxConsumer(connect_db, settings, lambda: {TENANT}, consumer, _FailingProducer(), ProbeHandler())
    broken.subscribe()
    try:
        deadline, raised = time.monotonic() + 30, False
        while not raised and time.monotonic() < deadline:
            try:
                broken.poll_once(0.5)
            except Exception as ex:  # DeliveryError
                assert type(ex).__name__ == "DeliveryError"
                raised = True
        assert raised
        assert committed(admin, kafka, topic, group) == 0
        working = InboxConsumer(connect_db, settings, lambda: {TENANT}, consumer, producer, ProbeHandler())
        [o] = drain(working, 1)
        assert o.failure_kind is FailureKind.UNSUPPORTED_VERSION
    finally:
        consumer.close()
    assert committed(admin, kafka, topic, group) == 1
    assert only_dead_letter(kafka, topic, group)["originalOffset"] == 0


# ---------------------------------------------------------------------- observer (task 4.5)

def test_the_observer_sees_every_record_and_its_trace_reaches_the_handler(db, kafka, admin, producer):
    from contextlib import contextmanager

    from autoreliance_events.inbox import InboxObserver

    topic, group = lane(admin)
    ok, bad = event(), event()
    bad["version"] = 2
    send_event(producer, topic, ok, TraceContext(TRACEPARENT))
    send_event(producer, topic, bad)
    consumer_span = TraceContext("00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01")
    calls = []

    class Recording(InboxObserver):
        @contextmanager
        def start(self, event, consumer_group):
            calls.append(("start", event.event_id, consumer_group, event.trace.traceparent))

            class P:
                trace = consumer_span

                def outcome(self, o):
                    calls.append(("outcome", o.kind))

            yield P()
            calls.append(("close",))

        def dead_lettered(self, consumer_group, topic_name, kind):
            calls.append(("dlt", consumer_group, topic_name, kind))

    handler = ProbeHandler()
    consumer = make_consumer(kafka, group)
    ic = InboxConsumer(lambda: connect(db, SCHEMA, autocommit=False),
                       Settings(SCHEMA, group, "data-readiness", frozenset({topic}), 3, 0.01, 10.0),
                       lambda: {TENANT}, consumer, producer, handler, Recording())
    ic.subscribe()
    try:
        assert [o.kind for o in drain(ic, 2)] == [Kind.PROCESSED, Kind.DEAD_LETTERED]
    finally:
        consumer.close()
    assert [e.trace for e in handler.seen] == [consumer_span]
    assert calls == [("start", ok["eventId"], group, TRACEPARENT), ("outcome", Kind.PROCESSED), ("close",),
                     ("dlt", group, topic, FailureKind.UNSUPPORTED_VERSION)]


# ---------------------------------------------------------------------- subscription helper

def test_the_subscription_helper_returns_the_topics_the_group_actually_consumes(db, kafka, admin, producer):
    topic, group = lane(admin)
    second = f"inbox-py-test-second-{uuid.uuid4()}"
    for f in admin.create_topics([NewTopic(second, num_partitions=2, replication_factor=1)]).values():
        f.result(30)
    consumer = make_consumer(kafka, group)
    ic = InboxConsumer(lambda: connect(db, SCHEMA, autocommit=False),
                       Settings(SCHEMA, group, "data-readiness", frozenset({topic, second}), 3, 0.01, 10.0),
                       lambda: {TENANT}, consumer, producer, ProbeHandler())
    ic.subscribe()
    try:
        deadline = time.monotonic() + 30
        while {tp.topic for tp in consumer.assignment()} != {topic, second} and time.monotonic() < deadline:
            ic.poll_once(0.2)
        topics = subscribed_topics(admin, group, 30)
        assert topics == {topic, second}
        assert dead_letter_topic(group) not in topics and EVENT_TYPE not in topics
    finally:
        consumer.close()
    with pytest.raises(TimeoutError):
        subscribed_topics(admin, group, 1)

# ---------------------------------------------------------------------- handler failures that name their outcome (task 6.12)
class FailingHandler(ProbeHandler):
    """Writes its probe state, then raises the given HandlerFailure on its first `times` calls."""
    def __init__(self, failure: HandlerFailure, times: int = 10**6):
        super().__init__()
        self.failure, self.times = failure, times
    def __call__(self, conn, e):
        super().__call__(conn, e)
        if self.calls <= self.times:
            raise self.failure
def test_a_handler_failure_that_will_not_retry_is_dead_lettered_at_once_with_its_kind_reason_and_audit(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e, TraceContext(TRACEPARENT))
    handler = FailingHandler(HandlerFailure("bucket-is-not-the-tenants", FailureKind.TENANT_MISMATCH, retry=False,
                                            audit_action="event.storage-boundary", details={"check": "bucket"}))
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert (o.kind, o.failure_kind, o.attempts) == (Kind.DEAD_LETTERED, FailureKind.TENANT_MISMATCH, 1)
    assert handler.calls == 1, "no retry"
    assert (probes(db, TENANT, e["eventId"]), inbox_rows(db, TENANT, e["eventId"])) == (0, 0), "the attempt rolled back and left no inbox row"
    assert committed(admin, kafka, topic, group) == 1
    dl = only_dead_letter(kafka, topic, group)
    assert (dl["failureKind"], dl["failureReason"], dl["attempts"]) == ("tenant-mismatch", "bucket-is-not-the-tenants", 1)
    [audit] = audit_payloads(db, TENANT, e["eventId"])
    assert audit["action"] == "event.storage-boundary" and audit["result"] == "denied" and audit["sourceContext"] == "data-readiness"
    assert audit["details"]["reason"] == "bucket-is-not-the-tenants" and audit["details"]["check"] == "bucket"
    assert audit["details"]["consumerGroup"] == group and audit["traceId"] == TRACEPARENT[3:35]
def test_a_retryable_handler_failure_is_retried_then_dead_lettered_with_its_reason_and_audit(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e, TraceContext(TRACEPARENT))
    handler = FailingHandler(HandlerFailure("storage-access-denied", audit_action="event.storage-access-denied"))
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert (o.kind, o.failure_kind, o.attempts, handler.calls) == (Kind.DEAD_LETTERED, FailureKind.PROCESSING_FAILED, 3, 3)
    dl = only_dead_letter(kafka, topic, group)
    assert (dl["failureKind"], dl["failureReason"], dl["attempts"]) == ("processing-failed", "storage-access-denied", 3)
    assert [a["action"] for a in audit_payloads(db, TENANT, e["eventId"])] == ["event.storage-access-denied"]
    assert probes(db, TENANT, e["eventId"]) == 0
def test_a_retryable_handler_failure_without_an_audit_action_writes_no_audit_event(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e)
    ic, consumer = inbox(db, kafka, producer, topic, group, FailingHandler(HandlerFailure("storage-unavailable")), {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.kind is Kind.DEAD_LETTERED
    assert only_dead_letter(kafka, topic, group)["failureReason"] == "storage-unavailable"
    assert audit_payloads(db, TENANT, e["eventId"]) == []
def test_a_retryable_handler_failure_that_clears_is_processed(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e)
    handler = FailingHandler(HandlerFailure("storage-unavailable"), times=2)
    ic, consumer = inbox(db, kafka, producer, topic, group, handler, {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert (o.kind, o.attempts, handler.calls) == (Kind.PROCESSED, 3, 3)
    assert (probes(db, TENANT, e["eventId"]), inbox_rows(db, TENANT, e["eventId"])) == (1, 1)
    assert audit_payloads(db, TENANT, e["eventId"]) == []
def test_another_exception_after_a_handler_failure_is_dead_lettered_as_before(db, kafka, admin, producer):
    topic, group = lane(admin)
    e = event()
    send_event(producer, topic, e)
    class Mixed(ProbeHandler):
        def __call__(self, conn, ev):
            super().__call__(conn, ev)
            raise HandlerFailure("storage-unavailable") if self.calls == 1 else RuntimeError("something else")
    ic, consumer = inbox(db, kafka, producer, topic, group, Mixed(), {TENANT})
    try:
        [o] = drain(ic, 1)
    finally:
        consumer.close()
    assert o.kind is Kind.DEAD_LETTERED
    assert "RuntimeError: something else" in only_dead_letter(kafka, topic, group)["failureReason"]