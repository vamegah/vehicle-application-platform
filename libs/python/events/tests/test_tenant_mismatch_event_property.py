"""Task 4.10 property test (Hypothesis, 100 examples) of Property 31 for events: for any event whose envelope tenant is
not one of the consumer's authorized tenants, or whose Kafka key prefix differs from the envelope tenant, the Python
inbox consumer dead-letters it as tenant-mismatch, the handler never runs, and no handler or inbox row is written. Real
`release` schema migrations on the PostgreSQL image of platform/docker-compose.yml. All data is fictional. Needs Docker."""
from __future__ import annotations

# Feature: autoreliance-phase1-foundation-release-wedge, Property 31: Tenant mismatch is rejected

import copy
import itertools
import json
import uuid

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from autoreliance_events.inbox import FailureKind, InboxConsumer, Kind, Settings
from test_idempotency_property import Message
from test_inbox import connect, db  # noqa: F401  (db fixture: release schema V1 to V3 plus inbox_probe)
from test_outbox import VECTORS

SCHEMA, TOPIC = "release", "release.risk.scored"
VECTOR = next(v["event"] for v in VECTORS["validEvents"] if v["event"]["eventType"] == TOPIC)
GROUPS = itertools.count(1)
tenants = st.uuids(version=4).map(str)


class RecordingProducer:
    def __init__(self):
        self.records = []

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        self.records.append((topic, json.loads(value)))
        if on_delivery:
            on_delivery(None, None)

    def flush(self, timeout=None):
        return 0


@st.composite
def mismatches(draw):
    tenant = draw(tenants)
    others = draw(st.sets(tenants.filter(lambda t: t != tenant), max_size=3))
    variant = draw(st.sampled_from(["unauthorized", "other-key", "upper-key"]))
    if variant == "unauthorized":
        return tenant, others, tenant
    return tenant, others | {tenant}, draw(tenants.filter(lambda t: t != tenant)) if variant == "other-key" else tenant.upper()


def count(db, tenant, sql, event_id) -> int:
    with connect(db, SCHEMA, autocommit=False) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
            return conn.execute(sql, (event_id,)).fetchone()[0]


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(case=mismatches())
def test_an_event_for_another_tenant_is_dead_lettered_with_no_state_change(db, case):
    tenant, authorized, key_tenant = case
    group = f"release-assurance.mismatch-py-{next(GROUPS)}-{uuid.uuid4().hex[:8]}"
    e = copy.deepcopy(VECTOR)
    e.update(eventId=str(uuid.uuid4()), tenantId=tenant)
    handled, producer = [], RecordingProducer()
    consumer = InboxConsumer(lambda: connect(db, SCHEMA, autocommit=False),
                             Settings(SCHEMA, group, "release-assurance", frozenset({TOPIC}), 3, 0.001, 5.0),
                             lambda: set(authorized), None, producer,
                             lambda conn, ev: handled.append(ev.event_id))
    message = Message(0, f"{key_tenant}:{VECTOR['payload']['softwareArtifactCanonicalId']}", json.dumps(e).encode())
    outcome = consumer.process(message)
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.TENANT_MISMATCH)
    assert handled == [], "the handler never ran"
    assert count(db, tenant, "SELECT count(*) FROM release.inbox_probe WHERE event_id = %s", e["eventId"]) == 0
    assert count(db, tenant, "SELECT count(*) FROM release.inbox_event WHERE event_id = %s", e["eventId"]) == 0
    [(topic, record)] = producer.records
    assert topic == f"dlt.{group}" and record["failureKind"] == "tenant-mismatch" and record["originalEventId"] == e["eventId"]
