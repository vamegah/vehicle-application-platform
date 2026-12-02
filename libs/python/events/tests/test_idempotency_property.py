"""Task 4.6 property test (Hypothesis, 100 examples) over autoreliance_events.idempotency: the real Python inbox consumer
and the real `release` schema migrations (V1 to V3 of release-assurance) on the PostgreSQL image of
platform/docker-compose.yml. Each example is a fresh consumer group with generated events (two seed tenants, eventIds
sometimes shared across tenants, zero to three redeliveries each, shuffled). Records are handed to
InboxConsumer.process directly, so no broker is involved. All data is fictional. Needs Docker."""
from __future__ import annotations

# Feature: autoreliance-phase1-foundation-release-wedge, Property 24: Idempotent consumption produces no extra effect

import copy
import itertools
import json
import random
import uuid

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from autoreliance_events.idempotency import check, identity
from autoreliance_events.inbox import InboxConsumer, Kind, Settings
from autoreliance_events.outbox import write
from test_inbox import SEED_TENANTS, connect, db  # noqa: F401  (db fixture: release schema V1 to V3 plus inbox_probe)
from test_outbox import VECTORS

SCHEMA, TOPIC = "release", "release.risk.scored"
DERIVED_NS = uuid.UUID("4e1f0c7a-9b2d-4a6e-8c3f-5d7b1a2e9f60")
GROUPS = itertools.count(1)
VECTOR = next(v["event"] for v in VECTORS["validEvents"] if v["event"]["eventType"] == TOPIC)


class Message:
    """The confluent-kafka Message interface the consumer uses, built in memory."""

    def __init__(self, offset: int, key: str, value: bytes):
        self._offset, self._key, self._value = offset, key.encode(), value

    def topic(self):
        return TOPIC

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def key(self):
        return self._key

    def value(self):
        return self._value

    def headers(self):
        return None

    def error(self):
        return None


class NoProducer:
    """The dead-letter producer; a valid, authorized event is never dead-lettered, so any call is a failure."""

    def produce(self, *args, **kwargs):
        raise AssertionError("an event was dead-lettered")

    def flush(self, timeout=None):
        return 0


plans = st.lists(st.tuples(st.integers(0, 1), st.sampled_from([False, False, True]), st.integers(0, 3)), min_size=1, max_size=6)


def snapshot(db, group: str) -> list[str]:
    out = []
    for tenant in SEED_TENANTS:
        with connect(db, SCHEMA, autocommit=False) as conn:
            with conn.transaction():
                conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
                out += [f"probe {t} {e}" for t, e in conn.execute("SELECT tenant_id, event_id FROM release.inbox_probe")]
                out += [f"outbox {i} {h}" for i, h in conn.execute("SELECT id, md5(payload::text) FROM release.outbox")]
                out += [f"inbox {t} {e}" for t, e in conn.execute(
                    "SELECT tenant_id, event_id FROM release.inbox_event WHERE consumer_group = %s", (group,))]
    return sorted(out)


def build_deliveries(plan, shuffle_seed):
    firsts, again, identities, previous, offsets = [], [], set(), None, itertools.count()
    key_suffix = VECTOR["payload"]["softwareArtifactCanonicalId"]
    for tenant_index, reuse, redeliveries in plan:
        tenant = SEED_TENANTS[tenant_index]
        event_id = previous if reuse and previous else str(uuid.uuid4())
        if (tenant, event_id) in identities:
            event_id = str(uuid.uuid4())  # the same (tenant, eventId) twice is a redelivery, generated below
        identities.add((tenant, event_id))
        previous = event_id
        e = copy.deepcopy(VECTOR)
        e.update(tenantId=tenant, eventId=event_id)
        value = json.dumps(e).encode()
        firsts.append(Message(next(offsets), f"{tenant}:{key_suffix}", value))
        again += [Message(next(offsets), f"{tenant}:{key_suffix}", value) for _ in range(redeliveries)]
    rng = random.Random(shuffle_seed)
    deliveries = list(firsts)
    rng.shuffle(deliveries)
    for m in again:  # each redelivery after its first delivery, otherwise shuffled
        first = next(i for i, d in enumerate(deliveries) if identity(d) == identity(m))
        deliveries.insert(first + 1 + rng.randrange(len(deliveries) - first), m)
    return firsts, again, deliveries


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(plan=plans, shuffle_seed=st.integers(0, 2**32 - 1))
def test_redelivering_a_processed_event_produces_no_extra_effect(db, plan, shuffle_seed):
    group = f"release-assurance.property-py-{next(GROUPS)}-{uuid.uuid4().hex[:8]}"
    firsts, again, deliveries = build_deliveries(plan, shuffle_seed)
    handled = []

    def handler(conn, e):
        handled.append((e.tenant_id, e.event_id))
        conn.execute("INSERT INTO release.inbox_probe (id, tenant_id, event_id) VALUES (%s, %s, %s)",
                     (str(uuid.uuid4()), e.tenant_id, e.event_id))
        derived = copy.deepcopy(e.envelope)
        derived["eventId"] = str(uuid.uuid5(DERIVED_NS, f"{group}|{e.tenant_id}|{e.event_id}"))
        write(conn, SCHEMA, derived, e.trace)

    consumer = InboxConsumer(lambda: connect(db, SCHEMA, autocommit=False),
                             Settings(SCHEMA, group, "release-assurance", frozenset({TOPIC}), 3, 0.001, 5.0),
                             lambda: set(SEED_TENANTS), None, NoProducer(), handler)
    report = check(consumer, deliveries, lambda: snapshot(db, group))
    assert (report.first_deliveries, report.redeliveries) == (len(firsts), len(again))
    assert len(handled) == len(set(handled)) == len(firsts), "the handler ran exactly once per (eventId, tenantId)"
    assert sum(o.kind is Kind.PROCESSED for o in report.outcomes) == len(firsts)
    assert sum(s.startswith("inbox ") for s in snapshot(db, group)) == len(firsts)


def test_the_harness_fails_when_a_redelivery_changes_the_state(db):
    tenant = SEED_TENANTS[0]
    e = copy.deepcopy(VECTOR)
    e.update(tenantId=tenant, eventId=str(uuid.uuid4()))
    key = f"{tenant}:{VECTOR['payload']['softwareArtifactCanonicalId']}"
    deliveries = [Message(0, key, json.dumps(e).encode()), Message(1, key, json.dumps(e).encode())]
    consumer = InboxConsumer(lambda: connect(db, SCHEMA, autocommit=False),
                             Settings(SCHEMA, f"release-assurance.property-py-{uuid.uuid4().hex[:8]}", "release-assurance",
                                      frozenset({TOPIC}), 3, 0.001, 5.0),
                             lambda: {tenant}, None, NoProducer(), lambda conn, ev: None)
    reads = itertools.count()
    with pytest.raises(AssertionError, match="changed the state"):
        check(consumer, deliveries, lambda: next(reads))
