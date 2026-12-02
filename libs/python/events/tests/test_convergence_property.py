"""Task 4.7 property test (Hypothesis, 100 examples) over autoreliance_events.convergence: the real Python inbox consumer
and the real `release` schema migrations (V1 to V3 of release-assurance) on the PostgreSQL image of
platform/docker-compose.yml. Events are vehicle.identity.resolved versions of one or two entities; the reference handler
applies the contract rule (ignore an event whose entityVersion is not greater than the stored one). Records are handed
to InboxConsumer.process directly, so no broker is involved. All data is fictional. Needs Docker."""
from __future__ import annotations

# Feature: autoreliance-phase1-foundation-release-wedge, Property 25: Reordered delivery converges to the same state

import copy
import itertools
import json
import random
import uuid

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from autoreliance_events.convergence import check
from autoreliance_events.inbox import InboxConsumer, Settings
from test_idempotency_property import NoProducer
from test_inbox import SEED_TENANTS, connect, db  # noqa: F401  (db fixture: release schema V1 to V3)
from test_outbox import VECTORS

SCHEMA, TOPIC = "release", "vehicle.identity.resolved"
RUNS = itertools.count(1)
VECTOR = next(v["event"] for v in VECTORS["validEvents"]
              if v["event"]["eventType"] == TOPIC and v["event"]["payload"]["entityType"] == "vehicle")


class Message:
    def __init__(self, offset: int, key: str, value: bytes):
        self._offset, self._key, self._value = offset, key, value

    def topic(self):
        return TOPIC

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def key(self):
        return self._key.encode()

    def value(self):
        return self._value

    def headers(self):
        return None

    def error(self):
        return None


@pytest.fixture(scope="module")
def probe(db):
    with connect(db, SCHEMA) as conn:
        conn.execute("CREATE TABLE release.convergence_probe (consumer_group text NOT NULL, tenant_id uuid NOT NULL, "
                     "canonical_id uuid NOT NULL, entity_version integer NOT NULL, attributes jsonb NOT NULL, "
                     "PRIMARY KEY (consumer_group, tenant_id, canonical_id))")
        conn.execute("SELECT platform.enable_tenant_rls('release.convergence_probe')")
    return db


def upsert(conn, group, e, version_guard=True):
    p = e.envelope["payload"]
    conn.execute(
        "INSERT INTO release.convergence_probe (consumer_group, tenant_id, canonical_id, entity_version, attributes) "
        "VALUES (%s, %s, %s, %s, %s::jsonb) ON CONFLICT (consumer_group, tenant_id, canonical_id) DO UPDATE "
        "SET entity_version = EXCLUDED.entity_version, attributes = EXCLUDED.attributes"
        + (" WHERE release.convergence_probe.entity_version < EXCLUDED.entity_version" if version_guard else ""),
        (group, e.tenant_id, p["canonicalId"], p["entityVersion"], json.dumps(p["attributes"], sort_keys=True)))


def consumer_factory(db, version_guard=True):
    def make(group):
        return InboxConsumer(lambda: connect(db, SCHEMA, autocommit=False),
                             Settings(SCHEMA, group, "release-assurance", frozenset({TOPIC}), 3, 0.001, 5.0),
                             lambda: set(SEED_TENANTS), None, NoProducer(),
                             lambda conn, e: upsert(conn, group, e, version_guard))
    return make


def snapshot(db, group) -> list[str]:
    out = []
    for tenant in SEED_TENANTS:
        with connect(db, SCHEMA, autocommit=False) as conn:
            with conn.transaction():
                conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
                out += [f"entity {t} {c} v{v} {h}" for t, c, v, h in conn.execute(
                    "SELECT tenant_id, canonical_id, entity_version, md5(attributes::text) FROM release.convergence_probe "
                    "WHERE consumer_group = %s", (group,))]
                out += [f"inbox {t} {e}" for t, e in conn.execute(
                    "SELECT tenant_id, event_id FROM release.inbox_event WHERE consumer_group = %s", (group,))]
    return sorted(out)


def occurrence_order(entities) -> list[Message]:
    """Versions 1..n of each entity, entities interleaved round-robin (any interleaving is an occurrence order)."""
    ids = [str(uuid.uuid4()) for _ in entities]
    out, offsets = [], itertools.count()
    for v in range(1, max(n for _, n in entities) + 1):
        for (tenant_index, versions), canonical_id in zip(entities, ids):
            if v > versions:
                continue
            tenant = SEED_TENANTS[tenant_index]
            e = copy.deepcopy(VECTOR)
            e.update(eventId=str(uuid.uuid4()), tenantId=tenant)
            e["payload"].update(canonicalId=canonical_id, entityVersion=v, change="created" if v == 1 else "updated")
            e["payload"]["attributes"]["trim"] = f"FICTIONAL-TRIM-V{v}"
            out.append(Message(next(offsets), f"{tenant}:{canonical_id}", json.dumps(e).encode()))
    return out


def permuted_with_duplicates(events, rng: random.Random) -> list[Message]:
    out = list(events)
    for i in range(rng.randrange(4)):
        m = rng.choice(events)
        out.append(Message(m.offset() + 1000 + i, m._key, m.value()))
    rng.shuffle(out)
    return out


entity_sets = st.lists(st.tuples(st.integers(0, 1), st.integers(1, 6)), min_size=1, max_size=2)


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(entities=entity_sets, seeds=st.lists(st.integers(0, 2**32 - 1), min_size=3, max_size=3))
def test_any_permutation_with_duplicates_converges_to_the_in_order_state(probe, entities, seeds):
    in_order = occurrence_order(entities)
    streams = [permuted_with_duplicates(in_order, random.Random(s)) for s in seeds]
    report = check(f"release-assurance.convergence-py-{next(RUNS)}-{uuid.uuid4().hex[:8]}", consumer_factory(probe), in_order, streams,
                   lambda group: snapshot(probe, group))
    assert report.streams == 3
    for _, versions in entities:
        assert any(s.startswith("entity ") and f" v{versions} " in s for s in report.in_order_state)
    assert sum(s.startswith("inbox ") for s in report.in_order_state) == len(in_order)


def test_the_harness_fails_when_a_handler_does_not_converge(probe):
    in_order = occurrence_order([(0, 2)])
    with pytest.raises(AssertionError, match="did not converge"):
        check(f"release-assurance.unguarded-py-{uuid.uuid4().hex[:8]}", consumer_factory(probe, version_guard=False), in_order,
              [list(reversed(in_order))], lambda group: snapshot(probe, group))
