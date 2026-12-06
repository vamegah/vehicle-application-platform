"""Task 6.14 property test (Hypothesis, 100 examples): Property 32, source record ordering converges. The real consumers of task 6.13
(InboxConsumer, SourceHandler, source_state.decide, EntityResolver) on PostgreSQL and Kafka Testcontainers, the fixtures of
test_source_consumers. Each example picks one of the four topics and builds two to six versions of one record: distinct contents (so
distinct contentHash values), each with an extractedAt from a pool of three (collisions are common, which exercises the contentHash
tie-break) and, uniformly for the whole stream, either no sourceRecordVersion or one from 1 to 3 (ties exercise source_version_conflict).
Some versions are sent more than once. The multiset is delivered in a shuffled order to one record and in another shuffled order to a
second record of the same shape. Whatever the order and the repeats:
  - the final source_record_state is the maximum of the delivered versions under the documented order, computed here by an independent
    reference (the version if the stream has them, then extractedAt, then the larger contentHash), not by calling compare;
  - both orders end in the same state, and the canonical rows and identity events are those of one application of the record;
  - replaying every delivered event through the handler again, in any order, changes nothing (an equal contentHash is a no-op).
A stream has no mixed presence, so source_version_mixed is never reported. A version is one content with one (version, extractedAt): the same
content with a different extractedAt is the one case where order matters, pinned by the last test. All data is fictional. Needs Docker."""
from __future__ import annotations
# Feature: autoreliance-phase1-foundation-release-wedge, Property 32: Source record ordering converges
import pytest
from autoreliance_events import TraceContext, content_hash
from autoreliance_events.inbox import InboundEvent
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_source_consumers import (NOTHING, SPECS, TENANT_A, TOPICS, State, connect, consumers, counts, delta, event,  # noqa: F401 (fixtures)
                                   fresh_state, one, producer, record, run, state, stored, winner)
from test_ingest_to_kafka import kafka  # noqa: F401 (the kafka fixture)
from test_migrations import database, migrated  # noqa: F401 (fixtures)
TRACE = TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
@st.composite
def streams(draw):
    topic = draw(st.sampled_from(TOPICS))
    with_versions = draw(st.booleans())
    n = draw(st.integers(2, 6))
    versions = [(variant, draw(st.integers(1, 3)), draw(st.integers(1, 3)) if with_versions else None) for variant in range(n)]
    base = list(range(n)) + draw(st.lists(st.integers(0, n - 1), max_size=4))  # every version once, some again
    return {"topic": topic, "versions": versions, "first": draw(st.permutations(base)), "second": draw(st.permutations(base)),
            "replay": draw(st.randoms(use_true_random=False))}
def expected(rec, versions: list[tuple], delivered: list[int]) -> tuple:
    """The maximum of the delivered versions under the documented order: version (when present), extractedAt, then contentHash."""
    def key(index: int) -> tuple:
        variant, at, version = versions[index]
        return (version if version is not None else 0, at, content_hash(rec.payload(variant)))
    best = max(set(delivered), key=key)
    variant, at, version = versions[best]
    return winner(rec, variant, at, version)
def inbound(e: dict) -> InboundEvent:
    return InboundEvent(e, e["eventId"], e["tenantId"], e["eventType"], 1, e["eventType"], 0, 0, None, TRACE)
@settings(max_examples=100, deadline=None, suppress_health_check=list(HealthCheck))
@given(streams())
def test_the_final_state_is_the_maximum_under_the_documented_order_whatever_the_delivery(migrated, consumers, producer, state, plan):
    state.reset()
    topic, versions = plan["topic"], plan["versions"]
    first, second = record(topic), record(topic)
    delivered = {}
    for rec, order in ((first, plan["first"]), (second, plan["second"])):
        before = counts(migrated, TENANT_A)
        events = [event(rec, TENANT_A, *versions[i][:2], version=versions[i][2]) for i in order]
        run(consumers, producer, events)
        want = expected(rec, versions, order)
        assert stored(migrated, TENANT_A, rec) == want, (order, versions)
        change = delta(before, counts(migrated, TENANT_A))
        issues = change.pop("issues")  # an unknown VIN is a resolution issue each time a version is applied (at least once, at most once per event)
        assert rec.effects["issues"] <= issues <= len(set(order))
        assert change == {**{k: v for k, v in rec.effects.items() if k != "issues"}, "states": 1, "inbox": len(set(order))}, "one application of the record, one inbox row per event"
        delivered[rec.nk] = (rec, events, want)
    (rec1, _, want1), (rec2, _, want2) = delivered.values()
    assert want1[0] == want2[0] and want1[1] == want2[1], "both orders end at the same version and extraction time"
    assert [name for name, _ in state.metrics if name == "source_version_mixed"] == [], "a stream is uniform"
    handler = state.handler(topic)
    for rec, events, want in delivered.values():  # replaying any delivered event, in any order, changes nothing
        before = counts(migrated, TENANT_A)
        replay = list(events)
        plan["replay"].shuffle(replay)
        with connect(migrated) as conn:
            for e in replay:
                with conn.transaction():
                    conn.execute("SELECT set_config('app.tenant_id', %s, true)", (TENANT_A,))
                    handler(conn, inbound(e))
        assert stored(migrated, TENANT_A, rec) == want
        assert delta(before, counts(migrated, TENANT_A)) == NOTHING
@pytest.mark.parametrize("topic", TOPICS)
def test_the_same_content_extracted_again_is_a_no_op_so_order_matters_for_it(migrated, consumers, producer, topic):
    """The one case outside the property, pinned: ordering rule 1 (an equal contentHash is a no-op) means that the same content seen
    again with a later extractedAt does not move the state. In time order A@1, B@2, A@3 ends at A@3 (the revert is applied); delivered
    as A@1, A@3, B@2 it ends at B@2, because A@3 was a no-op against A@1."""
    in_time, shuffled = record(topic), record(topic)
    run(consumers, producer, [event(in_time, TENANT_A, 0, 1), event(in_time, TENANT_A, 1, 2), event(in_time, TENANT_A, 0, 3)])
    assert stored(migrated, TENANT_A, in_time) == winner(in_time, 0, 3)
    run(consumers, producer, [event(shuffled, TENANT_A, 0, 1), event(shuffled, TENANT_A, 0, 3), event(shuffled, TENANT_A, 1, 2)])
    assert stored(migrated, TENANT_A, shuffled) == winner(shuffled, 1, 2)
