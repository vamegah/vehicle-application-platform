"""Task 6.4 property test (Hypothesis, 100 examples): serializing the identity event of any valid canonical entity to
the UTF-8 JSON bytes the outbox relay sends, then deserializing it, yields an equivalent entity. Pure Python; no
database or broker. All data is fictional."""
from __future__ import annotations
# Feature: autoreliance-phase1-foundation-release-wedge, Property 2: Identity event round-trip
import copy
import json
from datetime import date, datetime, timezone
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from autoreliance_events import EventValidationError, Status, partition_key_for, validate_inbound
from app.data_readiness.identity_events import (COMPONENT, SNAPSHOT, SOFTWARE, VEHICLE, CanonicalEntity,
                                                ComponentInstanceAttributes, ConfigurationSnapshotAttributes,
                                                SoftwareArtifactAttributes, VehicleAttributes, from_event, to_event)
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
uuids = st.uuids().map(str)
def text(max_size: int):
    return st.text(min_size=1, max_size=max_size).filter(str.isprintable)
attributes = {
    VEHICLE: st.builds(VehicleAttributes, st.integers(1990, 2100), text(64), text(64), st.dates(date(1990, 1, 1), date(2100, 12, 31))),
    COMPONENT: st.builds(ComponentInstanceAttributes, text(64), text(64)),
    SOFTWARE: st.builds(SoftwareArtifactAttributes, text(64), text(64), text(64)),
    SNAPSHOT: st.builds(ConfigurationSnapshotAttributes, uuids, st.lists(uuids, min_size=1, max_size=8, unique=True).map(tuple), text(32)),
}
entities = st.sampled_from(sorted(attributes)).flatmap(lambda kind: st.builds(
    CanonicalEntity, uuids, st.one_of(st.sampled_from([TENANT_A, TENANT_B]), uuids), st.just(kind),
    st.integers(1, 2 ** 31), attributes[kind]))
moments = st.datetimes(datetime(2020, 1, 1), datetime(2100, 1, 1), timezones=st.just(timezone.utc))
def serialize(event: dict) -> bytes:
    return json.dumps(event, ensure_ascii=False).encode("utf-8")  # the outbox payload the relay sends
@settings(max_examples=100, deadline=None)
@given(entity=entities, change=st.sampled_from(["created", "updated"]), moment=moments)
def test_serializing_then_deserializing_an_identity_event_yields_the_same_entity(entity, change, moment):
    event = to_event(entity, change, moment)
    raw = serialize(event)
    assert validate_inbound(raw).status is Status.VALID
    assert partition_key_for(event) == f"{entity.tenant_id}:{entity.canonical_id}"
    assert set(event) == {"eventId", "eventType", "version", "tenantId", "occurredAt", "payload"}
    assert set(event["payload"]) == {"canonicalId", "entityType", "entityVersion", "change", "resolvedAt", "attributes"}
    decoded = from_event(raw)
    assert decoded == entity
    again = to_event(decoded, change, datetime(2030, 1, 1, tzinfo=timezone.utc))
    assert {**again["payload"], "resolvedAt": None} == {**event["payload"], "resolvedAt": None}
    assert again["eventId"] == event["eventId"], "the eventId depends on tenant, entity, and version only"
VALID = CanonicalEntity("3f8a2c1e-5b4d-4e6f-8a7b-9c0d1e2f3a4b", TENANT_A, VEHICLE, 1,
                        VehicleAttributes(2027, "FICTIONAL-TRIM", "FICTIONAL-PLANT", date(2026, 11, 2)))
def tampered(change) -> dict:
    event = copy.deepcopy(to_event(VALID, "created", datetime(2026, 12, 3, tzinfo=timezone.utc)))
    change(event)
    return event
@pytest.mark.parametrize("name, change", [
    ("attributes of another entity type", lambda e: e["payload"].update(entityType=COMPONENT)),
    ("an extra payload field", lambda e: e["payload"].update(vin="1FTEST0000FX00001")),
    ("an extra envelope field", lambda e: e.update(traceparent="00-" + "1" * 32 + "-" + "2" * 16 + "-01")),
    ("entity version 0", lambda e: e["payload"].update(entityVersion=0)),
    ("an unknown change", lambda e: e["payload"].update(change="deleted")),
    ("an unsupported event version", lambda e: e.update(version=2)),
    ("another event type", lambda e: e.update(eventType="release.risk.scored")),
])
def test_an_invalid_identity_event_is_not_deserialized(name, change):
    with pytest.raises(EventValidationError):
        from_event(serialize(tampered(change)))
def test_to_event_refuses_attributes_of_another_entity_type():
    wrong = CanonicalEntity(VALID.canonical_id, TENANT_A, SOFTWARE, 1, VALID.attributes)
    with pytest.raises(ValueError):
        to_event(wrong, "created", datetime(2026, 12, 3, tzinfo=timezone.utc))
