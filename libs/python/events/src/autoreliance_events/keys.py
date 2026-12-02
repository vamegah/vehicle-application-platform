"""naturalKey and Kafka partition-key builders (api-standards.md, design "Source key strategy")."""
from __future__ import annotations

import uuid

from .catalog import find


def _encode(segment: str) -> str:
    return segment.replace("%", "%25").replace("|", "%7C")


def natural_key(*segments: str) -> str:
    """Join source-column segments: trimmed, case preserved, | and % percent-encoded; an empty segment is rejected."""
    if len(segments) < 2:
        raise ValueError("a naturalKey has the source system and at least one more segment")
    out = []
    for i, segment in enumerate(segments):
        if not isinstance(segment, str):
            raise TypeError(f"segment {i + 1} is not a string")
        trimmed = segment.strip()
        if not trimmed:
            raise ValueError(f"segment {i + 1} is empty")
        out.append(_encode(trimmed))
    return "|".join(out)


def decode_natural_key(key: str) -> list[str]:
    return [s.replace("%7C", "|").replace("%25", "%") for s in key.split("|")]


def partition_key(tenant_id: str, identifier: str) -> str:
    """`{tenantId}:{id}` with id the canonicalId, naturalKey, or canonicalDocumentId of the topic."""
    tenant = str(uuid.UUID(tenant_id))
    if tenant != tenant_id:
        raise ValueError("tenantId must be a lowercase canonical UUID")
    if not isinstance(identifier, str) or not identifier.strip():
        raise ValueError("the partition-key identifier is empty")
    return f"{tenant}:{identifier}"


def partition_key_for(event: dict) -> str:
    """The partition key of an envelope, from the key field the contract names for its event type."""
    definition = find(event.get("eventType"), event.get("version"))
    if definition is None:
        raise ValueError(f"unknown event {event.get('eventType')!r} version {event.get('version')!r}")
    source = event if definition.key_location == "ENVELOPE" else (event.get("payload") or {})
    for field in definition.key_fields:
        value = source.get(field)
        if value:
            return partition_key(event["tenantId"], value)
    raise ValueError(f"{definition.event_type}: none of {list(definition.key_fields)} is set")
