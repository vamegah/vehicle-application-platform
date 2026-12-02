"""Outbound and inbound validation of event envelopes against the bundled contract schemas (task 4.1).

validate_outbound(event) raises EventValidationError unless the event is valid: producers cannot emit an event that
fails its schema. validate_inbound(raw) classifies a received record as VALID, INVALID (with reasons), or
UNSUPPORTED_VERSION (a known event type with a version this library does not have).

Beyond the JSON Schema (Draft 7, the AsyncAPI 3.0 schema dialect), a valid event also has: no trace-context field in
the body (trace context travels in record headers); an eventId equal to the UUIDv5 of the contract's x-event-id rule
where the contract defines one; for the ERP and MES topics, a contentHash equal to the RFC 8785 hash of the payload;
for document.text.extracted, a contentHash equal to payload.contentSha256.
"""
from __future__ import annotations

import enum
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from importlib import resources

from jsonschema import Draft7Validator, FormatChecker

from .canonical import content_hash
from .catalog import EventDefinition, find, is_known_type

TRACE_FIELDS = ("traceparent", "tracestate", "traceId", "spanId")
FORMAT_CHECKER = FormatChecker()


@FORMAT_CHECKER.checks("date-time", raises=ValueError)
def _date_time(value) -> bool:
    if not isinstance(value, str):
        return True
    if "T" not in value.upper() or not (value.endswith(("Z", "z")) or value[-6] in "+-"):
        raise ValueError("not an RFC 3339 date-time")
    datetime.fromisoformat(value.replace("Z", "+00:00").replace("z", "+00:00"))
    return True


class Status(enum.Enum):
    VALID = "VALID"
    INVALID = "INVALID"
    UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"


@dataclass(frozen=True)
class InboundResult:
    status: Status
    event: dict | None = None
    errors: tuple[str, ...] = field(default=())


class EventValidationError(ValueError):
    def __init__(self, result: InboundResult):
        self.result = result
        super().__init__(f"{result.status.value}: " + "; ".join(result.errors))


@lru_cache(maxsize=None)
def _validator(schema_resource: str) -> Draft7Validator:
    schema = json.loads(resources.files(__package__).joinpath("schemas", schema_resource).read_text(encoding="utf-8"))
    return Draft7Validator(schema, format_checker=FORMAT_CHECKER)


def _semantic_errors(event: dict, definition: EventDefinition) -> list[str]:
    errors = [f"$.{f}: trace context belongs in record headers, not in the body" for f in TRACE_FIELDS if f in event]
    rule = definition.event_id_rule
    if rule is not None:
        payload = event.get("payload") or {}
        try:
            name = rule.name_template.format_map(_Fields(event, payload))
            expected = str(uuid.uuid5(uuid.UUID(rule.namespace), name))
            if event.get("eventId") != expected:
                errors.append(f"$.eventId: not the UUIDv5 of {rule.name_template} ({expected})")
        except KeyError as missing:
            errors.append(f"$.eventId: cannot derive it, {missing} is missing")
    if definition.envelope == "SOURCE_INGESTION":
        payload = event.get("payload") or {}
        if "contentSha256" in payload:
            if event.get("contentHash") != payload.get("contentSha256"):
                errors.append("$.contentHash: must equal payload.contentSha256 (SHA-256 of the PDF bytes)")
        else:
            try:
                if event.get("contentHash") != content_hash(payload):
                    errors.append("$.contentHash: not the SHA-256 of the RFC 8785 canonical payload")
            except (TypeError, ValueError) as e:
                errors.append(f"$.payload: {e}")
    return errors


class _Fields(dict):
    def __init__(self, event: dict, payload: dict):
        super().__init__()
        self.event, self.payload = event, payload

    def __missing__(self, key):
        if key in self.event and not isinstance(self.event[key], (dict, list)):
            return self.event[key]
        if key in self.payload and not isinstance(self.payload[key], (dict, list)):
            return self.payload[key]
        raise KeyError(key)


def _path(error) -> str:
    return "$" + "".join(f"[{p}]" if isinstance(p, int) else f".{p}" for p in error.absolute_path)


def validate_inbound(raw) -> InboundResult:
    """Classify a received record value (bytes, str, or an already decoded dict)."""
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return InboundResult(Status.INVALID, errors=("record value is not UTF-8",))
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError as e:
            return InboundResult(Status.INVALID, errors=(f"record value is not JSON: {e.msg}",))
    if not isinstance(raw, dict):
        return InboundResult(Status.INVALID, errors=("the envelope is not a JSON object",))
    event_type, version = raw.get("eventType"), raw.get("version")
    if not isinstance(event_type, str) or not is_known_type(event_type):
        return InboundResult(Status.INVALID, raw, (f"$.eventType: unknown event type {event_type!r}",))
    if not isinstance(version, int) or isinstance(version, bool):
        return InboundResult(Status.INVALID, raw, (f"$.version: not an integer: {version!r}",))
    definition = find(event_type, version)
    if definition is None:
        return InboundResult(Status.UNSUPPORTED_VERSION, raw, (f"$.version: {event_type} version {version} is not supported",))
    errors = sorted(f"{_path(e)}: {e.message}" for e in _validator(definition.schema_resource).iter_errors(raw))
    if not errors:
        errors = _semantic_errors(raw, definition)
    return InboundResult(Status.INVALID if errors else Status.VALID, raw, tuple(errors))


def validate_outbound(event: dict) -> dict:
    """Return the event if it is valid; otherwise raise EventValidationError (never emit an invalid event)."""
    result = validate_inbound(event)
    if result.status is not Status.VALID:
        raise EventValidationError(result)
    return event
