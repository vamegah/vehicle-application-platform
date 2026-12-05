"""Idempotent inbox consumer base, Python (task 4.3, Req 17.1, 17.2, 17.4, 17.5). Install with the `inbox` extra.

A plain confluent-kafka loop with manual offset commits; each component supplies the handler and calls poll_once() on
its own loop. Per record, in this order (the same rules as the Java library com.autoreliance.inbox.InboxConsumer):

1. A reserved Phase 2 to 4 event type (catalog.RESERVED) is acknowledged and skipped.
2. An invalid record (schema-invalid) or a known type with an unsupported version (unsupported-version) goes to
   dlt.<consumer-group-id> at once, with the reason.
3. A record whose envelope tenant is not authorized for this consumer, or differs from the "{tenantId}:" prefix of its
   Kafka key, goes to the dead-letter topic (tenant-mismatch), and an audit.event.recorded event (action
   event.tenant-mismatch, result denied, envelope tenant = the claimed tenant) is written through the outbox. No inbox
   row is written for it, so a forged record cannot pre-empt the real event's eventId.
4. Otherwise one transaction per attempt sets app.tenant_id, inserts the inbox row keyed by
   (consumer_group, tenant_id, event_id) and runs the handler. An existing row means the event was processed: nothing
   else happens. A failed attempt rolls everything back; after max_attempts the record goes to the dead-letter topic
   (processing-failed).

A handler may raise HandlerFailure to choose how a failure ends (task 6.12): its reason and failure kind go into the
dead-letter record; with retry=False the record is dead-lettered at once (one attempt, no inbox row), with retry=True after
the last attempt; and an audit action makes the consumer write an audit.event.recorded event through the outbox, as it
does for a tenant mismatch. Any other exception is retried and dead-lettered as processing-failed, as before.
The offset is committed only after the database commit or the dead-letter acknowledgement. If neither can happen,
poll_once() seeks back to the record and raises DeliveryError, so it is redelivered. A record whose tenant cannot be
determined is logged and counted (undeliverable_count), not dead-lettered (dead-letter.yaml). A record without a
valid traceparent gets a new trace context, flagged in InboundEvent.trace_attributes.
"""
from __future__ import annotations

import base64
import enum
import json
import logging
import re
import secrets
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from functools import lru_cache
from importlib import resources
from typing import Callable

import psycopg
from confluent_kafka import KafkaException, TopicPartition
from jsonschema import Draft7Validator

from . import outbox
from .catalog import RESERVED
from .trace import TraceContext, extract_trace, inject_trace
from .validation import FORMAT_CHECKER, Status, validate_inbound

LOG = logging.getLogger(__name__)
DEAD_LETTER_NAMESPACE = uuid.UUID("3c1d6a52-8f0e-4b7a-9e2d-5a4f6c7b8d90")
AUDIT_NAMESPACE = uuid.UUID("b6e2f0a4-1c7d-4e95-8a3b-2d9f6e1c4a70")
TRACE_ORIGIN, TRACE_ORIGIN_MISSING, TRACE_EVENT_ID = "autoreliance.trace.origin", "missing-context", "autoreliance.event.id"
_SCHEMA = re.compile(r"^[a-z][a-z_]*$")
_GROUP = re.compile(r"^[a-z0-9][a-z0-9.-]*$")


class FailureKind(enum.Enum):
    SCHEMA_INVALID = "schema-invalid"
    UNSUPPORTED_VERSION = "unsupported-version"
    TENANT_MISMATCH = "tenant-mismatch"
    UNKNOWN_REFERENCE = "unknown-reference"
    PROCESSING_FAILED = "processing-failed"


class Kind(enum.Enum):
    PROCESSED = "PROCESSED"
    DUPLICATE = "DUPLICATE"
    RESERVED_IGNORED = "RESERVED_IGNORED"
    DEAD_LETTERED = "DEAD_LETTERED"
    UNDELIVERABLE = "UNDELIVERABLE"


@dataclass(frozen=True)
class Outcome:
    kind: Kind
    event_id: str | None
    failure_kind: FailureKind | None = None
    attempts: int = 0


@dataclass(frozen=True)
class InboundEvent:
    """A validated, tenant-checked event handed to the handler. trace_attributes is empty when the trace context came
    from the record; otherwise it holds autoreliance.trace.origin=missing-context and autoreliance.event.id."""
    envelope: dict
    event_id: str
    tenant_id: str
    event_type: str
    version: int
    topic: str
    partition: int
    offset: int
    key: str | None
    trace: TraceContext
    trace_attributes: dict = field(default_factory=dict)

    @property
    def trace_generated(self) -> bool:
        return bool(self.trace_attributes)


@dataclass(frozen=True)
class Settings:
    schema: str
    consumer_group: str
    source_context: str
    topics: frozenset
    max_attempts: int = 3
    backoff: float = 0.2
    dead_letter_timeout: float = 30.0

    def __post_init__(self):
        if not _SCHEMA.match(self.schema):
            raise ValueError(f"not a context schema name: {self.schema!r}")
        if not _GROUP.match(self.consumer_group or ""):
            raise ValueError(f"not a consumer group id: {self.consumer_group!r}")
        if not self.topics:
            raise ValueError("a consumer subscribes to at least one topic")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        object.__setattr__(self, "topics", frozenset(self.topics))


class HandlerFailure(Exception):
    """A handler failure that names its outcome. reason is a stable, value-free code (it becomes failureReason of the
    dead-letter record); kind is the failureKind; retry=False dead-letters the record at once; audit_action (a dotted action
    name) writes an audit event with result `denied` and the given string details (never a credential or a value)."""
    def __init__(self, reason: str, kind: "FailureKind" = FailureKind.PROCESSING_FAILED, retry: bool = True,
                 audit_action: str | None = None, details: dict | None = None):
        super().__init__(reason)
        self.reason, self.kind, self.retry = reason, kind, retry
        self.audit_action, self.details = audit_action, dict(details or {})
class DeliveryError(RuntimeError):
    """A record could neither be committed nor dead-lettered; it is redelivered."""


Handler = Callable[[psycopg.Connection, InboundEvent], None]


class InboxObserver:
    """Optional hook for tracing and metrics (task 4.5; the Java InboxObserver). start() is a context manager around
    the processing of every valid record; the object it yields has `trace` (the trace context the handler and its
    outbox writes use) and `outcome(outcome)`. dead_lettered() is called for every dead-lettered record. This base
    class does nothing."""

    @contextmanager
    def start(self, event: InboundEvent, consumer_group: str):
        yield _NullProcessing(event.trace)

    def dead_lettered(self, consumer_group: str, topic: str, kind: FailureKind) -> None:
        pass


class _NullProcessing:
    def __init__(self, trace):
        self.trace = trace

    def outcome(self, outcome) -> None:
        pass


def dead_letter_topic(consumer_group: str) -> str:
    return f"dlt.{consumer_group}"


@lru_cache(maxsize=1)
def _dead_letter_validator() -> Draft7Validator:
    text = resources.files(__package__).joinpath("schemas", "dead-letter-record.json").read_text(encoding="utf-8")
    return Draft7Validator(json.loads(text), format_checker=FORMAT_CHECKER)


def dead_letter_errors(record: dict) -> list[str]:
    """Errors of a record against the DeadLetterRecord of contracts/asyncapi/common/dead-letter.yaml."""
    return sorted(f"$" + "".join(f"[{p}]" if isinstance(p, int) else f".{p}" for p in e.absolute_path) + f": {e.message}"
                  for e in _dead_letter_validator().iter_errors(record))


def consumer_config(bootstrap_servers: str, consumer_group: str, client_id: str) -> dict:
    """confluent-kafka consumer settings: manual commits, read committed, earliest offset for a new group."""
    return {"bootstrap.servers": bootstrap_servers, "group.id": consumer_group, "client.id": client_id,
            "enable.auto.commit": False, "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
            "isolation.level": "read_committed"}


def resolve_trace(headers, event_id: str) -> tuple[TraceContext, dict]:
    """The record's trace context, or a new W3C context with the missing-context attributes."""
    existing = extract_trace(headers)
    if existing is not None:
        return existing, {}
    trace_id, span_id = "0" * 32, "0" * 16
    while trace_id == "0" * 32 or span_id == "0" * 16:
        trace_id, span_id = secrets.token_hex(16), secrets.token_hex(8)
    return TraceContext(f"00-{trace_id}-{span_id}-01"), {TRACE_ORIGIN: TRACE_ORIGIN_MISSING, TRACE_EVENT_ID: event_id}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _uuid(value) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        return value if str(uuid.UUID(value)) == value else None
    except ValueError:
        return None


def _key_tenant(key: str | None) -> str | None:
    return key.split(":", 1)[0] if key and ":" in key else None


class InboxConsumer:
    def __init__(self, connect: Callable[[], psycopg.Connection], settings: Settings,
                 authorized_tenants: Callable[[], set], consumer, dead_letter_producer, handler: Handler,
                 observer: InboxObserver | None = None):
        """connect opens a connection as the context role; authorized_tenants is read on every record (from
        configuration); consumer is built from consumer_config(); dead_letter_producer from outbox.producer_config().
        Neither client is closed here."""
        self._connect, self.settings, self._authorized = connect, settings, authorized_tenants
        self._consumer, self._producer, self._handler = consumer, dead_letter_producer, handler
        self.undeliverable_count = 0
        self._observer: InboxObserver = observer or InboxObserver()

    def subscribe(self) -> None:
        self._consumer.subscribe(sorted(self.settings.topics))

    def poll_once(self, timeout: float = 1.0, max_records: int = 100) -> list[Outcome]:
        """Consume once and handle every record, committing each offset after its outcome is durable."""
        messages = [m for m in self._consumer.consume(num_messages=max_records, timeout=timeout) if not self._skip_error(m)]
        out: list[Outcome] = []
        for i, m in enumerate(messages):
            try:
                outcome = self.process(m)
            except Exception as e:
                firsts: dict[tuple[str, int], int] = {}
                for later in messages[i:]:
                    firsts.setdefault((later.topic(), later.partition()), later.offset())
                for (topic, partition), offset in firsts.items():
                    self._consumer.seek(TopicPartition(topic, partition, offset))
                if isinstance(e, DeliveryError):
                    raise
                raise DeliveryError(f"record {m.topic()}[{m.partition()}]@{m.offset()} not handled: {e}") from e
            self._consumer.commit(offsets=[TopicPartition(m.topic(), m.partition(), m.offset() + 1)], asynchronous=False)
            out.append(outcome)
        return out

    @staticmethod
    def _skip_error(m) -> bool:
        if m.error() is None:
            return False
        LOG.warning("consumer error: %s", m.error())
        return True

    def process(self, m) -> Outcome:
        """Handle one record; does not commit its offset."""
        value, key = m.value(), (m.key().decode("utf-8", errors="replace") if m.key() is not None else None)
        parsed = None
        if value is not None:
            try:
                parsed = json.loads(value.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                parsed = None
        parsed = parsed if isinstance(parsed, dict) else None
        event_type = parsed.get("eventType") if parsed else None
        if isinstance(event_type, str) and event_type in RESERVED:
            LOG.info("reserved event type %s at %s[%s]@%s acknowledged without a consumer", event_type, m.topic(),
                     m.partition(), m.offset())
            return Outcome(Kind.RESERVED_IGNORED, _uuid(parsed.get("eventId")))
        result = validate_inbound(value) if value is not None else None
        now = _now()
        if result is None or result.status is Status.INVALID:
            errors = list(result.errors) if result else ["record value is empty"]
            return self._dead_letter(m, key, parsed, FailureKind.SCHEMA_INVALID, "the record failed envelope validation",
                                     errors, 1, now, now)
        if result.status is Status.UNSUPPORTED_VERSION:
            return self._dead_letter(m, key, parsed, FailureKind.UNSUPPORTED_VERSION, "; ".join(result.errors),
                                     list(result.errors), 1, now, now)
        e = result.event
        trace, attributes = resolve_trace(m.headers(), e["eventId"])
        inbound = InboundEvent(e, e["eventId"], e["tenantId"], e["eventType"], e["version"], m.topic(), m.partition(),
                               m.offset(), key, trace, attributes)
        with self._observer.start(inbound, self.settings.consumer_group) as processing:
            if processing.trace is not None and processing.trace != inbound.trace:
                inbound = replace(inbound, trace=processing.trace)
            mismatch = self._tenant_mismatch(inbound.tenant_id, key)
            outcome = (self._reject_tenant(m, key, inbound, mismatch) if mismatch is not None
                       else self._process_with_retries(m, key, inbound))
            processing.outcome(outcome)
            return outcome

    # ------------------------------------------------------------------ processing

    def _process_with_retries(self, m, key, e: InboundEvent) -> Outcome:
        first = last = error = failure = None
        s = self.settings
        for attempt in range(1, s.max_attempts + 1):
            try:
                with self._connect() as conn:
                    with conn.transaction():
                        conn.execute("SELECT set_config('app.tenant_id', %s, true)", (e.tenant_id,))
                        inserted = conn.execute(
                            f"INSERT INTO {s.schema}.inbox_event (event_id, tenant_id, consumer_group) VALUES (%s, %s, %s) "
                            "ON CONFLICT DO NOTHING", (e.event_id, e.tenant_id, s.consumer_group)).rowcount == 1
                        if not inserted:
                            return Outcome(Kind.DUPLICATE, e.event_id, None, attempt)
                        self._handler(conn, e)
                return Outcome(Kind.PROCESSED, e.event_id, None, attempt)
            except Exception as ex:  # noqa: BLE001 - every handler failure is retried, then dead-lettered
                last = _now()
                first = first or last
                failure = ex if isinstance(ex, HandlerFailure) else None
                error = failure.reason if failure else f"{type(ex).__name__}: {ex}"
                LOG.warning("attempt %s of %s for event %s in %s failed: %s", attempt, s.max_attempts, e.event_id,
                            s.consumer_group, error)
                if failure is not None and not failure.retry:
                    return self._fail(m, key, e, failure, attempt, first, last)
                if attempt < s.max_attempts:
                    time.sleep(s.backoff * (2 ** min(attempt - 1, 16)))
        if failure is not None:
            return self._fail(m, key, e, failure, s.max_attempts, first, last)
        return self._dead_letter(m, key, e.envelope, FailureKind.PROCESSING_FAILED, error, [], s.max_attempts, first, last)
    def _fail(self, m, key, e: InboundEvent, failure: HandlerFailure, attempts: int, first, last) -> Outcome:
        outcome = self._dead_letter(m, key, e.envelope, failure.kind, failure.reason, [], attempts, first, last)
        if failure.audit_action:
            self._write_audit(m, e, failure.audit_action, "denied", {"reason": failure.reason, **failure.details}, failure.audit_action)
        return outcome

    def _tenant_mismatch(self, tenant: str, key: str | None) -> str | None:
        authorized = {str(t) for t in (self._authorized() or ())}
        if tenant not in authorized:
            return f"tenant {tenant} is not authorized for consumer group {self.settings.consumer_group}"
        prefix = _key_tenant(key)
        if prefix != tenant:
            return f"the Kafka key tenant prefix {prefix or '(none)'} differs from the envelope tenantId {tenant}"
        return None

    def _reject_tenant(self, m, key, e: InboundEvent, reason: str) -> Outcome:
        now = _now()
        outcome = self._dead_letter(m, key, e.envelope, FailureKind.TENANT_MISMATCH, reason, [], 1, now, now)
        self._write_audit(m, e, "event.tenant-mismatch", "denied", {"reason": reason}, "tenant-mismatch")
        return outcome
    def _write_audit(self, m, e: InboundEvent, action: str, result: str, details: dict, name: str) -> None:
        """audit.event.recorded through the outbox of the record's tenant; one per record position and `name`."""
        now = _now()
        s = self.settings
        audit = {
            "eventId": str(uuid.uuid5(AUDIT_NAMESPACE, f"{self._position(m)}|{name}")),
            "eventType": "audit.event.recorded", "version": 1, "tenantId": e.tenant_id, "occurredAt": now,
            "payload": {
                "sourceContext": s.source_context, "actor": {"type": "service", "id": s.consumer_group},
                "action": action, "resourceType": "event", "resourceId": e.event_id, "result": result,
                "occurredAt": now, "traceId": e.trace.traceparent[3:35],
                "details": {"consumerGroup": s.consumer_group, "eventType": e.event_type, "topic": m.topic(),
                            **{k: str(v) for k, v in details.items()}},
            },
        }
        try:
            with self._connect() as conn:
                with conn.transaction():
                    conn.execute("SELECT set_config('app.tenant_id', %s, true)", (e.tenant_id,))
                    outbox.write(conn, s.schema, audit, e.trace)
        except psycopg.errors.UniqueViolation:
            pass  # the audit event of this record position is already in the outbox (redelivery after a crash)

    # ------------------------------------------------------------------ dead letters

    def _dead_letter(self, m, key, envelope, kind: FailureKind, reason, errors, attempts, first, last) -> Outcome:
        envelope = envelope if isinstance(envelope, dict) else None
        event_id = _uuid(envelope.get("eventId")) if envelope else None
        tenant = (_uuid(envelope.get("tenantId")) if envelope else None) or _uuid(_key_tenant(key))
        if tenant is None:
            self.undeliverable_count += 1
            LOG.error("record %s (%s) has no determinable tenant; not dead-lettered: %s", self._position(m), kind.value, reason)
            return Outcome(Kind.UNDELIVERABLE, event_id, kind, attempts)
        version = envelope.get("version") if envelope else None
        value = m.value() or b""
        try:
            original, encoding = value.decode("utf-8"), "utf-8"
        except UnicodeDecodeError:
            original, encoding = base64.b64encode(value).decode("ascii"), "base64"
        record = {
            "deadLetterId": str(uuid.uuid5(DEAD_LETTER_NAMESPACE, self._position(m))),
            "tenantId": tenant, "consumerGroup": self.settings.consumer_group, "originalTopic": m.topic(),
            "originalPartition": m.partition(), "originalOffset": m.offset(), "originalKey": key,
            "originalEventId": event_id,
            "originalVersion": version if isinstance(version, int) and not isinstance(version, bool) else None,
            "failureKind": kind.value, "failureReason": (reason or kind.value)[:1000], "attempts": attempts,
            "firstFailedAt": first, "lastFailedAt": last,
            "originalHeaders": {k: (v or b"").decode("utf-8", errors="replace") for k, v in (m.headers() or [])},
            "originalValue": original, "originalValueEncoding": encoding,
        }
        if errors:
            record["validationErrors"] = list(errors)
        problems = dead_letter_errors(record)
        if problems:
            raise ValueError("invalid dead-letter record: " + "; ".join(problems))
        trace = extract_trace(m.headers())
        headers = inject_trace([], trace) if trace else []
        delivered: dict = {}

        def on_delivery(err, _msg):
            delivered["error"] = err

        topic = dead_letter_topic(self.settings.consumer_group)
        try:
            self._producer.produce(topic, value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
                                   key=key.encode("utf-8") if key is not None else None, headers=headers,
                                   on_delivery=on_delivery)
            self._producer.flush(self.settings.dead_letter_timeout)
        except (KafkaException, BufferError, RuntimeError) as ex:
            raise DeliveryError(f"dead-letter send for {self._position(m)} failed: {ex}") from ex
        if "error" not in delivered or delivered["error"] is not None:
            raise DeliveryError(f"dead-letter send for {self._position(m)} failed: {delivered.get('error', 'no acknowledgement')}")
        self._observer.dead_lettered(self.settings.consumer_group, m.topic(), kind)
        LOG.warning("record %s dead-lettered to %s (%s): %s", self._position(m), topic, kind.value, reason)
        return Outcome(Kind.DEAD_LETTERED, event_id, kind, attempts)

    def _position(self, m) -> str:
        return f"{self.settings.consumer_group}|{m.topic()}|{m.partition()}|{m.offset()}"


def subscribed_topics(admin, group_id: str, timeout: float = 30.0) -> set[str]:
    """Subscription introspection: the topics assigned to the live members of a consumer group, read from the broker
    through the admin client. Waits until the group is stable with a member; raises TimeoutError otherwise."""
    from confluent_kafka import ConsumerGroupState

    deadline = time.monotonic() + timeout
    state = None
    while True:
        description = admin.describe_consumer_groups([group_id], request_timeout=max(1.0, deadline - time.monotonic()))[group_id].result()
        state = description.state
        if state == ConsumerGroupState.STABLE and description.members:
            return {tp.topic for member in description.members for tp in (member.assignment.topic_partitions or [])}
        if time.monotonic() >= deadline:
            raise TimeoutError(f"consumer group {group_id} is not stable (state {state})")
        time.sleep(0.2)
