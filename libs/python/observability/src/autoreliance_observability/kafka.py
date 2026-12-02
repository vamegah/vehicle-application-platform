"""Kafka tracing (task 4.5b; the Java KafkaTracing). Trace context travels in the W3C record headers, never in the
body; headers are (name, bytes) pairs as the Python Kafka clients use them. Producers either write through the outbox
(pass current_trace_context() to outbox.write; the relay publishes the stored headers) or use producer_span. Consumers
use inbox_observer (a CONSUMER span per record, child of the record's context, or a new root span with the
missing-context attributes of task 4.3); its context is what the handler and its outbox writes continue."""
from __future__ import annotations

from contextlib import contextmanager

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import SpanKind, Status, StatusCode

from .metrics import PlatformMetrics
from .telemetry import PROPAGATOR, Telemetry, current_trace_context


def _carrier(headers) -> dict:
    out = {}
    for k, v in headers or []:
        if k in ("traceparent", "tracestate") and v is not None:
            out[k] = v.decode("ascii", errors="replace") if isinstance(v, (bytes, bytearray)) else str(v)
    return out


@contextmanager
def producer_span(telemetry: Telemetry, topic: str, headers: list | None = None):
    """A PRODUCER span around a direct send; yields the record headers with the span's trace context injected."""
    span = telemetry.tracer.start_span(f"{topic} publish", kind=SpanKind.PRODUCER,
                                       attributes={"messaging.system": "kafka", "messaging.destination.name": topic})
    with trace.use_span(span, end_on_exit=True):
        carrier: dict = {}
        PROPAGATOR.inject(carrier)
        out = [(k, v) for k, v in (headers or []) if k not in ("traceparent", "tracestate")]
        out += [(k, v.encode("ascii")) for k, v in carrier.items()]
        yield out


@contextmanager
def consumer_span(telemetry: Telemetry, topic: str, consumer_group: str, headers):
    """A CONSUMER span for a record received outside the inbox, current inside the block."""
    parent = PROPAGATOR.extract(_carrier(headers))
    span = telemetry.tracer.start_span(f"{topic} process", context=parent, kind=SpanKind.CONSUMER,
                                       attributes={"messaging.system": "kafka", "messaging.destination.name": topic,
                                                   "messaging.consumer.group.name": consumer_group})
    with trace.use_span(span, end_on_exit=True):
        yield span


class _Processing:
    def __init__(self, span, trace_context):
        self._span, self.trace = span, trace_context

    def outcome(self, outcome) -> None:
        kind = getattr(outcome.kind, "name", str(outcome.kind))
        self._span.set_attribute("autoreliance.inbox.outcome", kind)
        if kind == "DEAD_LETTERED":
            self._span.set_status(Status(StatusCode.ERROR, getattr(outcome.failure_kind, "value", None)))


class InboxTracingObserver:
    """The autoreliance_events.inbox observer: consumer spans and the dead-letter counter (duck-typed, so this package
    does not depend on autoreliance-events)."""

    def __init__(self, telemetry: Telemetry, metrics: PlatformMetrics):
        self._telemetry, self._metrics = telemetry, metrics

    @contextmanager
    def start(self, event, consumer_group: str):
        attributes = {"messaging.system": "kafka", "messaging.destination.name": event.topic,
                      "messaging.consumer.group.name": consumer_group, "messaging.message.id": str(event.event_id),
                      "autoreliance.event.type": event.event_type}
        attributes.update(event.trace_attributes or {})
        parent = None if event.trace_generated else self._telemetry.context_of(event.trace)
        span = self._telemetry.tracer.start_span(f"{event.topic} process", context=parent or Context(),
                                                 kind=SpanKind.CONSUMER, attributes=attributes)
        with trace.use_span(span, end_on_exit=True):
            yield _Processing(span, current_trace_context())

    def dead_lettered(self, consumer_group: str, topic: str, kind) -> None:
        self._metrics.dead_lettered(consumer_group, getattr(kind, "value", str(kind)))


def inbox_observer(telemetry: Telemetry, metrics: PlatformMetrics) -> InboxTracingObserver:
    return InboxTracingObserver(telemetry, metrics)
