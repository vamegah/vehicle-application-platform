"""The process's OpenTelemetry setup (task 4.5b, Req 19.1; the Java Telemetry): W3C trace context propagation only, a
tracer named for the context, and spans exported over OTLP gRPC to the collector. No global provider is installed;
every helper of this library takes a Telemetry."""
from __future__ import annotations

from dataclasses import dataclass

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor, SpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

ZERO_TRACE_ID = "0" * 32
ZERO_SPAN_ID = "0" * 16
PROPAGATOR = TraceContextTextMapPropagator()


@dataclass(frozen=True)
class TraceContext:
    """A W3C trace context with the attribute names of autoreliance_events.TraceContext, so it can be passed to
    autoreliance_events.outbox.write and returned from an inbox observer."""
    traceparent: str
    tracestate: str | None = None


class Telemetry:
    def __init__(self, context: str, provider: TracerProvider):
        self.context, self.provider = context, provider
        self.tracer = provider.get_tracer(f"autoreliance.{context}")

    @classmethod
    def create(cls, context: str, exporter: SpanExporter, batch: bool = True) -> "Telemetry":
        provider = TracerProvider(resource=Resource.create({"service.name": context}))
        provider.add_span_processor(BatchSpanProcessor(exporter) if batch else SimpleSpanProcessor(exporter))
        return cls(context, provider)

    @classmethod
    def otlp(cls, context: str, endpoint: str) -> "Telemetry":
        """Production setup: batch export over OTLP gRPC to endpoint (compose: http://otel-collector:4317)."""
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

        return cls.create(context, OTLPSpanExporter(endpoint=endpoint, insecure=endpoint.startswith("http://")))

    def context_of(self, tc) -> Context | None:
        """The remote parent context of a stored W3C trace context (None when it is missing or invalid)."""
        if tc is None or not getattr(tc, "traceparent", None):
            return None
        carrier = {"traceparent": tc.traceparent}
        if getattr(tc, "tracestate", None):
            carrier["tracestate"] = tc.tracestate
        ctx = PROPAGATOR.extract(carrier)
        return ctx if trace.get_current_span(ctx).get_span_context().is_valid else None

    def shutdown(self) -> None:
        self.provider.shutdown()


def current_trace_context() -> TraceContext | None:
    """The current span as a W3C context (for outbox.write); None outside a span."""
    sc = trace.get_current_span().get_span_context()
    if not sc.is_valid:
        return None
    state = sc.trace_state.to_header() if sc.trace_state else None
    return TraceContext(f"00-{sc.trace_id:032x}-{sc.span_id:016x}-{int(sc.trace_flags):02x}", state or None)


def current_ids() -> tuple[str, str]:
    """(traceId, spanId) of the current span, or the all-zero IDs outside any span."""
    sc = trace.get_current_span().get_span_context()
    return (f"{sc.trace_id:032x}", f"{sc.span_id:016x}") if sc.is_valid else (ZERO_TRACE_ID, ZERO_SPAN_ID)
