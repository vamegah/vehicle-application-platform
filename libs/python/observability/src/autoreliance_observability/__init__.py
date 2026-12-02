"""Shared observability library, Python (task 4.5b): OpenTelemetry tracing over HTTP (ASGI middleware) and Kafka
(record headers, inbox observer), the fixed Prometheus metric set with GET /metrics on the management port, consumer
lag (`kafka` extra), and a JSON-lines log formatter with the trace ID on every line. gRPC tracing is Java only (no
Python gRPC service in Phase 1). Design "Observability"."""
from .asgi import TracingMiddleware
from .endpoint import DEFAULT_PORT, MetricsEndpoint
from .kafka import InboxTracingObserver, consumer_span, inbox_observer, producer_span
from .lag import ConsumerLagMonitor
from .logformat import JsonFormatter
from .metrics import CACHE_ERRORS, DLT, DURATION, ERRORS, LAG, REQUESTS, PlatformMetrics
from .telemetry import ZERO_SPAN_ID, ZERO_TRACE_ID, Telemetry, TraceContext, current_ids, current_trace_context

__all__ = [
    "TracingMiddleware", "DEFAULT_PORT", "MetricsEndpoint", "InboxTracingObserver", "consumer_span", "inbox_observer",
    "producer_span", "ConsumerLagMonitor", "JsonFormatter", "CACHE_ERRORS", "DLT", "DURATION", "ERRORS", "LAG", "REQUESTS",
    "PlatformMetrics", "ZERO_SPAN_ID", "ZERO_TRACE_ID", "Telemetry", "TraceContext", "current_ids", "current_trace_context",
]
