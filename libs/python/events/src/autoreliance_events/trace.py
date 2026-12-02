"""W3C trace context on Kafka record headers only (never in the envelope body).

Headers are a list of (name, bytes) pairs, the shape the Python Kafka clients use; no Kafka client is a dependency
(the client is chosen with the first data-readiness consumer, tasks 6.12 and 6.13).
"""
from __future__ import annotations

import re
from dataclasses import dataclass

TRACEPARENT = "traceparent"
TRACESTATE = "tracestate"
_TRACEPARENT = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
MAX_TRACESTATE = 512


@dataclass(frozen=True)
class TraceContext:
    traceparent: str
    tracestate: str | None = None


def valid_traceparent(value: str) -> bool:
    m = _TRACEPARENT.match(value)
    return bool(m) and m.group(1) != "ff" and m.group(2) != "0" * 32 and m.group(3) != "0" * 16


def inject_trace(headers: list[tuple[str, bytes]] | None, context: TraceContext) -> list[tuple[str, bytes]]:
    """Return headers with any previous trace headers replaced by context."""
    if not valid_traceparent(context.traceparent):
        raise ValueError("invalid traceparent")
    if context.tracestate is not None and len(context.tracestate) > MAX_TRACESTATE:
        raise ValueError("tracestate is longer than 512 characters")
    out = [(k, v) for k, v in (headers or []) if k not in (TRACEPARENT, TRACESTATE)]
    out.append((TRACEPARENT, context.traceparent.encode("ascii")))
    if context.tracestate:
        out.append((TRACESTATE, context.tracestate.encode("ascii")))
    return out


def extract_trace(headers: list[tuple[str, bytes]] | None) -> TraceContext | None:
    """The trace context of a record, or None when traceparent is missing or invalid (W3C: ignore it)."""
    values = {}
    for k, v in headers or []:
        if k in (TRACEPARENT, TRACESTATE) and v is not None:
            values[k] = v.decode("ascii", errors="replace") if isinstance(v, (bytes, bytearray)) else str(v)
    parent = values.get(TRACEPARENT)
    if parent is None or not valid_traceparent(parent):
        return None
    state = values.get(TRACESTATE)
    return TraceContext(parent, state if state and len(state) <= MAX_TRACESTATE else None)
