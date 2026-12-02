"""JSON-lines log formatter (task 4.5b, Req 19.5; the Java JsonLogEncoder): one JSON object per line with ts, level,
logger, context, traceId, spanId, message, and error (traceback) when an exception was logged. Every line carries a
trace ID: the current span's, or the all-zero ID outside any span.

    handler.setFormatter(JsonFormatter("data-readiness"))
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from .telemetry import current_ids


class JsonFormatter(logging.Formatter):
    def __init__(self, context: str):
        super().__init__()
        self.context = context

    def format(self, record: logging.LogRecord) -> str:
        trace_id, span_id = current_ids()
        line = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "context": self.context,
            "traceId": trace_id,
            "spanId": span_id,
            "message": record.getMessage(),
        }
        if record.exc_info:
            line["error"] = self.formatException(record.exc_info)
        return json.dumps(line, ensure_ascii=False)
