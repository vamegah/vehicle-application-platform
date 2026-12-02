"""ASGI tracing and request metrics (task 4.5b; the Java HttpServerTracingFilter). Extracts W3C trace context from the
request headers, starts a SERVER span made current for the app (so logs, outbox writes, and outgoing calls carry its
trace), and records the PlatformMetrics request, error, and latency series. The route label is the route template the
router stored in the scope (Starlette and FastAPI set scope["route"]), else "unmatched", so raw paths never become
labels. Add it outside the tenancy middleware so rejected calls are traced too."""
from __future__ import annotations

import time

from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode

from .metrics import PlatformMetrics
from .telemetry import PROPAGATOR, Telemetry


class TracingMiddleware:
    def __init__(self, app, telemetry: Telemetry, metrics: PlatformMetrics, untraced_paths=()):
        self.app, self._telemetry, self._metrics = app, telemetry, metrics
        self._untraced = frozenset(untraced_paths)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("path") in self._untraced:
            await self.app(scope, receive, send)
            return
        carrier = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        parent = PROPAGATOR.extract(carrier)
        method, path = scope.get("method", "GET"), scope.get("path", "")
        span = self._telemetry.tracer.start_span(method, context=parent, kind=SpanKind.SERVER,
                                                 attributes={"http.request.method": method, "url.path": path})
        status = {"code": 500}
        start = time.perf_counter()

        async def capture(message):
            if message["type"] == "http.response.start":
                status["code"] = message["status"]
            await send(message)

        failure = None
        try:
            with trace.use_span(span, end_on_exit=False):
                await self.app(scope, receive, capture)
        except Exception as e:
            failure = e
            raise
        finally:
            route_obj = scope.get("route")
            route = getattr(route_obj, "path_format", None) or getattr(route_obj, "path", None) or "unmatched"
            code = 500 if failure is not None and status["code"] < 500 else status["code"]
            span.update_name(f"{method} {route}")
            span.set_attribute("http.route", route)
            span.set_attribute("http.response.status_code", code)
            if code >= 500:
                span.set_status(Status(StatusCode.ERROR))
            if failure is not None:
                span.record_exception(failure)
            span.end()
            self._metrics.http_request(route, method, code, time.perf_counter() - start)
