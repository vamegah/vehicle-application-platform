"""The platform's fixed metric set (task 4.5b, Req 19.4), the same Prometheus names and labels as the Java
PlatformMetrics (labels declared in alphabetical order, the order Micrometer prints, so both languages expose identical
series). Labels never carry a tenant ID. Each PlatformMetrics has its own registry."""
from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

REQUESTS = "autoreliance_http_server_requests_total"
ERRORS = "autoreliance_http_server_errors_total"
DURATION = "autoreliance_http_server_request_duration_seconds"
LAG = "autoreliance_kafka_consumer_lag"
DLT = "autoreliance_dlt_records_total"
CACHE_ERRORS = "autoreliance_cache_errors_total"
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


class PlatformMetrics:
    def __init__(self, context: str):
        self.context = context
        self.registry = CollectorRegistry()
        r = self.registry
        self._requests = Counter("autoreliance_http_server_requests", "HTTP requests",
                                 ["context", "method", "route", "status_class"], registry=r)
        self._errors = Counter("autoreliance_http_server_errors", "HTTP 5xx responses", ["context", "method", "route"], registry=r)
        self._duration = Histogram("autoreliance_http_server_request_duration_seconds", "HTTP request latency",
                                   ["context", "method", "route", "status_class"], registry=r)
        self._lag = Gauge("autoreliance_kafka_consumer_lag", "Consumer lag (end offset minus committed offset)",
                          ["consumer_group", "context", "partition", "topic"], registry=r)
        self._dlt = Counter("autoreliance_dlt_records", "Records sent to a dead-letter topic",
                            ["consumer_group", "context", "failure_kind"], registry=r)
        self._cache = Counter("autoreliance_cache_errors", "Cache errors", ["cache", "context", "operation"], registry=r)

    def http_request(self, route: str, method: str, status: int, seconds: float) -> None:
        """One finished HTTP server request; route is the route template, never the raw path."""
        labels = {"context": self.context, "method": method, "route": route, "status_class": f"{status // 100}xx"}
        self._requests.labels(**labels).inc()
        self._duration.labels(**labels).observe(seconds)
        if status >= 500:
            self._errors.labels(context=self.context, method=method, route=route).inc()

    def dead_lettered(self, consumer_group: str, failure_kind: str) -> None:
        self._dlt.labels(consumer_group=consumer_group, context=self.context, failure_kind=failure_kind).inc()

    def cache_error(self, cache: str, operation: str) -> None:
        self._cache.labels(cache=cache, context=self.context, operation=operation).inc()

    def consumer_lag(self, consumer_group: str, topic: str, partition: int, value: int) -> None:
        self._lag.labels(consumer_group=consumer_group, context=self.context, partition=str(partition), topic=topic).set(max(0, value))

    def scrape(self) -> bytes:
        return generate_latest(self.registry)
