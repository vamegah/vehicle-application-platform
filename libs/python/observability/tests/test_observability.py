"""Task 4.5b tests. Testcontainers (the Kafka image of platform/docker-compose.yml): one trace spans an HTTP call (ASGI
middleware) and a Kafka hop, with the in-memory exporter; consumer lag. Unit tests: the log format, the metrics endpoint
(every required series), and the inbox observer. All data is fictional. Needs Docker."""
from __future__ import annotations

import json
import logging
import re
import socket
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry import trace
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from testcontainers.core.container import DockerContainer

from autoreliance_observability import (CACHE_ERRORS, DLT, DURATION, ERRORS, LAG, REQUESTS, ZERO_SPAN_ID, ZERO_TRACE_ID,
                                        ConsumerLagMonitor, JsonFormatter, MetricsEndpoint, PlatformMetrics, Telemetry,
                                        TraceContext, TracingMiddleware, consumer_span, inbox_observer, producer_span)
from autoreliance_observability.telemetry import PROPAGATOR

REPO = Path(__file__).resolve().parents[4]
TOPIC, ROUTE = "observability-py-test", "/api/v1/data-readiness/ingestions/{source_system}"
TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


def compose_image(service: str) -> str:
    compose = (REPO / "platform" / "docker-compose.yml").read_text(encoding="utf-8")
    m = re.search(rf"(?m)^  {re.escape(service)}:\s*\n(?:\s+profiles:.*\n)?(?:\s+#.*\n)*\s+image:\s*(\S+)", compose)
    assert m, service
    return m.group(1)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def kafka():
    port = free_port()
    c = (DockerContainer(compose_image("kafka"))
         .with_env("KAFKA_NODE_ID", "1").with_env("KAFKA_PROCESS_ROLES", "broker,controller")
         .with_env("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093")
         .with_env("KAFKA_ADVERTISED_LISTENERS", f"PLAINTEXT://localhost:{port}")
         .with_env("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT")
         .with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER").with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
         .with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1").with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
         .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1").with_env("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
         .with_bind_ports(9092, port))
    c.start()
    bootstrap = f"localhost:{port}"
    try:
        admin = AdminClient({"bootstrap.servers": bootstrap})
        deadline = time.monotonic() + 120
        while True:
            try:
                admin.list_topics(timeout=5)
                break
            except Exception:  # noqa: BLE001 - not ready yet
                assert time.monotonic() < deadline, "Kafka did not start"
                time.sleep(2)
        for f in admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1),
                                      NewTopic("lag-py-test", num_partitions=1, replication_factor=1)]).values():
            f.result(30)
        yield bootstrap
    finally:
        c.stop()


def delivered(producer: Producer, topic: str, value: bytes, headers=None):
    errors = []
    producer.produce(topic, value=value, key=b"0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d:fictional", headers=headers or [],
                     on_delivery=lambda err, _m: errors.append(err))
    producer.flush(30)
    assert errors == [None]


# ---------------------------------------------------------------------- one trace across HTTP and Kafka

def test_one_trace_spans_an_http_call_and_a_kafka_hop(kafka):
    exporter = InMemorySpanExporter()
    telemetry = Telemetry.create("data-readiness", exporter, batch=False)
    metrics = PlatformMetrics("data-readiness")
    producer = Producer({"bootstrap.servers": kafka})
    app = FastAPI()

    @app.post(ROUTE)
    def ingest(source_system: str):
        with producer_span(telemetry, TOPIC) as headers:
            delivered(producer, TOPIC, json.dumps({"sourceSystem": source_system}).encode(), headers)
        return {"accepted": True}

    app.add_middleware(TracingMiddleware, telemetry=telemetry, metrics=metrics, untraced_paths={"/api/v1/data-readiness/health"})
    client = TestClient(app)
    root = telemetry.tracer.start_span("test request", kind=SpanKind.CLIENT)
    with trace.use_span(root, end_on_exit=True):
        carrier: dict = {}
        PROPAGATOR.inject(carrier)
        assert client.post("/api/v1/data-readiness/ingestions/fictional-erp", headers=carrier).status_code == 200
    root_trace = f"{root.get_span_context().trace_id:032x}"

    consumer = Consumer({"bootstrap.servers": kafka, "group.id": f"obs-{uuid.uuid4()}", "auto.offset.reset": "earliest"})
    consumer.subscribe([TOPIC])
    try:
        record, deadline = None, time.monotonic() + 30
        while record is None and time.monotonic() < deadline:
            m = consumer.poll(0.5)
            if m is not None and m.error() is None:
                record = m
    finally:
        consumer.close()
    assert record is not None
    with consumer_span(telemetry, TOPIC, "data-readiness.test", record.headers()) as span:
        logging.getLogger("test").info("handled")
        handled_in = f"{span.get_span_context().trace_id:032x}"

    spans = {(s.kind, s.name): s for s in exporter.get_finished_spans()}
    assert {f"{s.context.trace_id:032x}" for s in spans.values()} == {root_trace} and handled_in == root_trace
    server = spans[(SpanKind.SERVER, f"POST {ROUTE}")]
    produce = spans[(SpanKind.PRODUCER, f"{TOPIC} publish")]
    consume = spans[(SpanKind.CONSUMER, f"{TOPIC} process")]
    assert server.parent.span_id == root.get_span_context().span_id
    assert produce.parent.span_id == server.context.span_id
    assert consume.parent.span_id == produce.context.span_id
    text = metrics.scrape().decode()
    assert f'{REQUESTS}{{context="data-readiness",method="POST",route="{ROUTE}",status_class="2xx"}} 1.0' in text


def test_consumer_lag_is_end_offset_minus_committed_offset(kafka):
    producer = Producer({"bootstrap.servers": kafka})
    for i in range(5):
        delivered(producer, "lag-py-test", f"v{i}".encode())
    group = f"lag-py-{uuid.uuid4()}"
    c = Consumer({"bootstrap.servers": kafka, "group.id": group, "enable.auto.commit": False})
    try:
        c.commit(offsets=[TopicPartition("lag-py-test", 0, 2)], asynchronous=False)
    finally:
        c.close()
    metrics = PlatformMetrics("data-readiness")
    assert ConsumerLagMonitor(AdminClient({"bootstrap.servers": kafka}), group, metrics).sample() == {("lag-py-test", 0): 3}
    assert (f'{LAG}{{consumer_group="{group}",context="data-readiness",partition="0",topic="lag-py-test"}} 3.0'
            in metrics.scrape().decode())


# ---------------------------------------------------------------------- log format

def test_every_log_line_carries_a_trace_id():
    telemetry = Telemetry.create("data-readiness", InMemorySpanExporter(), batch=False)
    formatter = JsonFormatter("data-readiness")
    record = logging.LogRecord("autoreliance.test", logging.INFO, __file__, 1, "no span %s", ("here",), None)
    outside = json.loads(formatter.format(record))
    assert (outside["traceId"], outside["spanId"]) == (ZERO_TRACE_ID, ZERO_SPAN_ID)
    assert outside["message"] == "no span here"
    span = telemetry.tracer.start_span("work")
    with trace.use_span(span, end_on_exit=True):
        try:
            raise ValueError("fictional failure")
        except ValueError:
            import sys

            err = logging.LogRecord("autoreliance.test", logging.ERROR, __file__, 1, "inside", (), sys.exc_info())
        line = formatter.format(err)
    assert "\n" not in line
    inside = json.loads(line)
    assert inside["traceId"] == f"{span.get_span_context().trace_id:032x}" and re.fullmatch(r"[0-9a-f]{32}", inside["traceId"])
    assert inside["spanId"] == f"{span.get_span_context().span_id:016x}"
    assert (inside["level"], inside["logger"], inside["context"]) == ("ERROR", "autoreliance.test", "data-readiness")
    assert "ValueError: fictional failure" in inside["error"] and inside["ts"].endswith("Z")


# ---------------------------------------------------------------------- metrics endpoint

def test_the_metrics_endpoint_exposes_every_required_series():
    metrics = PlatformMetrics("data-readiness")
    metrics.http_request("/api/v1/data-readiness/reports", "GET", 200, 0.012)
    metrics.http_request("/api/v1/data-readiness/reports", "GET", 503, 0.04)
    metrics.dead_lettered("data-readiness.documents", "schema-invalid")
    metrics.cache_error("layout", "load")

    def failing():
        raise RuntimeError("a failing hook does not break the scrape")

    endpoint = MetricsEndpoint(metrics, host="127.0.0.1", port=0,
                               before_scrape=[lambda: metrics.consumer_lag("data-readiness.documents", "document.text.extracted", 0, 7),
                                              failing])
    try:
        base = f"http://127.0.0.1:{endpoint.port}"
        with urllib.request.urlopen(f"{base}/metrics") as r:
            assert r.status == 200 and r.headers["Content-Type"].startswith("text/plain; version=0.0.4")
            body = r.read().decode()
        for name in (REQUESTS, ERRORS, f"{DURATION}_bucket", f"{DURATION}_count", f"{DURATION}_sum", LAG, DLT, CACHE_ERRORS):
            assert re.search(rf"(?m)^{name}\{{", body), name
        assert 'status_class="5xx"' in body and 'failure_kind="schema-invalid"' in body
        assert (f'{LAG}{{consumer_group="data-readiness.documents",context="data-readiness",partition="0",'
                f'topic="document.text.extracted"}} 7.0') in body
        for path, method, status in (("/other", "GET", 404), ("/metrics", "POST", 405)):
            with pytest.raises(urllib.error.HTTPError) as e:
                urllib.request.urlopen(urllib.request.Request(f"{base}{path}", method=method, data=b"" if method == "POST" else None))
            assert e.value.code == status
    finally:
        endpoint.close()


# ---------------------------------------------------------------------- inbox observer

@dataclass
class FakeEvent:
    trace: TraceContext
    trace_attributes: dict = field(default_factory=dict)
    event_id: str = "11111111-2222-4333-8444-555555555555"
    event_type: str = "vehicle.identity.resolved"
    topic: str = "vehicle.identity.resolved"

    @property
    def trace_generated(self) -> bool:
        return bool(self.trace_attributes)


@dataclass
class FakeOutcome:
    kind: object
    failure_kind: object = None


class FakeKind:
    def __init__(self, name):
        self.name = name


def test_the_inbox_observer_continues_the_record_trace_and_counts_dead_letters():
    exporter = InMemorySpanExporter()
    metrics = PlatformMetrics("data-readiness")
    observer = inbox_observer(Telemetry.create("data-readiness", exporter, batch=False), metrics)
    with observer.start(FakeEvent(TraceContext(TRACEPARENT)), "data-readiness.vehicles") as p:
        handler_trace = p.trace
        p.outcome(FakeOutcome(FakeKind("PROCESSED")))
    [span] = exporter.get_finished_spans()
    assert span.kind is SpanKind.CONSUMER
    assert f"{span.context.trace_id:032x}" == "0af7651916cd43dd8448eb211c80319c"
    assert f"{span.parent.span_id:016x}" == "b7ad6b7169203331"
    assert handler_trace.traceparent == f"00-{span.context.trace_id:032x}-{span.context.span_id:016x}-01"
    assert span.attributes["autoreliance.inbox.outcome"] == "PROCESSED"
    assert not trace.get_current_span().get_span_context().is_valid

    class Kind:
        value = "tenant-mismatch"

    observer.dead_lettered("data-readiness.vehicles", "vehicle.identity.resolved", Kind())
    assert ('autoreliance_dlt_records_total{consumer_group="data-readiness.vehicles",context="data-readiness",'
            'failure_kind="tenant-mismatch"} 1.0') in metrics.scrape().decode()


def test_a_record_without_trace_context_gets_a_new_root_span_with_the_missing_context_attributes():
    exporter = InMemorySpanExporter()
    observer = inbox_observer(Telemetry.create("data-readiness", exporter, batch=False), PlatformMetrics("data-readiness"))
    event = FakeEvent(TraceContext("00-11111111111111111111111111111111-2222222222222222-01"),
                      {"autoreliance.trace.origin": "missing-context", "autoreliance.event.id": "fictional-event"})

    class Failure:
        value = "processing-failed"

    with observer.start(event, "data-readiness.vehicles") as p:
        p.outcome(FakeOutcome(FakeKind("DEAD_LETTERED"), Failure()))
    [span] = exporter.get_finished_spans()
    assert span.parent is None
    assert span.attributes["autoreliance.trace.origin"] == "missing-context"
    assert span.attributes["autoreliance.event.id"] == "fictional-event"
    assert span.status.status_code is StatusCode.ERROR
