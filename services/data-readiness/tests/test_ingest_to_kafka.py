"""Task 6.11: an end-to-end test, ingest to vehicle.identity.resolved on Kafka, with Testcontainers: PostgreSQL and Kafka from the
images pinned in platform/docker-compose.yml, the topics of platform/kafka/topics.txt, the real ASGI app, the normalization
task (run eagerly), and the real outbox relay as the data_readiness_relay role with an idempotent confluent-kafka producer.
Nothing else runs, and in particular not legacy-integration: data-readiness takes no part of its input from another service. A
consumer reads the topic from the start and checks every message. All data is fictional. Needs Docker."""
from __future__ import annotations
import json
import re
import socket
import time
import uuid
from pathlib import Path
import psycopg
import pytest
from autoreliance_events import Status, partition_key_for, validate_inbound
from autoreliance_events.outbox import OutboxRelay, producer_config
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi.testclient import TestClient
from testcontainers.core.container import DockerContainer
from app.data_readiness import runtime as runtime_module
from app.data_readiness import tasks
from app.data_readiness.main import create_app
from ingest_support import TENANT_A, TENANT_B, Signer, component, rows, runtime, snapshot, software, token, vehicle
from test_ingestion_api import auth
from test_migrations import PLATFORM, SCHEMA, database, migrated  # noqa: F401 (fixtures)
TOPIC = "vehicle.identity.resolved"
TOPICS_FILE = PLATFORM / "kafka" / "topics.txt"
def compose_image(service: str) -> str:
    compose = (PLATFORM / "docker-compose.yml").read_text(encoding="utf-8")
    match = re.search(rf"(?m)^  {re.escape(service)}:\s*\n(?:\s+profiles:.*\n)?\s+image:\s*(\S+)", compose)
    assert match, service
    return match.group(1)
@pytest.fixture(scope="module")
def kafka():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    container = (DockerContainer(compose_image("kafka"))
                 .with_env("KAFKA_NODE_ID", "1").with_env("KAFKA_PROCESS_ROLES", "broker,controller")
                 .with_env("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093")
                 .with_env("KAFKA_ADVERTISED_LISTENERS", f"PLAINTEXT://localhost:{port}")
                 .with_env("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT")
                 .with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER").with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                 .with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1").with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                 .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1").with_env("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                 .with_env("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")  # as in compose: only the topics of topics.txt exist
                 .with_bind_ports(9092, port))
    container.start()
    bootstrap = f"localhost:{port}"
    try:
        admin = AdminClient({"bootstrap.servers": bootstrap})
        deadline = time.monotonic() + 120
        while True:
            try:
                admin.list_topics(timeout=5)
                break
            except Exception:  # noqa: BLE001 - the broker is still starting
                assert time.monotonic() < deadline, "Kafka did not start"
                time.sleep(2)
        wanted = [line.split() for line in TOPICS_FILE.read_text(encoding="utf-8").splitlines() if line.strip() and not line.startswith("#")]
        for future in admin.create_topics([NewTopic(name, num_partitions=int(partitions), replication_factor=1) for name, partitions in wanted]).values():
            future.result(60)
        yield bootstrap
    finally:
        container.stop()
@pytest.fixture(scope="module")
def signer():
    return Signer()
@pytest.fixture(scope="module")
def rt(migrated, signer):
    resources = runtime(migrated, signer, lambda tenant, ingestion: tasks.normalize_ingestion.apply(args=[tenant, ingestion], throw=True))
    patch = pytest.MonkeyPatch()
    patch.setattr(runtime_module, "default", lambda: resources)
    yield resources
    patch.undo()
@pytest.fixture(scope="module")
def client(rt):
    return TestClient(create_app(lambda: rt), raise_server_exceptions=False)
@pytest.fixture(scope="module")
def relay(migrated, kafka):
    def connect() -> psycopg.Connection:
        return psycopg.connect(host=migrated["host"], port=migrated["port"], dbname="autoreliance", user="data_readiness_relay",
                               password=migrated["credentials"]["data_readiness_relay"])
    return OutboxRelay(connect, SCHEMA, Producer(producer_config(kafka, "data-readiness-e2e")), batch_size=500, send_timeout=30.0)
def drain(relay) -> int:
    published = 0
    while True:
        result = relay.publish_pending()
        assert result.failed == 0, result
        published += result.published
        if result.published == 0:
            return published
def consume(kafka, expected: int, wait: float = 40.0, extra_wait: float = 0.0) -> list:
    """Every record of the topic from the start, until `expected` arrived (then a further `extra_wait` seconds for stragglers)."""
    consumer = Consumer({"bootstrap.servers": kafka, "group.id": f"e2e-{uuid.uuid4()}", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([TOPIC])
    records, deadline, done_at = [], time.monotonic() + wait, None
    try:
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is not None and message.error() is None:
                records.append((message.key().decode(), message.value().decode("utf-8"), dict(message.headers() or [])))
            if len(records) >= expected and done_at is None:
                done_at = time.monotonic() + extra_wait
            if done_at is not None and time.monotonic() >= done_at:
                break
    finally:
        consumer.close()
    return records
def test_the_topic_exists_with_the_contract_partitions(kafka):
    metadata = AdminClient({"bootstrap.servers": kafka}).list_topics(timeout=10)
    assert len(metadata.topics[TOPIC].partitions) == 12
def test_an_ingestion_reaches_kafka_as_valid_identity_events_and_only_once(client, signer, rt, relay, kafka, migrated):
    system = f"FICT-E2E-{token()}"
    records = {TENANT_A: [vehicle(), component(), software(), snapshot()], TENANT_B: [vehicle()]}
    vins = [r["attributes"].get("vin") or r["attributes"].get("vehicle.vin") for batch in records.values() for r in batch
            if r["entityType"] in {"vehicle", "configuration-snapshot"}]
    for tenant, batch in records.items():
        response = client.post("/api/v1/data-readiness/ingest/erp", headers=auth(signer, tenant), json={"sourceSystem": system, "records": batch})
        assert response.status_code == 202
        status = client.get(f"/api/v1/data-readiness/ingestions/{response.json()['data']['ingestionId']}", headers=auth(signer, tenant)).json()["data"]
        assert status["status"] == "completed" and status["counts"]["accepted"] == len(batch), "the worker task normalized it"
    pending = sum(scalar_rows(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.outbox WHERE published_at IS NULL") for tenant in records)
    assert pending >= 5
    assert drain(relay) == pending, "the relay publishes every pending row, and only those"
    expected_ids = {}
    for tenant in records:
        for event_id, canonical_id, version in rows(rt, tenant, f"SELECT id::text, payload->'payload'->>'canonicalId', (payload->'payload'->>'entityVersion')::int "
                                                               f"FROM {SCHEMA}.outbox WHERE event_type = %s", (TOPIC,)):
            expected_ids[event_id] = (tenant, canonical_id, version)
    mine = {k: v for k, v in expected_ids.items()}
    consumed = consume(kafka, len(mine), extra_wait=3.0)
    received = {}
    for key, value, headers in consumed:
        result = validate_inbound(value)
        assert result.status is Status.VALID, (result, value)
        event = result.event
        assert key == partition_key_for(event) == f"{event['tenantId']}:{event['payload']['canonicalId']}"
        assert event["eventType"] == TOPIC and event["eventId"] not in received, "no message is repeated"
        received[event["eventId"]] = event
        assert not any(vin in value for vin in vins), "no raw VIN is published"
    ours = {i: e for i, e in received.items() if i in mine}
    assert set(ours) == set(mine), "every event of the outbox reached Kafka"
    for event_id, (tenant, canonical_id, version) in mine.items():
        event = ours[event_id]
        assert (event["tenantId"], event["payload"]["canonicalId"], event["payload"]["entityVersion"], event["payload"]["change"]) == (tenant, canonical_id, version, "created")
    assert {e["payload"]["entityType"] for e in ours.values() if e["tenantId"] == TENANT_A} == {"vehicle", "component-instance", "software-artifact", "configuration-snapshot"}
    assert {e["tenantId"] for e in ours.values()} == {TENANT_A, TENANT_B}
    for tenant in records:
        assert scalar_rows(rt, tenant, f"SELECT count(*) FROM {SCHEMA}.outbox WHERE published_at IS NULL") == 0
    # nothing more is published for work that is already done: a relay run, and the same records submitted again
    assert drain(relay) == 0
    for tenant, batch in records.items():
        again = client.post("/api/v1/data-readiness/ingest/erp", headers=auth(signer, tenant), json={"sourceSystem": system, "records": batch})
        assert again.json()["data"]["counts"]["duplicate"] == len(batch)
    assert drain(relay) == 0
    assert len(consume(kafka, len(received) + 1, wait=6.0)) == len(consumed), "the topic holds no new message"
def scalar_rows(rt, tenant, sql, params=()):
    return rows(rt, tenant, sql, params)[0][0]
def test_a_changed_record_publishes_one_updated_event_with_the_next_version(client, signer, rt, relay, kafka):
    system = f"FICT-E2E-{token()}"
    original = vehicle()
    changed = {**original, "attributes": {**original["attributes"], "trim": "FICTIONAL-TRIM-CHANGED"}}
    for record in (original, changed):
        assert client.post("/api/v1/data-readiness/ingest/erp", headers=auth(signer), json={"sourceSystem": system, "records": [record]}).status_code == 202
    drain(relay)
    canonical = scalar_rows(rt, TENANT_A, f"SELECT canonical_id::text FROM {SCHEMA}.normalized_record WHERE source_system = %s", (system,))
    total = scalar_rows(rt, TENANT_A, f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = %s", (TOPIC,)) + \
        scalar_rows(rt, TENANT_B, f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = %s", (TOPIC,))
    events = [json.loads(value) for _, value, _ in consume(kafka, total, extra_wait=2.0)]
    mine = sorted((e["payload"]["entityVersion"], e["payload"]["change"], e["payload"]["attributes"]["trim"]) for e in events if e["payload"]["canonicalId"] == canonical)
    assert mine == [(1, "created", "FICTIONAL-TRIM"), (2, "updated", "FICTIONAL-TRIM-CHANGED")]
