"""Task 4.2 Testcontainers tests (PostgreSQL and Kafka, the images pinned in platform/docker-compose.yml) of the Python
outbox writer and relay against the real `release` schema migrations (V1 and V2 of release-assurance), the same tables
the Java library's tests use. All data is fictional. Needs Docker; nothing is skipped."""
from __future__ import annotations

import copy
import json
import re
import secrets
import socket
import time
import uuid
from pathlib import Path

import psycopg
import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from testcontainers.core.container import DockerContainer

from autoreliance_events import EventValidationError, TraceContext, extract_trace
from autoreliance_events.outbox import OutboxRelay, producer_config, write

REPO = Path(__file__).resolve().parents[4]
PLATFORM = REPO / "platform"
SCHEMA, TOPIC = "release", "release.risk.scored"
TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
LOGIN_ROLES = ("data_readiness", "legacy_integration", "integration", "configuration", "release", "audit", "audit_app",
               "data_readiness_relay", "legacy_integration_relay", "integration_relay", "configuration_relay", "release_relay")
VECTORS = json.loads((REPO / "libs/test-vectors/events.json").read_text(encoding="utf-8"))


def compose_image(service: str) -> str:
    compose = (PLATFORM / "docker-compose.yml").read_text(encoding="utf-8")
    m = re.search(rf"(?m)^  {re.escape(service)}:\s*\n(?:\s+profiles:.*\n)?\s+image:\s*(\S+)", compose)
    assert m, service
    return m.group(1)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def postgres():
    creds = {r: secrets.token_hex(16) for r in LOGIN_ROLES}
    c = (DockerContainer(compose_image("postgres")).with_env("POSTGRES_DB", "autoreliance").with_env("POSTGRES_USER", "postgres")
         .with_env("POSTGRES_PASSWORD", secrets.token_hex(16))
         .with_volume_mapping(str(PLATFORM / "postgres" / "bootstrap"), "/bootstrap", "ro").with_exposed_ports(5432))
    c.start()
    try:
        deadline = time.monotonic() + 120
        while c.exec(["pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]).exit_code != 0:
            assert time.monotonic() < deadline
            time.sleep(1)
        cmd = ["psql", "-v", "ON_ERROR_STOP=1", "--no-psqlrc", "-q", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]
        for role, value in creds.items():
            cmd += ["-v", f"{role}_password={value}"]
        result = c.exec(cmd + ["-f", "/bootstrap/bootstrap.sql"])
        assert result.exit_code == 0, result.output.decode(errors="replace")
        db = {"host": c.get_container_host_ip(), "port": int(c.get_exposed_port(5432)), "creds": creds}
        with connect(db, SCHEMA) as conn:
            migrations = REPO / "services/release-assurance/src/main/resources/db/migration/release"
            for name in ("V1__baseline.sql", "V2__outbox_relay.sql"):
                conn.execute((migrations / name).read_text(encoding="utf-8"))
            conn.execute("CREATE TABLE release.state_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL)")
            conn.execute("SELECT platform.enable_tenant_rls('release.state_probe')")
        yield db
    finally:
        c.stop()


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
            except Exception:
                assert time.monotonic() < deadline, "Kafka did not start"
                time.sleep(2)
        for f in admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)]).values():
            f.result(30)
        yield bootstrap
    finally:
        c.stop()


def connect(db, role, autocommit=True) -> psycopg.Connection:
    return psycopg.connect(host=db["host"], port=db["port"], dbname="autoreliance", user=role, password=db["creds"][role],
                           autocommit=autocommit)


def event() -> dict:
    e = copy.deepcopy(next(v["event"] for v in VECTORS["validEvents"] if v["event"]["eventType"] == TOPIC))
    e["eventId"] = str(uuid.uuid4())
    return e


def in_tenant(db, tenant, work):
    with connect(db, SCHEMA, autocommit=False) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
            work(conn)


def relay_count(db, sql, event_id) -> int:
    with connect(db, f"{SCHEMA}_relay") as conn:
        return conn.execute(sql, (event_id,)).fetchone()[0]


def consume(bootstrap, event_id, at_least, wait=20.0) -> list:
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"outbox-test-{uuid.uuid4()}", "auto.offset.reset": "earliest"})
    consumer.subscribe([TOPIC])
    out, deadline = [], time.monotonic() + wait
    try:
        while time.monotonic() < deadline and len(out) < at_least:
            msg = consumer.poll(0.5)
            if msg is not None and msg.error() is None and json.loads(msg.value())["eventId"] == event_id:
                out.append(msg)
        settle = time.monotonic() + 2
        while time.monotonic() < settle:
            msg = consumer.poll(0.5)
            if msg is not None and msg.error() is None and json.loads(msg.value())["eventId"] == event_id:
                out.append(msg)
    finally:
        consumer.close()
    return out


@pytest.fixture
def relay(postgres, kafka):
    producer = Producer(producer_config(kafka, "outbox-test-py"))
    make = lambda after_send=None: OutboxRelay(lambda: connect(postgres, f"{SCHEMA}_relay", autocommit=False), SCHEMA, producer,
                                               batch_size=50, send_timeout=30, after_send=after_send)
    make().publish_pending()
    return make


def state_change(conn, tenant):
    conn.execute("INSERT INTO release.state_probe (id, tenant_id) VALUES (%s, %s)", (str(uuid.uuid4()), tenant))


def test_state_change_and_event_commit_together(postgres, relay):
    e = event()
    in_tenant(postgres, e["tenantId"], lambda c: (state_change(c, e["tenantId"]), write(c, SCHEMA, e, TraceContext(TRACEPARENT))))
    assert relay_count(postgres, "SELECT count(*) FROM release.outbox WHERE id = %s", e["eventId"]) == 1


def test_rollback_removes_both_the_state_change_and_the_event(postgres, relay):
    e = event()

    def work(c):
        state_change(c, e["tenantId"])
        write(c, SCHEMA, e)
        raise RuntimeError("simulated failure after both writes")

    with connect(postgres, SCHEMA, autocommit=False) as c, c.transaction():
        c.execute("SELECT set_config('app.tenant_id', %s, true)", (e["tenantId"],))
        before = c.execute("SELECT count(*) FROM release.state_probe").fetchone()[0]
    with pytest.raises(RuntimeError, match="simulated failure"):
        in_tenant(postgres, e["tenantId"], work)
    assert relay_count(postgres, "SELECT count(*) FROM release.outbox WHERE id = %s", e["eventId"]) == 0
    with connect(postgres, SCHEMA, autocommit=False) as c, c.transaction():
        c.execute("SELECT set_config('app.tenant_id', %s, true)", (e["tenantId"],))
        assert c.execute("SELECT count(*) FROM release.state_probe").fetchone()[0] == before


def test_an_invalid_event_is_never_stored(postgres, relay):
    e = event()
    e["payload"]["score"] = 101
    with pytest.raises(EventValidationError):
        in_tenant(postgres, e["tenantId"], lambda c: write(c, SCHEMA, e))
    assert relay_count(postgres, "SELECT count(*) FROM release.outbox WHERE id = %s", e["eventId"]) == 0


def test_an_event_of_another_tenant_is_rejected_by_the_tenant_policy(postgres, relay):
    e = event()
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        in_tenant(postgres, "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910", lambda c: write(c, SCHEMA, e))


def test_relay_publishes_with_the_stored_key_headers_and_envelope(postgres, kafka, relay):
    e = event()
    in_tenant(postgres, e["tenantId"], lambda c: write(c, SCHEMA, e, TraceContext(TRACEPARENT, "vendor=fictional")))
    assert relay().publish_pending().published >= 1
    assert relay_count(postgres, "SELECT count(*) FROM release.outbox WHERE id = %s AND published_at IS NOT NULL", e["eventId"]) == 1
    [msg] = consume(kafka, e["eventId"], 1)
    assert msg.key().decode() == f"{e['tenantId']}:{e['payload']['softwareArtifactCanonicalId']}"
    assert extract_trace(msg.headers()) == TraceContext(TRACEPARENT, "vendor=fictional")
    assert json.loads(msg.value()) == e
    assert relay().publish_pending().published == 0


def test_a_relay_crash_before_commit_redelivers_on_restart(postgres, kafka, relay):
    e = event()
    in_tenant(postgres, e["tenantId"], lambda c: write(c, SCHEMA, e, TraceContext(TRACEPARENT)))

    def crash(ids):
        raise RuntimeError("simulated relay crash after send, before commit")

    with pytest.raises(RuntimeError, match="simulated relay crash"):
        relay(after_send=crash).publish_pending()
    assert relay_count(postgres, "SELECT count(*) FROM release.outbox WHERE id = %s AND published_at IS NULL", e["eventId"]) == 1
    assert relay().publish_pending().published >= 1
    assert relay_count(postgres, "SELECT count(*) FROM release.outbox WHERE id = %s AND published_at IS NOT NULL", e["eventId"]) == 1
    messages = consume(kafka, e["eventId"], 2)
    assert len(messages) == 2, "at least once: sent before the crash and again after the restart"
    assert all(extract_trace(m.headers()) is not None for m in messages)
