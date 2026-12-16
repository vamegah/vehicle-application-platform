"""Task 6.12a Testcontainers tests of the `document.text.extracted` consumer and the read-only object-store adapter:
PostgreSQL and Kafka from the images pinned in platform/docker-compose.yml, and the digest-pinned Garage image (a plain
DockerContainer, set up through the /garage CLI as scripts/verification/python/test_garage_boto3_smoke.py does). The real
InboxConsumer, the real handler, the real Entity_Resolver and the real adapter run; nothing runs from legacy-integration.
Group `data-readiness-document` and topic `document.text.extracted` are the real names. All data is fictional. Needs Docker."""
from __future__ import annotations
import ast
import hashlib
import json
import os
import re
import secrets
import socket
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
import boto3
import psycopg
import pytest
from autoreliance_events import document_event_id
from autoreliance_events import TraceContext
from autoreliance_events.inbox import FailureKind, InboundEvent, InboxConsumer, Kind, consumer_config
from autoreliance_events.outbox import producer_config
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer
from testcontainers.core.container import DockerContainer
from testcontainers.core.waiting_utils import wait_for_logs
from app.data_readiness import document_consumer, storage
from app.data_readiness.document_consumer import DocumentTextHandler, inbox_settings
from app.data_readiness.resolver import EntityResolver
from app.data_readiness.storage import LayoutConfigurationError, LayoutResolver, StorageProvider, StorageSettings
from ingest_support import Keys, fictional_vin
from test_ingest_to_kafka import compose_image, kafka  # noqa: F401 (the kafka fixture)
from test_migrations import SCHEMA, SERVICE, database, migrated  # noqa: F401 (fixtures)
GARAGE_IMAGE = "dxflrs/garage:v2.6.0@sha256:4b5a318fc9fe2fbec5d3af590eeafe05d83492e6411266fa0b9e215c20264013"
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
ENV = "dev"
TOPIC, GROUP, DLT = document_consumer.TOPIC, document_consumer.GROUP, "dlt.data-readiness-document"
DEDICATED_B = {"storage.layout": "dedicated", "storage.layout.reason": "physical-isolation", "storage.layout.approval-ref": "DEC-2026-12-01-fictional-1",
               "storage.layout.approved-at": "2026-12-01"}
SECRET_RE = re.compile(r"(?i)(secret key:\s*)\S+")
def text_bucket(tenant: str | None = None) -> str:
    return f"autoreliance-text-{ENV}" + (f"-{tenant}" if tenant else "")
def raw_bucket(tenant: str | None = None) -> str:
    return f"autoreliance-raw-{ENV}" + (f"-{tenant}" if tenant else "")
# ------------------------------------------------------------------------------------------------ Garage
class Garage:
    def __init__(self, container, url: str, keys: dict):
        self.container, self.url, self.keys = container, url, keys
    def client(self, who: str):
        access_key, secret_key = self.keys[who]
        return boto3.client("s3", endpoint_url=self.url, region_name="garage", aws_access_key_id=access_key,
                            aws_secret_access_key=secret_key, config=storage.client_config())
def _exec(container, *cmd: str) -> str:
    code, out = container.exec(list(cmd))
    text = out.decode() if isinstance(out, bytes) else str(out)
    assert code == 0, " ".join(cmd) + " failed: " + SECRET_RE.sub(r"\1***", text)
    return text
@pytest.fixture(scope="module")
def garage():
    config = ('metadata_dir = "/tmp/meta"\ndata_dir = "/tmp/data"\ndb_engine = "sqlite"\nreplication_factor = 1\n'
              'rpc_bind_addr = "[::]:3901"\nrpc_public_addr = "127.0.0.1:3901"\n' f'rpc_secret = "{secrets.token_hex(32)}"\n\n'
              '[s3_api]\ns3_region = "garage"\napi_bind_addr = "[::]:3900"\nroot_domain = ".s3.garage.localhost"\n')
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "garage.toml")
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            f.write(config)
        container = DockerContainer(GARAGE_IMAGE).with_exposed_ports(3900).with_volume_mapping(path, "/etc/garage.toml", "ro")
        container.start()
        try:
            wait_for_logs(container, "S3 API server listening", timeout=60)
            deadline, node = time.monotonic() + 60, None
            while node is None:
                code, out = container.exec(["/garage", "status"])
                match = re.search(r"([0-9a-f]{16})\s", out.decode()) if code == 0 else None
                node = match.group(1) if match else None
                assert node or time.monotonic() < deadline, "Garage reported no node id"
                time.sleep(0.5)
            _exec(container, "/garage", "layout", "assign", "-z", "dc1", "-c", "1G", node)
            _exec(container, "/garage", "layout", "apply", "--version", "1")
            buckets = [text_bucket(), raw_bucket(), text_bucket(TENANT_B), raw_bucket(TENANT_B)]
            for bucket in buckets:
                _exec(container, "/garage", "bucket", "create", bucket)
            keys = {}
            for name in ("data-readiness", "writer", "no-grants"):
                out = _exec(container, "/garage", "key", "create", name)
                keys[name] = (re.search(r"Key ID:\s*(\S+)", out).group(1), re.search(r"Secret key:\s*(\S+)", out).group(1))
            for bucket in buckets:  # the writer stands for legacy-integration's key, only to put the test objects
                _exec(container, "/garage", "bucket", "allow", "--read", "--write", "--owner", bucket, "--key", "writer")
            for bucket in (text_bucket(), text_bucket(TENANT_B)):  # the data-readiness key: read on the text buckets only
                _exec(container, "/garage", "bucket", "allow", "--read", bucket, "--key", "data-readiness")
            time.sleep(2)
            yield Garage(container, f"http://{container.get_container_host_ip()}:{container.get_exposed_port(3900)}", keys)
        finally:
            container.stop()
# ------------------------------------------------------------------------------------------------ the consumer under test
class CountingProvider:
    """The real adapter, with a count of the store reads."""
    def __init__(self, inner: StorageProvider):
        self.inner, self.reads = inner, 0
    def get_object(self, tenant, uri, max_bytes):
        self.reads += 1
        return self.inner.get_object(tenant, uri, max_bytes)
    def head_object(self, tenant, uri):
        self.reads += 1
        return self.inner.head_object(tenant, uri)
class State:
    """What a test changes between runs: the handler and the authorized tenants. The consumer itself lives for the module."""
    handler = None
    authorized = (TENANT_A, TENANT_B)
def connect(db: dict, autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(host=db["host"], port=db["port"], dbname="autoreliance", user=SCHEMA, password=db["credentials"][SCHEMA],
                           autocommit=autocommit)
def q(db: dict, tenant: str, sql: str, params=()) -> list:
    with connect(db) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
            return conn.execute(sql, params).fetchall()
@pytest.fixture(scope="module")
def state():
    return State()
@pytest.fixture(scope="module")
def producer(kafka):
    p = Producer(producer_config(kafka, "document-consumer-test"))
    yield p
    p.flush(10)
@pytest.fixture(scope="module")
def consumer(migrated, kafka, producer, state):
    kafka_consumer = Consumer(consumer_config(kafka, GROUP, f"{GROUP}-test"))
    ic = InboxConsumer(lambda: connect(migrated), inbox_settings(max_attempts=3, backoff=0.01, dead_letter_timeout=10.0),
                       lambda: set(state.authorized), kafka_consumer, producer, lambda conn, e: state.handler(conn, e))
    ic.subscribe()
    yield ic
    kafka_consumer.close()
def adapter(garage, layouts: LayoutResolver, who: str = "data-readiness", endpoint: str | None = None) -> CountingProvider:
    return CountingProvider(StorageProvider(layouts, StorageSettings(endpoint or garage.url, "garage", True), lambda tenant: garage.keys[who],
                                            process_id="data-readiness/storage-adapter"))
def layouts_of(entries: dict | None = None) -> LayoutResolver:
    entries = entries or {}
    return LayoutResolver(ENV, [TENANT_A, TENANT_B], lambda tenant: (entries.get(tenant), 1 if tenant in entries else None))
def install(state, garage, layouts=None, resolver=None, who="data-readiness", endpoint=None):
    layouts = layouts or layouts_of()
    provider = adapter(garage, layouts, who, endpoint)
    state.handler = DocumentTextHandler(layouts, provider, resolver or EntityResolver(Keys()))
    return provider
# ------------------------------------------------------------------------------------------------ events
def vehicle_text(vin: str | None = None) -> str:
    return (f"FICTIONAL service bulletin\n\nVIN: {vin or fictional_vin()}\nModel year: 2027\nTrim: FICTIONAL-TRIM\n"
            "Plant: FICTIONAL-PLANT\nBuild date: 2026-11-02\n\nEnd of the fictional bulletin\n")
def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
def make_event(tenant: str, text: str, *, garage=None, stored: bool = False, dedicated: bool = False, put: bool = True,
               doc: str | None = None, content_sha: str | None = None, **overrides) -> dict:
    doc, content_sha = doc or str(uuid.uuid4()), content_sha or secrets.token_hex(32)
    data = text.encode("utf-8")
    text_sha = hashlib.sha256(data).hexdigest()
    suffix = tenant if dedicated else None
    payload = {"canonicalDocumentId": doc, "contentSha256": content_sha, "mediaType": "application/pdf", "sizeBytes": 1234, "pageCount": 2,
               "textSha256": text_sha, "textSizeBytes": len(data), "extractorVersion": "fictional-extractor-1",
               "objectStoreUri": f"s3://{raw_bucket(suffix)}/{tenant}/raw/documents/{doc}/{content_sha}.pdf"}
    if stored:
        payload["textUri"] = f"s3://{text_bucket(suffix)}/{tenant}/text/documents/{doc}/{text_sha}.txt"
        if put:
            garage.client("writer").put_object(Bucket=text_bucket(suffix), Key=payload["textUri"].split("/", 3)[3], Body=data)
    else:
        payload["extractedText"] = text
    event = {"eventId": document_event_id(tenant, doc, content_sha), "eventType": "document.text.extracted", "version": 1,
             "tenantId": tenant, "occurredAt": now(), "sourceSystem": "FICTIONAL-DMS", "naturalKey": f"FICTIONAL-DMS|DOC-{doc}",
             "contentHash": content_sha, "extractedAt": now(), "payload": payload}
    event.update(overrides)
    return event
def publish(producer, kafka_events, key_tenant: str | None = None):
    for event in kafka_events:
        errors = []
        key = f"{key_tenant or event['tenantId']}:{event['payload'].get('canonicalDocumentId', 'x')}"
        producer.produce(TOPIC, value=json.dumps(event).encode(), key=key.encode(), on_delivery=lambda err, _m: errors.append(err))
        producer.flush(30)
        assert errors == [None]
def run(consumer, producer, events, key_tenant: str | None = None, wait: float = 60.0) -> dict:
    """Publish the events, consume until every one has an outcome; the outcomes by event id (the last for a repeated id)."""
    publish(producer, events, key_tenant)
    out, deadline = [], time.monotonic() + wait
    while len(out) < len(events) and time.monotonic() < deadline:
        out += consumer.poll_once(0.5)
    assert len(out) == len(events), f"{len(out)} of {len(events)} outcomes: {out}"
    return {o.event_id: o for o in out}
def dead_letter(kafka, event_id: str, wait: float = 30.0) -> dict:
    c = Consumer({"bootstrap.servers": kafka, "group.id": f"dlt-reader-{uuid.uuid4()}", "auto.offset.reset": "earliest"})
    c.subscribe([DLT])
    deadline = time.monotonic() + wait
    try:
        while time.monotonic() < deadline:
            m = c.poll(0.5)
            if m is not None and m.error() is None:
                record = json.loads(m.value())
                if record["originalEventId"] == event_id:
                    return record
    finally:
        c.close()
    raise AssertionError(f"no dead letter for event {event_id}")
def audits(db, tenant, event_id) -> list[dict]:
    rows = q(db, tenant, f"SELECT payload FROM {SCHEMA}.outbox WHERE event_type = 'audit.event.recorded' "
                         "AND payload->'payload'->>'resourceId' = %s", (event_id,))
    return [r[0]["payload"] for r in rows]
def counts(db, tenant) -> dict:
    one = lambda sql: q(db, tenant, sql)[0][0]  # noqa: E731
    return {"documents": one(f"SELECT count(*) FROM {SCHEMA}.document_extraction"),
            "vehicles": one(f"SELECT count(*) FROM {SCHEMA}.canonical_vehicle"),
            "events": one(f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = 'vehicle.identity.resolved'"),
            "inbox": one(f"SELECT count(*) FROM {SCHEMA}.inbox_event")}
def delta(before: dict, after: dict) -> dict:
    return {k: after[k] - before[k] for k in before}
# ------------------------------------------------------------------------------------------------ the valid paths
def test_an_inline_text_event_writes_the_document_and_the_canonical_vehicle_and_its_event(migrated, garage, state, consumer, producer):
    provider = install(state, garage)
    before = counts(migrated, TENANT_A)
    event = make_event(TENANT_A, vehicle_text())
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts) == (Kind.PROCESSED, 1)
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 1, "vehicles": 1, "events": 1, "inbox": 1}
    [row] = q(migrated, TENANT_A, f"SELECT extracted_text, text_uri, object_store_uri, content_sha256, text_sha256, source_event_id::text "
                                   f"FROM {SCHEMA}.document_extraction WHERE canonical_document_id = %s", (event["payload"]["canonicalDocumentId"],))
    payload = event["payload"]
    assert row == (payload["extractedText"], None, payload["objectStoreUri"], payload["contentSha256"], payload["textSha256"], event["eventId"])
    assert provider.reads == 0, "an inline event reads nothing from the store"
def test_a_text_uri_event_reads_the_text_object_and_stores_only_the_uri(migrated, garage, state, consumer, producer):
    provider = install(state, garage)
    before = counts(migrated, TENANT_A)
    event = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.PROCESSED
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 1, "vehicles": 1, "events": 1, "inbox": 1}
    [row] = q(migrated, TENANT_A, f"SELECT extracted_text, text_uri FROM {SCHEMA}.document_extraction WHERE canonical_document_id = %s",
              (event["payload"]["canonicalDocumentId"],))
    assert row == (None, event["payload"]["textUri"]) and provider.reads == 1
def test_a_dedicated_tenant_reads_from_its_own_bucket(migrated, garage, state, consumer, producer):
    provider = install(state, garage, layouts_of({TENANT_B: DEDICATED_B}))
    before = counts(migrated, TENANT_B)
    event = make_event(TENANT_B, vehicle_text(), garage=garage, stored=True, dedicated=True)
    assert f"autoreliance-text-{ENV}-{TENANT_B}/" in event["payload"]["textUri"]
    assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.PROCESSED
    assert delta(before, counts(migrated, TENANT_B)) == {"documents": 1, "vehicles": 1, "events": 1, "inbox": 1} and provider.reads == 1
def test_an_event_of_a_dedicated_tenant_that_names_the_shared_text_bucket_is_dead_lettered_with_no_request(migrated, kafka, garage, state, consumer,
                                                                                                         producer):
    # Task 7.12c (cross-context): data-readiness resolves the dedicated tenant's bucket from the same entry as legacy-integration
    # (libs/test-vectors/storage-layout.json); an event that names the shared text bucket for that tenant goes to the DLT before any
    # request, with an audit event, and nothing is written.
    provider = install(state, garage, layouts_of({TENANT_B: DEDICATED_B}))
    before = counts(migrated, TENANT_B)
    event = make_event(TENANT_B, vehicle_text(), garage=garage, stored=True, dedicated=True)
    shared_uri = event["payload"]["textUri"].replace(f"s3://{text_bucket(TENANT_B)}/", f"s3://{text_bucket()}/", 1)
    assert shared_uri != event["payload"]["textUri"]
    garage.client("writer").put_object(Bucket=text_bucket(), Key=shared_uri.split("/", 3)[3], Body=vehicle_text().encode())
    event["payload"]["textUri"] = shared_uri
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 1, FailureKind.TENANT_MISMATCH)
    assert provider.reads == 0, "refused before any request"
    assert dead_letter(kafka, event["eventId"])["failureReason"] == "bucket-not-tenants"
    [audit] = audits(migrated, TENANT_B, event["eventId"])
    assert (audit["action"], audit["result"]) == ("storage.tenant-mismatch", "denied")
    assert delta(before, counts(migrated, TENANT_B)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
def test_text_without_labelled_blocks_stores_only_the_document_row(migrated, garage, state, consumer, producer):
    install(state, garage)
    before = counts(migrated, TENANT_A)
    event = make_event(TENANT_A, "FICTIONAL prose with no labelled field blocks.\nNote: nothing to resolve\n")
    assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.PROCESSED
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 1, "vehicles": 0, "events": 0, "inbox": 1}
def test_a_rejected_block_does_not_fail_the_event_and_the_valid_block_is_kept(migrated, garage, state, consumer, producer):
    install(state, garage)
    before = counts(migrated, TENANT_A)
    text = "VIN: TOO-SHORT\nModel year: 2027\nTrim: T\nPlant: P\nBuild date: 2026-11-02\n\n" + vehicle_text()
    event = make_event(TENANT_A, text)
    assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.PROCESSED
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 1, "vehicles": 1, "events": 1, "inbox": 1}
# ------------------------------------------------------------------------------------------------ duplicates
def test_a_redelivered_event_changes_nothing(migrated, garage, state, consumer, producer):
    install(state, garage)
    event = make_event(TENANT_A, vehicle_text())
    assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.PROCESSED
    before = counts(migrated, TENANT_A)
    assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.DUPLICATE
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
def test_a_second_event_for_the_same_document_and_content_is_the_same_event_and_changes_nothing(migrated, garage, state, consumer, producer):
    """The schema makes eventId the UUIDv5 of (tenant, document, content), so such an event is an inbox duplicate."""
    provider = install(state, garage)
    first = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    assert run(consumer, producer, [first])[first["eventId"]].kind is Kind.PROCESSED
    reads, before = provider.reads, counts(migrated, TENANT_A)
    second = {**first, "occurredAt": now(), "extractedAt": now(), "payload": {**first["payload"], "extractorVersion": "fictional-extractor-2"}}
    assert second["eventId"] == first["eventId"]
    assert run(consumer, producer, [second])[second["eventId"]].kind is Kind.DUPLICATE
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
    assert provider.reads == reads, "the store is not read again"
def test_the_handler_itself_skips_a_document_it_already_holds_without_reading_the_store(migrated, garage, state):
    """A different event id for a held (tenant, document, content), which the schema forbids, still changes nothing."""
    provider = install(state, garage)
    first = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    with connect(migrated) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (TENANT_A,))
            state.handler(conn, inbound(first, first["eventId"]))
    reads, before = provider.reads, counts(migrated, TENANT_A)
    with connect(migrated) as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (TENANT_A,))
            state.handler(conn, inbound(first, str(uuid.uuid4())))
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0} and provider.reads == reads == 1
def inbound(event: dict, event_id: str) -> InboundEvent:
    return InboundEvent(event, event_id, event["tenantId"], event["eventType"], 1, TOPIC, 0, 0, None,
                        TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"))
# ------------------------------------------------------------------------------------------------ dead letters
def test_a_schema_invalid_event_goes_to_the_dead_letter_topic_with_the_reason(migrated, kafka, garage, state, consumer, producer):
    install(state, garage)
    event = make_event(TENANT_A, vehicle_text())
    del event["payload"]["textSha256"]
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.SCHEMA_INVALID)
    assert dead_letter(kafka, event["eventId"])["failureKind"] == "schema-invalid"
def test_an_unsupported_version_goes_to_the_dead_letter_topic(migrated, kafka, garage, state, consumer, producer):
    install(state, garage)
    event = make_event(TENANT_A, vehicle_text(), version=2)
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.UNSUPPORTED_VERSION)
    assert dead_letter(kafka, event["eventId"])["failureKind"] == "unsupported-version"
def test_a_missing_text_object_is_retried_then_dead_lettered_with_its_reason(migrated, kafka, garage, state, consumer, producer):
    provider = install(state, garage)
    before = counts(migrated, TENANT_A)
    event = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True, put=False)
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 3, FailureKind.UNKNOWN_REFERENCE)
    record = dead_letter(kafka, event["eventId"])
    assert (record["failureReason"], record["attempts"]) == ("text-object-missing", 3) and provider.reads == 3
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
@pytest.mark.parametrize("break_it,reason", [("hash", "text-sha256-mismatch"), ("size", "text-size-mismatch")])
def test_a_text_that_does_not_match_its_hash_or_size_is_dead_lettered_at_once(migrated, kafka, garage, state, consumer, producer,
                                                                             break_it, reason):
    provider = install(state, garage)
    before = counts(migrated, TENANT_A)
    event = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    key = event["payload"]["textUri"].split("/", 3)[3]
    if break_it == "hash":  # the object is not the text the event describes (same size)
        garage.client("writer").put_object(Bucket=text_bucket(), Key=key, Body=vehicle_text().encode())
    else:  # the declared size is wrong for the bytes whose hash is right
        event["payload"]["textSizeBytes"] += 1
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts) == (Kind.DEAD_LETTERED, 1) and provider.reads == 1
    assert dead_letter(kafka, event["eventId"])["failureReason"] == reason
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
def test_an_inline_text_that_does_not_match_its_hash_is_dead_lettered_at_once(migrated, kafka, garage, state, consumer, producer):
    install(state, garage)
    event = make_event(TENANT_A, vehicle_text())
    event["payload"]["extractedText"] += "tampered"
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts) == (Kind.DEAD_LETTERED, 1)
    assert dead_letter(kafka, event["eventId"])["failureReason"] in ("text-sha256-mismatch", "text-size-mismatch")
def test_an_unreachable_store_is_retried_then_dead_lettered(migrated, kafka, garage, state, consumer, producer):
    provider = install(state, garage, endpoint="http://127.0.0.1:9")
    event = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts) == (Kind.DEAD_LETTERED, 3) and provider.reads == 3
    assert dead_letter(kafka, event["eventId"])["failureReason"] == "storage-unavailable"
def test_an_access_denied_answer_is_retried_then_dead_lettered_with_an_audit_event(migrated, kafka, garage, state, consumer, producer):
    provider = install(state, garage, who="no-grants")
    event = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts) == (Kind.DEAD_LETTERED, 3) and provider.reads == 3
    assert dead_letter(kafka, event["eventId"])["failureReason"] == "storage-access-denied"
    [audit] = audits(migrated, TENANT_A, event["eventId"])
    assert (audit["action"], audit["result"], audit["sourceContext"]) == ("storage.access-denied", "denied", "data-readiness")
    assert "secret" not in json.dumps(audit).lower()
# ------------------------------------------------------------------------------------------------ rollback
class FailsOnTheSecondBlock:
    def __init__(self, inner):
        self.inner, self.calls = inner, 0
    def resolve(self, *args, **kwargs):
        self.calls += 1
        if self.calls % 2 == 0:
            raise RuntimeError("simulated failure after the first block resolved")
        return self.inner.resolve(*args, **kwargs)
def test_a_failure_in_the_middle_leaves_no_partial_state(migrated, kafka, garage, state, consumer, producer):
    resolver = FailsOnTheSecondBlock(EntityResolver(Keys()))
    install(state, garage, resolver=resolver)
    before = counts(migrated, TENANT_A)
    event = make_event(TENANT_A, vehicle_text() + "\n" + vehicle_text())
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 3, FailureKind.PROCESSING_FAILED)
    assert resolver.calls == 6, "each attempt resolved the first block and failed on the second"
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
    assert dead_letter(kafka, event["eventId"])["failureKind"] == "processing-failed"
# ------------------------------------------------------------------------------------------------ tenants
def test_each_tenant_sees_only_its_own_documents_and_canonical_rows(migrated, garage, state, consumer, producer):
    install(state, garage)
    a, b = make_event(TENANT_A, vehicle_text()), make_event(TENANT_B, vehicle_text())
    for tenant, event in ((TENANT_A, a), (TENANT_B, b)):
        assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.PROCESSED
    seen = lambda tenant: {r[0] for r in q(migrated, tenant, f"SELECT canonical_document_id::text FROM {SCHEMA}.document_extraction")}  # noqa: E731
    assert a["payload"]["canonicalDocumentId"] in seen(TENANT_A) and a["payload"]["canonicalDocumentId"] not in seen(TENANT_B)
    assert b["payload"]["canonicalDocumentId"] in seen(TENANT_B) and b["payload"]["canonicalDocumentId"] not in seen(TENANT_A)
def test_an_event_for_a_tenant_that_is_not_authorized_is_dead_lettered_before_the_handler(migrated, kafka, garage, state, consumer, producer):
    provider = install(state, garage)
    state.authorized = (TENANT_B,)
    try:
        event = make_event(TENANT_A, vehicle_text())
        outcome = run(consumer, producer, [event])[event["eventId"]]
    finally:
        state.authorized = (TENANT_A, TENANT_B)
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.TENANT_MISMATCH) and provider.reads == 0
    assert dead_letter(kafka, event["eventId"])["failureKind"] == "tenant-mismatch"
def test_a_key_whose_tenant_differs_from_the_envelope_is_dead_lettered(migrated, kafka, garage, state, consumer, producer):
    install(state, garage)
    event = make_event(TENANT_A, vehicle_text())
    outcome = run(consumer, producer, [event], key_tenant=TENANT_B)[event["eventId"]]
    assert (outcome.kind, outcome.failure_kind) == (Kind.DEAD_LETTERED, FailureKind.TENANT_MISMATCH)
def foreign_text_uri(event: dict, tenant: str, bucket: str) -> str:
    payload = event["payload"]
    return f"s3://{bucket}/{tenant}/text/documents/{payload['canonicalDocumentId']}/{payload['textSha256']}.txt"
@pytest.mark.parametrize("case", ["other-tenants-key", "other-tenants-bucket", "raw-uri-bucket", "raw-uri-key"])
def test_a_uri_outside_the_tenants_layout_is_dead_lettered_at_once_with_an_audit_event_and_no_request(
        migrated, kafka, garage, state, consumer, producer, case):
    provider = install(state, garage)
    before = counts(migrated, TENANT_A)
    event = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    payload = event["payload"]
    if case == "other-tenants-key":  # tenant B's prefix in the shared text bucket, which Garage itself would serve
        garage.client("writer").put_object(Bucket=text_bucket(), Key=foreign_text_uri(event, TENANT_B, text_bucket()).split("/", 3)[3], Body=b"x")
        payload["textUri"] = foreign_text_uri(event, TENANT_B, text_bucket())
    elif case == "other-tenants-bucket":
        payload["textUri"] = foreign_text_uri(event, TENANT_A, text_bucket(TENANT_B))
    elif case == "raw-uri-bucket":
        payload["objectStoreUri"] = payload["objectStoreUri"].replace(raw_bucket(), raw_bucket(TENANT_B), 1)
    else:
        payload["objectStoreUri"] = payload["objectStoreUri"].replace(f"/{TENANT_A}/raw/", f"/{TENANT_B}/raw/", 1)
    outcome = run(consumer, producer, [event])[event["eventId"]]
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 1, FailureKind.TENANT_MISMATCH)
    assert provider.reads == 0, "refused before any request"
    assert dead_letter(kafka, event["eventId"])["failureReason"] in ("bucket-not-tenants", "key-not-tenants")
    [audit] = audits(migrated, TENANT_A, event["eventId"])
    assert (audit["action"], audit["result"]) == ("storage.tenant-mismatch", "denied")
    assert delta(before, counts(migrated, TENANT_A)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
# ------------------------------------------------------------------------------------------------ the layout rules at the consumer
def test_a_tenant_made_dedicated_while_its_rows_use_the_shared_layout_is_refused_with_an_audit_event(migrated, kafka, garage, state, consumer, producer):
    install(state, garage)  # tenant B, shared: the first document is stored with the shared layout
    first = make_event(TENANT_B, vehicle_text())
    assert run(consumer, producer, [first])[first["eventId"]].kind is Kind.PROCESSED
    provider = install(state, garage, layouts_of({TENANT_B: DEDICATED_B}))  # the layout entry was changed and the consumer restarted
    before = counts(migrated, TENANT_B)
    second = make_event(TENANT_B, vehicle_text(), garage=garage, stored=True, dedicated=True)
    outcome = run(consumer, producer, [second])[second["eventId"]]
    assert (outcome.kind, outcome.attempts, outcome.failure_kind) == (Kind.DEAD_LETTERED, 1, FailureKind.TENANT_MISMATCH)
    assert dead_letter(kafka, second["eventId"])["failureReason"] == "layout-change-with-stored-objects" and provider.reads == 0
    [audit] = audits(migrated, TENANT_B, second["eventId"])
    assert (audit["action"], audit["result"]) == ("storage.layout-refused", "denied")
    assert delta(before, counts(migrated, TENANT_B)) == {"documents": 0, "vehicles": 0, "events": 0, "inbox": 0}
def test_a_dedicated_entry_without_its_approval_stops_the_consumer_before_it_starts():
    # Task 7.12: an invalid entry fails the resolver, so the consumer never starts; nothing is refused per tenant at run time.
    broken = {k: v for k, v in DEDICATED_B.items() if k != "storage.layout.approval-ref"}
    with pytest.raises(LayoutConfigurationError):
        layouts_of({TENANT_B: broken})
def test_an_event_of_a_tenant_the_adapter_did_not_load_is_refused_and_the_other_is_served(migrated, kafka, garage, state, consumer, producer):
    provider = install(state, garage, LayoutResolver(ENV, [TENANT_A], lambda tenant: (None, None)))
    refused, served = make_event(TENANT_B, vehicle_text()), make_event(TENANT_A, vehicle_text())
    outcomes = run(consumer, producer, [refused, served])
    assert outcomes[refused["eventId"]].failure_kind is FailureKind.TENANT_MISMATCH and outcomes[served["eventId"]].kind is Kind.PROCESSED
    assert dead_letter(kafka, refused["eventId"])["failureReason"] == "layout-unknown-tenant" and provider.reads == 0
    assert [a["action"] for a in audits(migrated, TENANT_B, refused["eventId"])] == ["storage.layout-refused"]
def test_the_audit_event_of_a_refusal_is_not_repeated_when_the_record_is_handled_again(migrated, kafka, garage, state, consumer, producer):
    install(state, garage, LayoutResolver(ENV, [TENANT_A], lambda tenant: (None, None)))
    event = make_event(TENANT_B, vehicle_text())
    run(consumer, producer, [event])
    dl = dead_letter(kafka, event["eventId"])
    message = type("M", (), {"topic": lambda s: dl["originalTopic"], "partition": lambda s: dl["originalPartition"],
                             "offset": lambda s: dl["originalOffset"], "key": lambda s: dl["originalKey"].encode(),
                             "value": lambda s: dl["originalValue"].encode(), "headers": lambda s: []})()
    consumer.process(message)  # the same record position again, as after a crash before the offset commit
    assert len(audits(migrated, TENANT_B, event["eventId"])) == 1
# ------------------------------------------------------------------------------------------------ store-level checks (raw client)
def test_the_data_readiness_key_gets_403_on_the_raw_bucket_and_on_any_write_to_the_text_bucket(garage):
    # Every denied call has a client of its own: Garage answers a denied PutObject with 403 before it has read the body and keeps the
    # connection, so under load the next request on that connection is corrupted ("Bad request: Unknown method"). Reproduced against
    # the pinned image with the container limited to 0.2 CPU (open item, 2026-12-16).
    garage.client("writer").put_object(Bucket=raw_bucket(), Key=f"{TENANT_A}/raw/documents/x/{'0' * 64}.pdf", Body=b"%PDF-fictional")
    checks = [lambda: garage.client("data-readiness").get_object(Bucket=raw_bucket(), Key=f"{TENANT_A}/raw/documents/x/{'0' * 64}.pdf"),
              lambda: garage.client("data-readiness").list_objects_v2(Bucket=raw_bucket()),
              lambda: garage.client("data-readiness").head_object(Bucket=raw_bucket(), Key=f"{TENANT_A}/raw/documents/x/{'0' * 64}.pdf"),
              lambda: garage.client("data-readiness").put_object(Bucket=text_bucket(), Key=f"{TENANT_A}/text/documents/x/{'1' * 64}.txt",
                                                                 Body=b"x"),
              lambda: garage.client("data-readiness").delete_object(Bucket=text_bucket(), Key=f"{TENANT_A}/text/documents/x/{'1' * 64}.txt")]
    for check in checks:
        with pytest.raises(ClientError) as denied:
            check()
        assert denied.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403
def test_garage_cannot_scope_a_key_to_a_prefix_so_only_the_adapter_separates_tenants_in_dev(garage):
    """The documented dev limitation (ADR-020): the data-readiness key can read another tenant's text object in the shared bucket.
    Production backends deny it by prefix policy; the adapter's check (above) is the barrier here."""
    key = f"{TENANT_B}/text/documents/x/{'2' * 64}.txt"
    garage.client("writer").put_object(Bucket=text_bucket(), Key=key, Body=b"fictional")
    assert garage.client("data-readiness").get_object(Bucket=text_bucket(), Key=key)["Body"].read() == b"fictional"
# ------------------------------------------------------------------------------------------------ independence
def test_the_handler_modules_import_no_http_client_and_name_no_legacy_integration_resource():
    app = SERVICE / "app" / "data_readiness"
    for name in ("document_consumer.py", "storage.py", "document_text.py"):
        tree = ast.parse((app / name).read_text(encoding="utf-8"))
        imported = {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
        imported |= {n.module.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module and n.level == 0}
        assert not imported & {"requests", "httpx", "urllib", "urllib3", "http", "socket", "aiohttp"}, (name, imported)
        docstring = ast.get_docstring(tree)
        strings = [n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str) and n.value != docstring]
        assert not [s for s in strings if re.search(r"legacy[-_]integration", s)], name
def test_the_consumer_reaches_only_the_object_store_over_python_sockets_and_cannot_read_the_legacy_integration_schema(
        migrated, garage, state, consumer, producer, monkeypatch):
    install(state, garage)
    host, port = garage.url.removeprefix("http://").split(":")
    reached = []
    real_connect = socket.socket.connect
    def guarded(self, address):
        reached.append(address)
        assert address[1] == int(port), f"a Python socket went to {address}"
        return real_connect(self, address)
    monkeypatch.setattr(socket.socket, "connect", guarded)
    event = make_event(TENANT_A, vehicle_text(), garage=garage, stored=True)
    assert run(consumer, producer, [event])[event["eventId"]].kind is Kind.PROCESSED
    monkeypatch.undo()
    assert reached and all(a[1] == int(port) for a in reached), reached
    with connect(migrated, autocommit=True) as conn:
        assert conn.execute("SELECT has_schema_privilege('data_readiness', 'legacy_integration', 'USAGE')").fetchone()[0] is False
