"""Task 1.5: Alembic applies the data-readiness migrations to an empty PostgreSQL as the data_readiness role.

Starts the PostgreSQL image pinned in platform/docker-compose.yml with Testcontainers, runs the same bootstrap as
compose (platform/postgres/bootstrap/bootstrap.sql), runs `alembic upgrade head`, and checks the tables, forced
row-level security, ownership, and the version table location. Needs Docker; nothing is skipped.
"""
from __future__ import annotations

import os
import re
import secrets
import time
from pathlib import Path

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from testcontainers.core.container import DockerContainer

SERVICE = Path(__file__).resolve().parents[1]
REPO = SERVICE.parents[1]
PLATFORM = REPO / "platform"
LOGIN_ROLES = ("data_readiness", "legacy_integration", "integration", "configuration", "release", "audit", "audit_app",
               "data_readiness_relay", "legacy_integration_relay", "integration_relay", "configuration_relay", "release_relay")
SCHEMA = "data_readiness"
BASELINE_TABLES = {"outbox", "inbox_event"}
# Task 6.1: the domain tables of design "Data Models".
DOMAIN_TABLES = {"canonical_vehicle", "canonical_component_instance", "canonical_software_artifact", "canonical_configuration_snapshot",
                 "raw_record", "normalized_record", "dead_letter_ingestion", "document_extraction", "source_record_state"}
# Task 6.2: the Entity_Resolver tables.
IDENTITY_TABLES = {"identity_alias", "identity_resolution_issue"}
# Task 6.7a: the Ingestion_Pipeline tables.
INGESTION_TABLES = {"ingestion", "data_lineage"}
# Task 6.10: the CAN log tables.
CAN_TABLES = {"can_log", "decoded_signal"}
ALL_TABLES = BASELINE_TABLES | DOMAIN_TABLES | IDENTITY_TABLES | INGESTION_TABLES | CAN_TABLES
HEAD = "0009_payload_text"
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"


def compose_postgres_image() -> str:
    compose = (PLATFORM / "docker-compose.yml").read_text(encoding="utf-8")
    m = re.search(r"(?m)^  postgres:\s*\n\s+image:\s*(\S+)", compose)
    assert m, "no postgres image in platform/docker-compose.yml"
    return m.group(1)


@pytest.fixture(scope="module")
def database():
    credentials = {role: secrets.token_hex(16) for role in LOGIN_ROLES}
    superuser_credential = secrets.token_hex(16)
    container = (
        DockerContainer(compose_postgres_image())
        .with_env("POSTGRES_DB", "autoreliance")
        .with_env("POSTGRES_USER", "postgres")
        .with_env("POSTGRES_PASSWORD", superuser_credential)
        .with_volume_mapping(str(PLATFORM / "postgres" / "bootstrap"), "/bootstrap", "ro")
        .with_exposed_ports(5432)
    )
    container.start()
    try:
        deadline = time.monotonic() + 120
        while container.exec(["pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]).exit_code != 0:
            assert time.monotonic() < deadline, "PostgreSQL did not become ready"
            time.sleep(1)
        cmd = ["psql", "-v", "ON_ERROR_STOP=1", "--no-psqlrc", "-q", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]
        for role, value in credentials.items():
            cmd += ["-v", f"{role}_password={value}"]
        cmd += ["-f", "/bootstrap/bootstrap.sql"]
        result = container.exec(cmd)
        assert result.exit_code == 0, result.output.decode(errors="replace")
        host, port = container.get_container_host_ip(), int(container.get_exposed_port(5432))
        yield {"host": host, "port": port, "credentials": credentials}
    finally:
        container.stop()


def alembic_upgrade(db: dict, role_credential: str) -> None:
    os.environ["DATA_READINESS_DB_URL"] = f"postgresql+psycopg://{db['host']}:{db['port']}/autoreliance"
    os.environ["DATA_READINESS_DB_PASSWORD"] = role_credential
    try:
        command.upgrade(Config(str(SERVICE / "alembic.ini")), "head")
    finally:
        os.environ.pop("DATA_READINESS_DB_URL", None)
        os.environ.pop("DATA_READINESS_DB_PASSWORD", None)


def scalar(conn: psycopg.Connection, sql: str):
    return conn.execute(sql).fetchone()[0]


def connect(db: dict, role: str) -> psycopg.Connection:
    return psycopg.connect(host=db["host"], port=db["port"], dbname="autoreliance", user=role,
                           password=db["credentials"][role], autocommit=True)


@pytest.fixture(scope="module")
def migrated(database):
    alembic_upgrade(database, database["credentials"][SCHEMA])
    return database


def test_alembic_applies_the_baseline_to_an_empty_database(migrated):
    with connect(migrated, SCHEMA) as conn:
        tables = {r[0] for r in conn.execute(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relkind = 'r'", (SCHEMA,))}
        assert tables == ALL_TABLES | {"alembic_version"}
        assert scalar(conn, f"SELECT version_num FROM {SCHEMA}.alembic_version") == HEAD


def test_version_table_is_only_in_the_context_schema(migrated):
    with connect(migrated, SCHEMA) as conn:
        schemas = {r[0] for r in conn.execute(
            "SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relname = 'alembic_version'")}
        assert schemas == {SCHEMA}


def test_baseline_tables_have_forced_rls_and_are_owned_by_the_role(migrated):
    with connect(migrated, SCHEMA) as conn:
        for table in sorted(ALL_TABLES):
            row = conn.execute(
                "SELECT c.relrowsecurity, c.relforcerowsecurity, pg_get_userbyid(c.relowner), "
                "(SELECT count(*) FROM pg_policies p WHERE p.schemaname = n.nspname AND p.tablename = c.relname "
                " AND p.policyname = 'tenant_isolation'), "
                "(SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = 'tenant_id') "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relname = %s",
                (SCHEMA, table)).fetchone()
            assert row == (True, True, SCHEMA, 1, "uuid"), (table, row)
            assert scalar(conn, f"SELECT count(*) FROM {SCHEMA}.{table}") == 0, "zero rows without a tenant"


def test_outbox_relay_columns_and_relay_role_access(migrated):
    # Task 4.2: the publish columns, and the relay role reads every tenant's outbox row and nothing else.
    with connect(migrated, SCHEMA) as conn:
        cols = {r[0] for r in conn.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = %s "
                                           "AND table_name = 'outbox'", (SCHEMA,))}
        assert {"topic", "partition_key", "headers", "attempts", "last_error", "published_at"} <= cols
        conn.execute("SELECT set_config('app.tenant_id', %s, false)", ("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",))
        conn.execute("INSERT INTO data_readiness.outbox (id, tenant_id, aggregate_id, event_type, topic, partition_key, payload) "
                     "VALUES (gen_random_uuid(), %s, 'x', 'vehicle.identity.resolved', 'vehicle.identity.resolved', 'k', '{}')",
                     ("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",))
    with connect(migrated, "data_readiness_relay") as relay:
        assert scalar(relay, "SELECT count(*) FROM data_readiness.outbox") >= 1
        relay.execute("UPDATE data_readiness.outbox SET published_at = now()")
        for sql in ("SELECT count(*) FROM data_readiness.inbox_event", "UPDATE data_readiness.outbox SET payload = '{}'",
                    "DELETE FROM data_readiness.outbox"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                relay.execute(sql)


def test_inbox_key_is_consumer_group_tenant_and_event(migrated):
    # Task 4.3: dedupe on (eventId, tenantId) per consumer group.
    tenant_a, tenant_b = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
    with connect(migrated, SCHEMA) as conn:
        key = [r[0] for r in conn.execute(
            "SELECT a.attname FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
            "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum "
            "WHERE n.nspname = %s AND c.relname = 'inbox_event' AND i.indisprimary ORDER BY k.ord", (SCHEMA,))]
        assert key == ["consumer_group", "tenant_id", "event_id"]
        event_id = "11111111-2222-4333-8444-555555555555"
        for tenant, group in ((tenant_a, "data-readiness.a"), (tenant_a, "data-readiness.b"), (tenant_b, "data-readiness.a")):
            conn.execute("SELECT set_config('app.tenant_id', %s, false)", (tenant,))
            conn.execute("INSERT INTO data_readiness.inbox_event (event_id, tenant_id, consumer_group) VALUES (%s, %s, %s)",
                         (event_id, tenant, group))
        conn.execute("SELECT set_config('app.tenant_id', %s, false)", (tenant_a,))
        with pytest.raises(psycopg.errors.UniqueViolation):
            conn.execute("INSERT INTO data_readiness.inbox_event (event_id, tenant_id, consumer_group) VALUES (%s, %s, %s)",
                         (event_id, tenant_a, "data-readiness.a"))


def test_upgrade_again_is_a_no_op(migrated):
    alembic_upgrade(migrated, migrated["credentials"][SCHEMA])
    with connect(migrated, SCHEMA) as conn:
        assert scalar(conn, f"SELECT count(*) FROM {SCHEMA}.alembic_version") == 1


def test_another_context_role_cannot_run_the_data_readiness_migrations(migrated):
    # The URL never names the role; env.py always connects as data_readiness, so another role's credential fails.
    with pytest.raises(Exception):
        alembic_upgrade(migrated, migrated["credentials"]["legacy_integration"])


def test_a_url_with_credentials_is_refused(migrated, monkeypatch):
    monkeypatch.setenv("DATA_READINESS_DB_URL", f"postgresql+psycopg://legacy_integration@{migrated['host']}:{migrated['port']}/autoreliance")
    monkeypatch.setenv("DATA_READINESS_DB_PASSWORD", migrated["credentials"]["legacy_integration"])
    with pytest.raises(RuntimeError, match="must not carry credentials"):
        command.upgrade(Config(str(SERVICE / "alembic.ini")), "head")


# ---------------------------------------------------------------------- task 6.1: row-level security per table

H = "a" * 64


def sample_rows(tenant: str) -> list[tuple[str, str, tuple]]:
    """One fictional row per table for the tenant, in foreign-key order: (table, INSERT, params)."""
    import json
    import uuid

    vehicle, raw, ingestion, normalized, can_log = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())

    def h(seed: str) -> str:
        import hashlib
        return hashlib.sha256(f"{tenant}|{seed}|{uuid.uuid4()}".encode()).hexdigest()

    s = SCHEMA
    return [
        ("canonical_vehicle", f"INSERT INTO {s}.canonical_vehicle (canonical_id, tenant_id, source_identifier_hash, vin_hash, model_year, trim) "
                              "VALUES (%s, %s, %s, %s, 2027, 'FICTIONAL-TRIM')", (vehicle, tenant, h("v"), h("vin"))),
        ("canonical_component_instance", f"INSERT INTO {s}.canonical_component_instance (canonical_id, tenant_id, source_identifier_hash, "
                                         "part_number, supplier_batch) VALUES (%s, %s, %s, 'FICTIONAL-PN', 'FICTIONAL-BATCH')",
         (str(uuid.uuid4()), tenant, h("c"))),
        ("canonical_software_artifact", f"INSERT INTO {s}.canonical_software_artifact (canonical_id, tenant_id, source_identifier_hash, ecu, "
                                        "firmware_version, calibration_id) VALUES (%s, %s, %s, 'FICTIONAL-ECU', '1.0.0', 'CAL-1')",
         (str(uuid.uuid4()), tenant, h("s"))),
        ("canonical_configuration_snapshot", f"INSERT INTO {s}.canonical_configuration_snapshot (canonical_id, tenant_id, source_identifier_hash, "
                                             "vehicle_id, ecu_set, firmware_set, region) VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, 'FICTIONAL-EU')",
         (str(uuid.uuid4()), tenant, h("cs"), vehicle, json.dumps(["ECU-1"]), json.dumps(["1.0.0"]))),
        ("ingestion", f"INSERT INTO {s}.ingestion (id, tenant_id, source_type, source_system, received) "
                      "VALUES (%s, %s, 'erp', 'FICTIONAL-ERP', 2)", (ingestion, tenant)),
        ("raw_record", f"INSERT INTO {s}.raw_record (id, tenant_id, source_system, payload, ingestion_id, record_index, content_hash) "
                       "VALUES (%s, %s, 'FICTIONAL-ERP', %s, %s, 0, %s)", (raw, tenant, '{"fictional": true}', ingestion, h("raw"))),
        ("normalized_record", f"INSERT INTO {s}.normalized_record (id, tenant_id, raw_record_id, source_system, entity_type, natural_key_hash, "
                              "content_hash, outcome) VALUES (%s, %s, %s, 'FICTIONAL-ERP', 'vehicle', %s, %s, 'ambiguous')",
         (normalized, tenant, raw, h("nk"), h("raw"))),
        ("can_log", f"INSERT INTO {s}.can_log (id, tenant_id, ingestion_id, source_system, mdf_sha256, dbc_sha256, mdf_size, dbc_size, frame_count, "
                    "decoded_frame_count, signal_sample_count) VALUES (%s, %s, %s, 'FICTIONAL-ERP', %s, %s, 100, 10, 3, 3, 1)",
         (can_log, tenant, ingestion, h("mdf"), h("dbc"))),
        ("decoded_signal", f"INSERT INTO {s}.decoded_signal (can_log_id, tenant_id, sample_index, channel, time_offset, message, signal, value) "
                           "VALUES (%s, %s, 0, 0, 0.5, 'FictEngine', 'EngineSpeed', 800.0)", (can_log, tenant)),
        ("data_lineage", f"INSERT INTO {s}.data_lineage (raw_record_id, tenant_id, normalized_record_id, source_system) "
                         "VALUES (%s, %s, %s, 'FICTIONAL-ERP')", (raw, tenant, normalized)),
        ("dead_letter_ingestion", f"INSERT INTO {s}.dead_letter_ingestion (id, tenant_id, source_system, payload, errors, ingestion_id, "
                                  "record_index) VALUES (%s, %s, 'FICTIONAL-ERP', %s, '[\"fictional error\"]'::jsonb, %s, 1)",
         (str(uuid.uuid4()), tenant, b"bad", ingestion)),
        ("document_extraction", f"INSERT INTO {s}.document_extraction (id, tenant_id, canonical_document_id, object_store_uri, content_sha256, "
                                "extracted_text, text_sha256, source_event_id) VALUES (%s, %s, %s, %s, %s, 'fictional text', %s, %s)",
         (str(uuid.uuid4()), tenant, str(uuid.uuid4()), f"s3://autoreliance-raw-dev/{tenant}/raw/fictional.pdf", h("pdf"), h("txt"),
          str(uuid.uuid4()))),
        ("source_record_state", f"INSERT INTO {s}.source_record_state (tenant_id, topic, natural_key, source_record_version, extracted_at, "
                                "content_hash) VALUES (%s, 'erp.masterdata.changed', %s, 3, now(), %s)", (tenant, f"SAP-ERP-01|part|{uuid.uuid4()}", h("ch"))),
        ("outbox", f"INSERT INTO {s}.outbox (id, tenant_id, aggregate_id, event_type, topic, partition_key, payload) "
                   "VALUES (%s, %s, 'x', 'vehicle.identity.resolved', 'vehicle.identity.resolved', 'k', '{}')", (str(uuid.uuid4()), tenant)),
        ("inbox_event", f"INSERT INTO {s}.inbox_event (event_id, tenant_id, consumer_group) VALUES (%s, %s, 'data-readiness-document')",
         (str(uuid.uuid4()), tenant)),
        ("identity_alias", f"INSERT INTO {s}.identity_alias (canonical_id, tenant_id, entity_type, identifier_hash) VALUES (%s, %s, 'vehicle', %s)",
         (vehicle, tenant, h("alias"))),
        ("identity_resolution_issue", f"INSERT INTO {s}.identity_resolution_issue (id, tenant_id, entity_type, status, reason, source_system) "
                                      "VALUES (%s, %s, 'vehicle', 'rejected', 'missing-identifier:vin', 'FICTIONAL-ERP')", (str(uuid.uuid4()), tenant)),
    ]


def in_tenant(db, tenant):
    conn = psycopg.connect(host=db["host"], port=db["port"], dbname="autoreliance", user=SCHEMA, password=db["credentials"][SCHEMA])
    conn.execute("SELECT set_config('app.tenant_id', %s, false)", (tenant,))
    return conn


def test_every_domain_table_is_tenant_isolated(migrated):
    rows = {t: sample_rows(t) for t in (TENANT_A, TENANT_B)}
    for tenant in (TENANT_A, TENANT_B):
        with in_tenant(migrated, tenant) as conn:
            for _table, sql, params in rows[tenant]:
                conn.execute(sql, params)
            conn.commit()
    assert {t for t, _, _ in rows[TENANT_A]} == ALL_TABLES
    for table in sorted(ALL_TABLES):
        with in_tenant(migrated, TENANT_A) as conn:
            seen = {str(r[0]) for r in conn.execute(f"SELECT DISTINCT tenant_id FROM {SCHEMA}.{table}")}
            assert seen == {TENANT_A}, (table, seen)
            assert scalar(conn, f"SELECT count(*) FROM {SCHEMA}.{table} WHERE tenant_id = '{TENANT_B}'") == 0, table
        with connect(migrated, SCHEMA) as conn:
            assert scalar(conn, f"SELECT count(*) FROM {SCHEMA}.{table}") == 0, f"{table}: no tenant returns nothing"
    # Tenant A cannot write a row of tenant B into any table.
    for table, sql, params in rows[TENANT_B]:
        if table in {"canonical_configuration_snapshot", "normalized_record"}:
            continue  # their parent rows are tenant B's, which tenant A cannot see; covered by the parent tables
        with in_tenant(migrated, TENANT_A) as conn:
            import uuid
            fresh = tuple(str(uuid.uuid4()) if i == 0 and table not in {"source_record_state"} else p for i, p in enumerate(params))
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(sql, fresh)


def test_document_extraction_holds_text_or_a_text_uri_and_no_pdf_bytes(migrated):
    with connect(migrated, SCHEMA) as conn:
        cols = {r[0]: r[1] for r in conn.execute(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = %s AND table_name = 'document_extraction'",
            (SCHEMA,))}
    assert "bytea" not in cols.values(), "no PDF bytes in PostgreSQL (ADR-012)"
    assert {"extracted_text", "text_uri", "text_sha256", "object_store_uri", "content_sha256"} <= set(cols)
    import uuid
    with in_tenant(migrated, TENANT_A) as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute("INSERT INTO data_readiness.document_extraction (id, tenant_id, canonical_document_id, object_store_uri, "
                         "content_sha256, text_sha256, source_event_id) VALUES (%s, %s, %s, 's3://x', %s, %s, %s)",
                         (str(uuid.uuid4()), TENANT_A, str(uuid.uuid4()), H, H, str(uuid.uuid4())))

def test_no_column_in_the_schema_is_bytea_and_no_large_object_is_used(migrated):
    with connect(migrated, SCHEMA) as conn:
        columns = conn.execute(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = %s AND "
            "(data_type = 'bytea' OR udt_name IN ('bytea', 'oid', 'lo'))", (SCHEMA,)).fetchall()
        large_objects = conn.execute("SELECT count(*) FROM pg_largeobject_metadata").fetchone()[0]
    assert columns == [], f"PostgreSQL holds no document bytes (ADR-012): {columns}"
    assert large_objects == 0