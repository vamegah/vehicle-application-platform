"""data-readiness domain tables (task 6.1; design "Data Models", decided by the user on 2026-12-02).

Canonical entities, raw and normalized records with lineage, the ingestion dead-letter table, document extraction
(extracted text or a text object URI, never PDF bytes), and the per-source-record ordering state. Every table carries
tenant_id and is tenant-scoped through the shared function of task 1.3 (forced row-level security). Runs as the
data_readiness role in its own schema. No raw VIN is stored: only vin_hash (SHA-256). Each canonical_* table carries
source_identifier_hash, unique per tenant, the deterministic upsert key of the Entity_Resolver (Req 1.5, task 6.2).
raw_record.payload_bytes and dead_letter_ingestion.payload_bytes hold the raw ERP, MES, or API record as received;
PDF bytes never reach PostgreSQL (ADR-012).

Revision ID: 0004_domain_tables
Revises: 0003_inbox_key
Create Date: 2026-12-02
"""
from __future__ import annotations

from alembic import op

revision = "0004_domain_tables"
down_revision = "0003_inbox_key"
branch_labels = None
depends_on = None

S = "data_readiness"
HEX64 = "~ '^[0-9a-f]{64}$'"
ENTITY_TYPES = "('vehicle', 'component-instance', 'software-artifact', 'configuration-snapshot')"
CANONICAL_COMMON = f"""
            canonical_id           uuid        PRIMARY KEY,
            tenant_id              uuid        NOT NULL,
            source_identifier_hash text        NOT NULL CHECK (source_identifier_hash {HEX64}),
            version                integer     NOT NULL DEFAULT 1 CHECK (version >= 1),
            created_at             timestamptz NOT NULL DEFAULT now(),
            updated_at             timestamptz NOT NULL DEFAULT now(),"""

TABLES = {
    "canonical_vehicle": f"""
        CREATE TABLE {S}.canonical_vehicle ({CANONICAL_COMMON}
            vin_hash               text        NOT NULL CHECK (vin_hash {HEX64}),
            model_year             integer,
            trim                   text,
            plant                  text,
            build_date             date,
            UNIQUE (tenant_id, source_identifier_hash),
            UNIQUE (tenant_id, canonical_id)
        )""",
    "canonical_component_instance": f"""
        CREATE TABLE {S}.canonical_component_instance ({CANONICAL_COMMON}
            part_number            text        NOT NULL,
            supplier_batch         text        NOT NULL,
            UNIQUE (tenant_id, source_identifier_hash)
        )""",
    "canonical_software_artifact": f"""
        CREATE TABLE {S}.canonical_software_artifact ({CANONICAL_COMMON}
            ecu                    text        NOT NULL,
            firmware_version       text        NOT NULL,
            calibration_id         text        NOT NULL,
            UNIQUE (tenant_id, source_identifier_hash)
        )""",
    "canonical_configuration_snapshot": f"""
        CREATE TABLE {S}.canonical_configuration_snapshot ({CANONICAL_COMMON}
            vehicle_id             uuid        NOT NULL,
            ecu_set                jsonb       NOT NULL CHECK (jsonb_typeof(ecu_set) = 'array'),
            firmware_set           jsonb       NOT NULL CHECK (jsonb_typeof(firmware_set) = 'array'),
            region                 text        NOT NULL,
            UNIQUE (tenant_id, source_identifier_hash),
            FOREIGN KEY (tenant_id, vehicle_id) REFERENCES {S}.canonical_vehicle (tenant_id, canonical_id)
        )""",
    "raw_record": f"""
        CREATE TABLE {S}.raw_record (
            id            uuid        PRIMARY KEY,
            tenant_id     uuid        NOT NULL,
            source_system text        NOT NULL,
            payload_bytes bytea       NOT NULL,
            ingested_at   timestamptz NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, id)
        )""",
    "normalized_record": f"""
        CREATE TABLE {S}.normalized_record (
            id               uuid        PRIMARY KEY,
            tenant_id        uuid        NOT NULL,
            raw_record_id    uuid        NOT NULL,
            source_system    text        NOT NULL,
            entity_type      text        NOT NULL CHECK (entity_type IN {ENTITY_TYPES}),
            canonical_id     uuid,
            natural_key_hash text        NOT NULL CHECK (natural_key_hash {HEX64}),
            created_at       timestamptz NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, source_system, natural_key_hash),
            FOREIGN KEY (tenant_id, raw_record_id) REFERENCES {S}.raw_record (tenant_id, id)
        )""",
    "dead_letter_ingestion": f"""
        CREATE TABLE {S}.dead_letter_ingestion (
            id            uuid        PRIMARY KEY,
            tenant_id     uuid        NOT NULL,
            source_system text        NOT NULL,
            payload_bytes bytea       NOT NULL,
            errors        jsonb       NOT NULL CHECK (jsonb_typeof(errors) = 'array'),
            created_at    timestamptz NOT NULL DEFAULT now()
        )""",
    "document_extraction": f"""
        CREATE TABLE {S}.document_extraction (
            id                    uuid        PRIMARY KEY,
            tenant_id             uuid        NOT NULL,
            canonical_document_id uuid        NOT NULL,
            object_store_uri      text        NOT NULL,
            content_sha256        text        NOT NULL CHECK (content_sha256 {HEX64}),
            extracted_text        text,
            text_uri              text,
            text_sha256           text        NOT NULL CHECK (text_sha256 {HEX64}),
            source_event_id       uuid        NOT NULL,
            created_at            timestamptz NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, canonical_document_id, content_sha256),
            CHECK (extracted_text IS NOT NULL OR text_uri IS NOT NULL)
        )""",
    "source_record_state": f"""
        CREATE TABLE {S}.source_record_state (
            tenant_id             uuid        NOT NULL,
            topic                 text        NOT NULL,
            natural_key           text        NOT NULL,
            source_record_version bigint      CHECK (source_record_version IS NULL OR source_record_version > 0),
            extracted_at          timestamptz NOT NULL,
            content_hash          text        NOT NULL CHECK (content_hash {HEX64}),
            updated_at            timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (tenant_id, topic, natural_key)
        )""",
}


def upgrade() -> None:
    for table, ddl in TABLES.items():
        op.execute(ddl)
        op.execute(f"SELECT platform.enable_tenant_rls('{S}.{table}')")


def downgrade() -> None:
    for table in reversed(list(TABLES)):
        op.execute(f"DROP TABLE {S}.{table}")
