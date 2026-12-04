"""Ingestion_Pipeline tables (task 6.7a; decided by the user on 2026-12-03).
ingestion is one submission to POST /ingest/{sourceType}: its status and the record counts of the contract
(received, accepted, rejected, ambiguous, duplicate). Every stored raw record belongs to one ingestion and has a
position in it; it ends with exactly one normalized_record outcome (resolved, ambiguous, or rejected) and one
data_lineage row linking the raw record to that normalized record and its source system (Req 2.7). A normalized
record keeps the content hash of the raw record it came from, so a resubmission with identical content is recognised
as a duplicate (Req 2.6). A schema-invalid or rejected record also goes to dead_letter_ingestion with its errors
(Req 2.5); the errors name fields and never carry a submitted value. Every table carries tenant_id and is
tenant-scoped through the shared function of task 1.3 (forced row-level security).
Revision ID: 0006_ingestion
Revises: 0005_identity_resolution
Create Date: 2026-12-03
"""
from __future__ import annotations
from alembic import op
revision = "0006_ingestion"
down_revision = "0005_identity_resolution"
branch_labels = None
depends_on = None
S = "data_readiness"
HEX64 = "~ '^[0-9a-f]{64}$'"
def upgrade() -> None:
    op.execute(f"""
        CREATE TABLE {S}.ingestion (
            id           uuid        PRIMARY KEY,
            tenant_id    uuid        NOT NULL,
            source_type  text        NOT NULL CHECK (source_type IN ('erp', 'mes', 'plm', 'legacy-db', 'can-log')),
            source_system text       NOT NULL,
            status       text        NOT NULL DEFAULT 'accepted' CHECK (status IN ('accepted', 'processing', 'completed', 'failed')),
            received_at  timestamptz NOT NULL DEFAULT now(),
            completed_at timestamptz,
            received     integer     NOT NULL DEFAULT 0 CHECK (received >= 0),
            accepted     integer     NOT NULL DEFAULT 0 CHECK (accepted >= 0),
            rejected     integer     NOT NULL DEFAULT 0 CHECK (rejected >= 0),
            ambiguous    integer     NOT NULL DEFAULT 0 CHECK (ambiguous >= 0),
            duplicate    integer     NOT NULL DEFAULT 0 CHECK (duplicate >= 0),
            UNIQUE (tenant_id, id),
            CHECK (accepted + rejected + ambiguous + duplicate <= received),
            CHECK (status NOT IN ('completed', 'failed') OR completed_at IS NOT NULL)
        )""")
    op.execute(f"SELECT platform.enable_tenant_rls('{S}.ingestion')")
    op.execute(f"CREATE INDEX ingestion_status ON {S}.ingestion (tenant_id, status, received_at)")
    # raw_record and dead_letter_ingestion hold no rows before this task, so the new columns are NOT NULL.
    op.execute(f"""
        ALTER TABLE {S}.raw_record
            ADD COLUMN ingestion_id  uuid    NOT NULL,
            ADD COLUMN record_index  integer NOT NULL CHECK (record_index >= 0),
            ADD COLUMN content_hash  text    NOT NULL CHECK (content_hash {HEX64}),
            ADD FOREIGN KEY (tenant_id, ingestion_id) REFERENCES {S}.ingestion (tenant_id, id)""")
    op.execute(f"CREATE INDEX raw_record_ingestion ON {S}.raw_record (tenant_id, ingestion_id, record_index)")
    op.execute(f"""
        ALTER TABLE {S}.dead_letter_ingestion
            ADD COLUMN ingestion_id uuid    NOT NULL,
            ADD COLUMN record_index integer NOT NULL CHECK (record_index >= 0),
            ADD FOREIGN KEY (tenant_id, ingestion_id) REFERENCES {S}.ingestion (tenant_id, id)""")
    op.execute(f"""
        ALTER TABLE {S}.normalized_record
            ADD COLUMN content_hash text        NOT NULL CHECK (content_hash {HEX64}),
            ADD COLUMN outcome      text        NOT NULL CHECK (outcome IN ('resolved', 'ambiguous', 'rejected')),
            ADD COLUMN fields       jsonb       NOT NULL DEFAULT '{{}}'::jsonb CHECK (jsonb_typeof(fields) = 'object'),
            ADD COLUMN updated_at   timestamptz NOT NULL DEFAULT now(),
            ADD CONSTRAINT normalized_record_outcome_canonical CHECK ((outcome = 'resolved') = (canonical_id IS NOT NULL)),
            ADD CONSTRAINT normalized_record_tenant_id_key UNIQUE (tenant_id, id)""")
    op.execute(f"""
        CREATE TABLE {S}.data_lineage (
            tenant_id            uuid        NOT NULL,
            raw_record_id        uuid        NOT NULL,
            normalized_record_id uuid        NOT NULL,
            source_system        text        NOT NULL,
            created_at           timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (tenant_id, raw_record_id),
            FOREIGN KEY (tenant_id, raw_record_id) REFERENCES {S}.raw_record (tenant_id, id),
            FOREIGN KEY (tenant_id, normalized_record_id) REFERENCES {S}.normalized_record (tenant_id, id)
        )""")
    op.execute(f"SELECT platform.enable_tenant_rls('{S}.data_lineage')")
    op.execute(f"CREATE INDEX data_lineage_normalized ON {S}.data_lineage (tenant_id, normalized_record_id)")
def downgrade() -> None:
    op.execute(f"DROP TABLE {S}.data_lineage")
    op.execute(f"""
        ALTER TABLE {S}.normalized_record
            DROP CONSTRAINT normalized_record_tenant_id_key, DROP CONSTRAINT normalized_record_outcome_canonical,
            DROP COLUMN updated_at, DROP COLUMN fields, DROP COLUMN outcome, DROP COLUMN content_hash""")
    op.execute(f"ALTER TABLE {S}.dead_letter_ingestion DROP COLUMN record_index, DROP COLUMN ingestion_id")
    op.execute(f"ALTER TABLE {S}.raw_record DROP COLUMN content_hash, DROP COLUMN record_index, DROP COLUMN ingestion_id")
    op.execute(f"DROP TABLE {S}.ingestion")
