"""CAN log ingestion tables (task 6.10; decided by the user on 2026-12-04).
can_log is one decoded MDF file: its id (canLogFileId) is a deterministic UUID of tenant, source system, and the SHA-256 of
the MDF and of the DBC, so the same file with the same DBC is stored once. decoded_signal holds one row per decoded signal
sample, linked to the file id (Req 2.3). Neither the MDF nor the DBC bytes are kept: PostgreSQL holds no file bytes
(ADR-012), and a file is decoded once, inside the request. Both tables carry tenant_id and are tenant-scoped through the
shared function of task 1.3 (forced row-level security).
Revision ID: 0008_can_logs
Revises: 0007_ingestion_sweep
Create Date: 2026-12-04
"""
from __future__ import annotations
from alembic import op
revision = "0008_can_logs"
down_revision = "0007_ingestion_sweep"
branch_labels = None
depends_on = None
S = "data_readiness"
HEX64 = "~ '^[0-9a-f]{64}$'"
def upgrade() -> None:
    op.execute(f"""
        CREATE TABLE {S}.can_log (
            id                   uuid        PRIMARY KEY,
            tenant_id            uuid        NOT NULL,
            ingestion_id         uuid        NOT NULL,
            source_system        text        NOT NULL,
            mdf_sha256           text        NOT NULL CHECK (mdf_sha256 {HEX64}),
            dbc_sha256           text        NOT NULL CHECK (dbc_sha256 {HEX64}),
            mdf_size             integer     NOT NULL CHECK (mdf_size > 0),
            dbc_size             integer     NOT NULL CHECK (dbc_size > 0),
            frame_count          integer     NOT NULL CHECK (frame_count >= 0),
            decoded_frame_count  integer     NOT NULL CHECK (decoded_frame_count >= 0 AND decoded_frame_count <= frame_count),
            signal_sample_count  integer     NOT NULL CHECK (signal_sample_count >= 0),
            started_at           timestamptz,
            decoded_at           timestamptz NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, id),
            UNIQUE (tenant_id, source_system, mdf_sha256, dbc_sha256),
            FOREIGN KEY (tenant_id, ingestion_id) REFERENCES {S}.ingestion (tenant_id, id)
        )""")
    op.execute(f"SELECT platform.enable_tenant_rls('{S}.can_log')")
    op.execute(f"""
        CREATE TABLE {S}.decoded_signal (
            tenant_id    uuid             NOT NULL,
            can_log_id   uuid             NOT NULL,
            sample_index integer          NOT NULL CHECK (sample_index >= 0),
            channel      integer          NOT NULL CHECK (channel >= 0),
            time_offset  double precision NOT NULL,
            message      text             NOT NULL,
            signal       text             NOT NULL,
            value        double precision NOT NULL,
            unit         text,
            label        text,
            PRIMARY KEY (tenant_id, can_log_id, sample_index),
            FOREIGN KEY (tenant_id, can_log_id) REFERENCES {S}.can_log (tenant_id, id)
        )""")
    op.execute(f"SELECT platform.enable_tenant_rls('{S}.decoded_signal')")
    op.execute(f"CREATE INDEX decoded_signal_series ON {S}.decoded_signal (tenant_id, can_log_id, message, signal, time_offset)")
def downgrade() -> None:
    op.execute(f"DROP TABLE {S}.decoded_signal")
    op.execute(f"DROP TABLE {S}.can_log")
