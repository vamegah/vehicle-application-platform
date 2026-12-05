"""Raw and dead-letter payloads become text (task 6.12; decided by the agent to satisfy the task's acceptance test).
Task 6.12 requires a test that no bytea or large-object column exists in the data_readiness schema (ADR-012: PostgreSQL holds
no document bytes). raw_record.payload_bytes and dead_letter_ingestion.payload_bytes held JSON records as bytea. Every stored
value is UTF-8 JSON, so both columns become text named payload. The content hash is unchanged: it is still the SHA-256 of the
record's canonical UTF-8 bytes, computed before the insert.
Revision ID: 0009_payload_text
Revises: 0008_can_logs
Create Date: 2026-12-05
"""
from __future__ import annotations
from alembic import op
revision = "0009_payload_text"
down_revision = "0008_can_logs"
branch_labels = None
depends_on = None
S = "data_readiness"
TABLES = ("raw_record", "dead_letter_ingestion")
def upgrade() -> None:
    for table in TABLES:
        op.execute(f"ALTER TABLE {S}.{table} ALTER COLUMN payload_bytes TYPE text USING convert_from(payload_bytes, 'UTF8')")
        op.execute(f"ALTER TABLE {S}.{table} RENAME COLUMN payload_bytes TO payload")
def downgrade() -> None:
    for table in TABLES:
        op.execute(f"ALTER TABLE {S}.{table} RENAME COLUMN payload TO payload_bytes")
        op.execute(f"ALTER TABLE {S}.{table} ALTER COLUMN payload_bytes TYPE bytea USING convert_to(payload_bytes, 'UTF8')")
