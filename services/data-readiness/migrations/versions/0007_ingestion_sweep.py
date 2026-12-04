"""Sweep of stuck ingestions (task 6.7b; decided by the user on 2026-12-03).
ingestion.updated_at is set by a trigger on every update, so it marks the last progress of an ingestion (its counts and
status change as records are normalized). The beat sweep finds ingestions that stopped making progress (accepted and
never picked up, or processing with a worker that died) across all tenants. It connects as the data_readiness_relay
role, as the outbox relay does, which gets SELECT on five columns of this one table (no counts, no source system) and
sees only the rows in the two open statuses, through a policy that applies to that role alone; it can write nothing.
Revision ID: 0007_ingestion_sweep
Revises: 0006_ingestion
Create Date: 2026-12-03
"""
from __future__ import annotations
from alembic import op
revision = "0007_ingestion_sweep"
down_revision = "0006_ingestion"
branch_labels = None
depends_on = None
S = "data_readiness"
def upgrade() -> None:
    op.execute(f"ALTER TABLE {S}.ingestion ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now()")
    op.execute(f"""
        CREATE FUNCTION {S}.touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.updated_at := now();
            RETURN NEW;
        END
        $$""")
    op.execute(f"CREATE TRIGGER ingestion_touch BEFORE UPDATE ON {S}.ingestion FOR EACH ROW EXECUTE FUNCTION {S}.touch_updated_at()")
    op.execute(f"CREATE INDEX ingestion_stuck ON {S}.ingestion (status, updated_at) WHERE status IN ('accepted', 'processing')")
    op.execute(f"GRANT SELECT (id, tenant_id, status, received_at, updated_at) ON {S}.ingestion TO data_readiness_relay")
    op.execute(f"CREATE POLICY relay_open ON {S}.ingestion FOR SELECT TO data_readiness_relay USING (status IN ('accepted', 'processing'))")
def downgrade() -> None:
    op.execute(f"DROP POLICY relay_open ON {S}.ingestion")
    op.execute(f"REVOKE ALL ON {S}.ingestion FROM data_readiness_relay")
    op.execute(f"DROP INDEX {S}.ingestion_stuck")
    op.execute(f"DROP TRIGGER ingestion_touch ON {S}.ingestion")
    op.execute(f"DROP FUNCTION {S}.touch_updated_at()")
    op.execute(f"ALTER TABLE {S}.ingestion DROP COLUMN updated_at")
