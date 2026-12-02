"""Outbox relay columns and the relay role's access (task 4.2).

outbox.id is the event's eventId. payload holds the whole validated envelope; topic, partition_key, and headers
(traceparent, tracestate) are published unchanged by the relay. The data_readiness_relay role gets SELECT and UPDATE
of the publish-tracking columns on this one table through policies that apply to it alone.

Revision ID: 0002_outbox_relay
Revises: 0001_baseline
Create Date: 2026-12-02
"""
from __future__ import annotations

from alembic import op

revision = "0002_outbox_relay"
down_revision = "0001_baseline"
branch_labels = None
depends_on = None

SQL = """ALTER TABLE data_readiness.outbox
    ADD COLUMN topic         text    NOT NULL,
    ADD COLUMN partition_key text    NOT NULL,
    ADD COLUMN headers       jsonb   NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN attempts      integer NOT NULL DEFAULT 0,
    ADD COLUMN last_error    text;

GRANT SELECT ON data_readiness.outbox TO data_readiness_relay;
GRANT UPDATE (published_at, attempts, last_error) ON data_readiness.outbox TO data_readiness_relay;
CREATE POLICY relay_select ON data_readiness.outbox FOR SELECT TO data_readiness_relay USING (true);
CREATE POLICY relay_update ON data_readiness.outbox FOR UPDATE TO data_readiness_relay USING (true) WITH CHECK (true);"""


def upgrade() -> None:
    for statement in [s.strip() for s in SQL.split(";") if s.strip() and not s.strip().startswith("--")]:
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP POLICY relay_update ON data_readiness.outbox")
    op.execute("DROP POLICY relay_select ON data_readiness.outbox")
    op.execute("REVOKE ALL ON data_readiness.outbox FROM data_readiness_relay")
    op.execute("ALTER TABLE data_readiness.outbox DROP COLUMN last_error, DROP COLUMN attempts, DROP COLUMN headers, "
               "DROP COLUMN partition_key, DROP COLUMN topic")
