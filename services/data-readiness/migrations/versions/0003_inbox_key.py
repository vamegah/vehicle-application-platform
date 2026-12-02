"""Inbox key (task 4.3): primary key (consumer_group, tenant_id, event_id), so a consumer deduplicates on
(eventId, tenantId) per consumer group and two consumer groups may each process the same event.

Revision ID: 0003_inbox_key
Revises: 0002_outbox_relay
Create Date: 2026-12-02
"""
from __future__ import annotations

from alembic import op

revision = "0003_inbox_key"
down_revision = "0002_outbox_relay"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE data_readiness.inbox_event DROP CONSTRAINT inbox_event_pkey")
    op.execute("ALTER TABLE data_readiness.inbox_event ADD PRIMARY KEY (consumer_group, tenant_id, event_id)")


def downgrade() -> None:
    op.execute("ALTER TABLE data_readiness.inbox_event DROP CONSTRAINT inbox_event_pkey")
    op.execute("ALTER TABLE data_readiness.inbox_event ADD PRIMARY KEY (event_id)")
