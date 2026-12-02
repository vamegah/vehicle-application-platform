-- Inbox key (task 4.3, decided by the user on 2026-12-02). Runs as the `configuration` role in its own schema.
-- A consumer deduplicates on (eventId, tenantId) per consumer group: two consumer groups in this schema may each
-- process the same event, and the same eventId of two tenants never collides. The table has no rows yet.
ALTER TABLE configuration.inbox_event DROP CONSTRAINT inbox_event_pkey;
ALTER TABLE configuration.inbox_event ADD PRIMARY KEY (consumer_group, tenant_id, event_id);
