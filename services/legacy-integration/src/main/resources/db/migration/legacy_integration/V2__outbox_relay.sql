-- Outbox relay columns and the relay role's access (task 4.2). Runs as the `legacy_integration` role in its own schema.
-- outbox.id is the event's eventId. payload holds the whole validated envelope; topic, partition_key, and headers
-- (traceparent, tracestate) are what the relay publishes unchanged. The table has no producer yet, so the new
-- NOT NULL columns need no default.
ALTER TABLE legacy_integration.outbox
    ADD COLUMN topic         text    NOT NULL,
    ADD COLUMN partition_key text    NOT NULL,
    ADD COLUMN headers       jsonb   NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN attempts      integer NOT NULL DEFAULT 0,
    ADD COLUMN last_error    text;

-- The relay publishes every tenant's events, so it reads and marks rows across tenants: SELECT and UPDATE of the
-- publish-tracking columns only, on this one table, through policies that apply to the relay role alone. The
-- tenant policy stays in force for every other role.
GRANT SELECT ON legacy_integration.outbox TO legacy_integration_relay;
GRANT UPDATE (published_at, attempts, last_error) ON legacy_integration.outbox TO legacy_integration_relay;
CREATE POLICY relay_select ON legacy_integration.outbox FOR SELECT TO legacy_integration_relay USING (true);
CREATE POLICY relay_update ON legacy_integration.outbox FOR UPDATE TO legacy_integration_relay USING (true) WITH CHECK (true);
