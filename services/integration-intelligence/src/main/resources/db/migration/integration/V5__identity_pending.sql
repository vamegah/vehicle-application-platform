-- Bounded retry buffer of the identity consumer (task 9.2, Req 4.5, decided by the user on 2026-12-21). Runs as the `integration` role in
-- its own schema. A configuration-snapshot event that names a software artifact the Dependency_Graph does not know yet is held here
-- instead of failing. It is released when the artifact arrives, or retried by the sweeper; after the attempt limit the sweeper routes it
-- to dlt.integration-intelligence-identity (failureKind unknown-reference) and deletes the row. One row per snapshot: a newer version
-- replaces an older held one. Tenant-scoped through the shared function of task 1.3 (forced row-level security). All data is fictional.
CREATE TABLE integration.identity_pending (
    id                 uuid        PRIMARY KEY,
    tenant_id          uuid        NOT NULL,
    canonical_id       uuid        NOT NULL,
    event_id           uuid        NOT NULL,
    entity_version     integer     NOT NULL CHECK (entity_version >= 1),
    -- Canonical_IDs of the artifacts not yet in the graph, as a JSON array of strings.
    missing            jsonb       NOT NULL CHECK (jsonb_typeof(missing) = 'array' AND jsonb_array_length(missing) > 0),
    attempts           integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    first_held_at      timestamptz NOT NULL DEFAULT now(),
    last_attempt_at    timestamptz,
    -- The original record, kept for the dead-letter record: the whole envelope as received, and where it came from.
    original_topic     text        NOT NULL,
    original_partition integer     NOT NULL CHECK (original_partition >= 0),
    original_offset    bigint      NOT NULL CHECK (original_offset >= 0),
    original_key       text,
    original_value     text        NOT NULL,
    UNIQUE (tenant_id, canonical_id)
);
CREATE INDEX identity_pending_missing_idx ON integration.identity_pending USING gin (missing);
SELECT platform.enable_tenant_rls('integration.identity_pending');
