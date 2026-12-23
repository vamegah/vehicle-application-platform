-- The Config_Rule_Engine's local copy of configuration snapshots (task 10.2, decided by the user on 2026-12-24). Runs as the `configuration`
-- role in its own schema. A dependency.impact.computed event names a snapshot only by its Canonical_ID; the engine needs its software
-- artifacts and region, so this context projects them from the configuration-snapshot events of vehicle.identity.resolved (group
-- configuration-assurance-identity). One row per snapshot; an event whose entity version is not higher than the stored one changes nothing.
-- Tenant-scoped through the shared function of task 1.3 (forced row-level security). All data is fictional.
CREATE TABLE configuration.configuration_snapshot (
    tenant_id            uuid        NOT NULL,
    canonical_id         uuid        NOT NULL,
    entity_version       integer     NOT NULL CHECK (entity_version >= 1),
    vehicle_canonical_id uuid        NOT NULL,
    region               text        NOT NULL CHECK (length(region) BETWEEN 1 AND 32),
    artifact_ids         jsonb       NOT NULL CHECK (jsonb_typeof(artifact_ids) = 'array' AND jsonb_array_length(artifact_ids) > 0),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, canonical_id)
);
SELECT platform.enable_tenant_rls('configuration.configuration_snapshot');
