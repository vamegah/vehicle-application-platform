-- The identity projection of legacy-integration (task 7.3b; decided by the user on 2026-12-08, option A). Runs as the `legacy_integration`
-- role in its own schema. legacy-integration consumes vehicle.identity.resolved (group legacy-integration-identity) and keeps, per tenant,
-- the Canonical_ID of every Canonical_Software_Artifact by its source identifiers, so the CI connectors (task 7.3c) can name the artifact
-- under test without any call to data-readiness (ADR-024). It is a read model of published events, not a copy of data-readiness tables.

-- The inbox of the context's consumer groups, keyed as in every other context (task 4.3): (consumer_group, tenant_id, event_id).
CREATE TABLE legacy_integration.inbox_event (
    event_id       uuid        NOT NULL,
    tenant_id      uuid        NOT NULL,
    consumer_group text        NOT NULL,
    processed_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, tenant_id, event_id)
);
SELECT platform.enable_tenant_rls('legacy_integration.inbox_event');

-- One row per software artifact: its identifiers as data-readiness published them and the highest entity version applied.
CREATE TABLE legacy_integration.identity_software_artifact (
    tenant_id        uuid        NOT NULL,
    canonical_id     uuid        NOT NULL,
    ecu              text        NOT NULL CHECK (length(ecu) BETWEEN 1 AND 64),
    firmware_version text        NOT NULL CHECK (length(firmware_version) BETWEEN 1 AND 64),
    calibration_id   text        NOT NULL CHECK (length(calibration_id) BETWEEN 1 AND 64),
    entity_version   integer     NOT NULL CHECK (entity_version >= 1),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, canonical_id)
);
CREATE INDEX identity_software_artifact_by_triple_idx ON legacy_integration.identity_software_artifact (tenant_id, ecu, firmware_version, calibration_id);
SELECT platform.enable_tenant_rls('legacy_integration.identity_software_artifact');
