-- The test-result state of the CI connectors (task 7.3c; decided by the user on 2026-12-08). Runs as the `legacy_integration` role.
-- test_result_published: the last published occurrence of each test result; a re-reported result with the same content publishes nothing,
-- and a changed one publishes the next occurrenceVersion. test_result_pending: results whose software artifact is not yet in the identity
-- projection (V5); retried on every run of their connector and dropped, counted as expired, after the connector's maximum age.
CREATE TABLE legacy_integration.test_result_published (
    tenant_id          uuid        NOT NULL,
    test_result_id     uuid        NOT NULL,
    occurrence_version integer     NOT NULL CHECK (occurrence_version >= 1),
    content_hash       text        NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    published_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, test_result_id)
);
SELECT platform.enable_tenant_rls('legacy_integration.test_result_published');
CREATE TABLE legacy_integration.test_result_pending (
    tenant_id        uuid        NOT NULL,
    test_result_id   uuid        NOT NULL,
    connector_name   text        NOT NULL CHECK (connector_name ~ '^[a-z][a-z0-9-]{0,63}$'),
    payload          jsonb       NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    ecu              text        NOT NULL,
    firmware_version text        NOT NULL,
    calibration_id   text        NOT NULL,
    first_seen_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, test_result_id)
);
CREATE INDEX test_result_pending_by_connector_idx ON legacy_integration.test_result_pending (tenant_id, connector_name, first_seen_at);
SELECT platform.enable_tenant_rls('legacy_integration.test_result_pending');
