-- integration-intelligence domain tables (task 9.1, decided by the user on 2026-12-18). Runs as the `integration` role in its own
-- schema. Every table is tenant-scoped through the shared function of task 1.3 (forced row-level security, policy tenant_isolation).
-- References between the tables carry the tenant: PostgreSQL checks a foreign key without row-level security, so a plain
-- firmware_change_id key would let one tenant's row point at another tenant's change. The composite keys below cannot.
-- All data is fictional.

-- A committed firmware change (firmware.change.committed) that the Impact_Analyzer starts from.
CREATE TABLE integration.firmware_change (
    id                    uuid        PRIMARY KEY,
    tenant_id             uuid        NOT NULL,
    artifact_canonical_id uuid        NOT NULL,
    previous_version      text        NOT NULL CHECK (length(previous_version) BETWEEN 1 AND 128),
    new_version           text        NOT NULL CHECK (length(new_version) BETWEEN 1 AND 128),
    created_at            timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, id)
);
CREATE INDEX firmware_change_artifact_idx ON integration.firmware_change (tenant_id, artifact_canonical_id);
SELECT platform.enable_tenant_rls('integration.firmware_change');

-- The result of one bounded traversal from a firmware change; truncated when the depth limit stopped it (Req 5.5).
CREATE TABLE integration.impact_result (
    id                 uuid        PRIMARY KEY,
    tenant_id          uuid        NOT NULL,
    firmware_change_id uuid        NOT NULL,
    truncated          boolean     NOT NULL,
    created_at         timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, id),
    FOREIGN KEY (tenant_id, firmware_change_id) REFERENCES integration.firmware_change (tenant_id, id)
);
CREATE INDEX impact_result_change_idx ON integration.impact_result (tenant_id, firmware_change_id);
SELECT platform.enable_tenant_rls('integration.impact_result');

-- The Risk_Predictor's estimate for a firmware change (Req 6.2 to 6.5): a score from 0 to 100 with a confidence from 0 to 1, the
-- factors with their weights, and the citations that support it. No conclusion without evidence: citations is a non-empty array.
CREATE TABLE integration.integration_risk_score (
    id                 uuid          PRIMARY KEY,
    tenant_id          uuid          NOT NULL,
    firmware_change_id uuid          NOT NULL,
    score              numeric(5, 2) NOT NULL CHECK (score >= 0 AND score <= 100),
    confidence         numeric(4, 3) NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    model_version      text          NOT NULL CHECK (length(model_version) BETWEEN 1 AND 64),
    factors            jsonb         NOT NULL CHECK (jsonb_typeof(factors) = 'array'),
    citations          jsonb         NOT NULL CHECK (jsonb_typeof(citations) = 'array' AND jsonb_array_length(citations) > 0),
    created_at         timestamptz   NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id, firmware_change_id) REFERENCES integration.firmware_change (tenant_id, id)
);
CREATE INDEX integration_risk_score_change_idx ON integration.integration_risk_score (tenant_id, firmware_change_id);
SELECT platform.enable_tenant_rls('integration.integration_risk_score');
