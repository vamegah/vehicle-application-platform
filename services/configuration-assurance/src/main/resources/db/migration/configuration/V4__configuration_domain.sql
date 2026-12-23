-- configuration-assurance domain tables (task 10.1). Runs as the `configuration` role in its own schema. Every table is tenant-scoped through
-- the shared function of task 1.3 (forced row-level security, policy tenant_isolation). References between the tables carry the tenant:
-- PostgreSQL checks a foreign key without row-level security, so a plain id key would let one tenant's row point at another tenant's row.
-- The composite keys below cannot. Value constraints follow contracts/openapi/configuration-assurance.yaml (ValidationStatus,
-- RuleCategory, RuleSetVersion, ConfigurationRiskScore) and contracts/asyncapi/configuration.risk.scored.yaml. All data is fictional.

-- A tenant's versioned rule set (Req 7.8). The definition is the rule list; activation is task 10.2's (activated_at is null until then).
CREATE TABLE configuration.rule_set (
    tenant_id       uuid        NOT NULL,
    version         text        NOT NULL CHECK (version ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    definition_json jsonb       NOT NULL CHECK (jsonb_typeof(definition_json) = 'object'),
    activated_at    timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, version)
);
SELECT platform.enable_tenant_rls('configuration.rule_set');

-- One validation of a configuration snapshot against one rule set version (Req 7.1 to 7.3).
CREATE TABLE configuration.config_validation_result (
    id                    uuid        PRIMARY KEY,
    tenant_id             uuid        NOT NULL,
    snapshot_canonical_id uuid        NOT NULL,
    rule_set_version      text        NOT NULL,
    overall_status        text        NOT NULL CHECK (overall_status IN ('pass', 'fail', 'not-evaluable')),
    created_at            timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, id),
    FOREIGN KEY (tenant_id, rule_set_version) REFERENCES configuration.rule_set (tenant_id, version)
);
CREATE INDEX config_validation_result_snapshot_idx ON configuration.config_validation_result (tenant_id, snapshot_canonical_id, created_at DESC);
SELECT platform.enable_tenant_rls('configuration.config_validation_result');

-- The outcome of each rule of a validation: the offending entities when it fails, the missing facts when it is not evaluable (Req 7.4, 7.5).
CREATE TABLE configuration.config_validation_rule_result (
    id                 uuid  PRIMARY KEY,
    tenant_id          uuid  NOT NULL,
    result_id          uuid  NOT NULL,
    rule_id            text  NOT NULL CHECK (length(rule_id) BETWEEN 1 AND 128),
    rule_category      text  NOT NULL CHECK (rule_category IN ('hardware-revision-compatibility', 'firmware-dependency', 'communication-protocol',
                                                               'regional-configuration', 'calibration-presence', 'programming-readiness')),
    status             text  NOT NULL CHECK (status IN ('pass', 'fail', 'not-evaluable')),
    offending_entities jsonb NOT NULL CHECK (jsonb_typeof(offending_entities) = 'array'),
    missing_data       jsonb NOT NULL CHECK (jsonb_typeof(missing_data) = 'array'),
    UNIQUE (tenant_id, result_id, rule_id),
    FOREIGN KEY (tenant_id, result_id) REFERENCES configuration.config_validation_result (tenant_id, id)
);
SELECT platform.enable_tenant_rls('configuration.config_validation_rule_result');

-- The configuration risk estimate of a validation (Req 7.10): a score from 0 to 100 with a confidence from 0 to 1, the per-rule factors, the
-- model version, and the citations that support it. No conclusion without evidence: citations is a non-empty array. One score per validation.
CREATE TABLE configuration.configuration_risk_score (
    id                   uuid          PRIMARY KEY,
    tenant_id            uuid          NOT NULL,
    validation_result_id uuid          NOT NULL,
    score                numeric(5, 2) NOT NULL CHECK (score >= 0 AND score <= 100),
    confidence           numeric(4, 3) NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    model_version        text          NOT NULL CHECK (length(model_version) BETWEEN 1 AND 64),
    rule_factors         jsonb         NOT NULL CHECK (jsonb_typeof(rule_factors) = 'array'),
    citations            jsonb         NOT NULL CHECK (jsonb_typeof(citations) = 'array' AND jsonb_array_length(citations) > 0),
    created_at           timestamptz   NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, validation_result_id),
    FOREIGN KEY (tenant_id, validation_result_id) REFERENCES configuration.config_validation_result (tenant_id, id)
);
SELECT platform.enable_tenant_rls('configuration.configuration_risk_score');
