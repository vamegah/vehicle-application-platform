-- The Risk_Predictor (task 9.9, decided by the user on 2026-12-23). Runs as the `integration` role in its own schema. All data is fictional.
--
-- defect_history: the lookup table of the historical-defect-correlation factor, one row per graph entity with recorded defects. It is
-- tenant-scoped (forced row-level security) and empty in every environment unless an operator loads it; local development loads a
-- FICTIONAL seed from platform/fixtures/defect-history at startup (DefectHistorySeeder, compose only). No migration inserts rows.
CREATE TABLE integration.defect_history (
    tenant_id    uuid        NOT NULL,
    canonical_id uuid        NOT NULL,
    entity_type  text        NOT NULL CHECK (entity_type IN ('ecu', 'firmware-version', 'calibration-file', 'sensor', 'cloud-service',
                                                              'configuration-snapshot')),
    defect_count integer     NOT NULL CHECK (defect_count >= 0),
    source_ref   text        NOT NULL CHECK (length(source_ref) BETWEEN 1 AND 128),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, canonical_id)
);
SELECT platform.enable_tenant_rls('integration.defect_history');

-- integration_risk_score: one score per firmware change (the event is published once), with the changed artifact and the computation time
-- that the risk-score endpoint returns (task 9.11). The table has no rows before this task, so the NOT NULL columns need no default.
ALTER TABLE integration.integration_risk_score
    ADD COLUMN artifact_canonical_id uuid        NOT NULL,
    ADD COLUMN computed_at           timestamptz NOT NULL,
    ADD CONSTRAINT integration_risk_score_change_unique UNIQUE (tenant_id, firmware_change_id);
