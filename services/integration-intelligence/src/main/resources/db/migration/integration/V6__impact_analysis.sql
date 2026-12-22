-- Firmware change submission and the Impact_Analyzer (task 9.4). Runs as the `integration` role in its own schema. Adds the columns the
-- contract (contracts/openapi/integration-intelligence.yaml FirmwareChange and Impact, firmware.change.committed) needs and V4 lacks.
-- Neither table has a producer before this task, so the new NOT NULL columns of impact_result need no default. All data is fictional.
ALTER TABLE integration.firmware_change
    ADD COLUMN origin            text NOT NULL DEFAULT 'gateway' CHECK (origin IN ('gateway', 'connector')),
    ADD COLUMN commit_id         text CHECK (commit_id IS NULL OR length(commit_id) BETWEEN 1 AND 128),
    ADD COLUMN firmware_build_id text CHECK (firmware_build_id IS NULL OR length(firmware_build_id) BETWEEN 1 AND 128),
    -- pending until the Impact_Analyzer has run; artifact-not-found when the artifact left the graph before the traversal (Req 5.7).
    ADD COLUMN impact_status     text NOT NULL DEFAULT 'pending' CHECK (impact_status IN ('pending', 'computed', 'artifact-not-found'));
-- The list endpoint (task 9.11) reads newest first.
CREATE INDEX firmware_change_created_idx ON integration.firmware_change (tenant_id, created_at DESC, id DESC);

-- One stored result per firmware change: the configured depth, when it ran, and every affected entity with its depth and path (the
-- AffectedEntity array of the contract, in the order the API and the event return it).
ALTER TABLE integration.impact_result
    ADD COLUMN max_depth   integer     NOT NULL CHECK (max_depth >= 1),
    ADD COLUMN computed_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN affected    jsonb       NOT NULL CHECK (jsonb_typeof(affected) = 'array'),
    ADD CONSTRAINT impact_result_change_unique UNIQUE (tenant_id, firmware_change_id);
