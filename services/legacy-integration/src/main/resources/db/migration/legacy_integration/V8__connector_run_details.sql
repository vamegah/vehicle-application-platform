-- The connector-run details of the REST contract (task 7.6; decided by the user on 2026-12-10). Runs as the `legacy_integration` role.
-- failure_reason: the final reason of a failed run (Req 3.4), never a credential; resumed_from_checkpoint: the run started from a
-- stored checkpoint after the previous run of the connector for the tenant failed or never finished (Req 3.3).
ALTER TABLE legacy_integration.connector_run
    ADD COLUMN failure_reason          text    CHECK (failure_reason IS NULL OR failure_reason ~ '^[a-z][a-z0-9-]{0,63}$'),
    ADD COLUMN resumed_from_checkpoint boolean NOT NULL DEFAULT false;
