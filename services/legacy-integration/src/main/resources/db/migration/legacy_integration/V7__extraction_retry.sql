-- The extraction worker's retry state (task 7.5b; decided by the user on 2026-12-09). Runs as the `legacy_integration` role.
-- next_attempt_at: a queued job is not claimed before this time (null: at once); set after a failed attempt.
-- last_failure: the reason of the last failed attempt while the job is still queued or running. One of the six reasons of the
-- dlt.legacy-integration-extraction contract, which count toward extraction.max-attempts, or storage-unavailable, a transient
-- object-store or Vault failure that does not count and never reaches the dead-letter topic. failure_reason stays the final reason
-- of a failed job only. Neither column holds document content.
ALTER TABLE legacy_integration.document_extraction
    ADD COLUMN next_attempt_at timestamptz,
    ADD COLUMN last_failure    text CHECK (last_failure IS NULL OR last_failure IN ('corrupt', 'encrypted', 'too-large', 'too-many-pages',
                                                                                     'timeout', 'text-too-large', 'storage-unavailable'));
