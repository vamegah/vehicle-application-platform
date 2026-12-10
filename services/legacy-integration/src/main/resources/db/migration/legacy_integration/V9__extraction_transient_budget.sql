-- The bounded transient retry of the extraction worker (decided by the user on 2026-12-10). Runs as the `legacy_integration` role.
-- transient_failures and first_transient_failure_at: the object-store or database failures of the current outage episode, which do
-- not count toward extraction.max-attempts; they drive the exponential backoff, and when the episode is older than
-- extraction.transient-retry-budget the job fails as storage-unavailable. Both are cleared when the job gets past the store.
-- last_failure storage-refused: the adapter refused the tenant (layout change, unknown tenant) or the store denied access; the job is
-- parked (next_attempt_at = infinity) until the next start, because a refusal changes only when the adapter is re-initialized.
ALTER TABLE legacy_integration.document_extraction
    ADD COLUMN transient_failures         integer NOT NULL DEFAULT 0 CHECK (transient_failures >= 0),
    ADD COLUMN first_transient_failure_at timestamptz;
ALTER TABLE legacy_integration.document_extraction DROP CONSTRAINT document_extraction_last_failure_check;
ALTER TABLE legacy_integration.document_extraction ADD CONSTRAINT document_extraction_last_failure_check
    CHECK (last_failure IS NULL OR last_failure IN ('corrupt', 'encrypted', 'too-large', 'too-many-pages', 'timeout', 'text-too-large',
                                                    'storage-unavailable', 'storage-refused'));
