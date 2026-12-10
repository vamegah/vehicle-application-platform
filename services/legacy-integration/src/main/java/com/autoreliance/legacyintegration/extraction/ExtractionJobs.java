package com.autoreliance.legacyintegration.extraction;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.outbox.OutboxWriter;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import tools.jackson.databind.JsonNode;
/**
 * The extraction queue in {@code document_extraction} (task 7.5b; the database is the queue). Every statement runs in a tenant
 * transaction, so row-level security applies. A job is claimed by moving it from {@code queued} to {@code running} and counting the
 * attempt; it then ends in exactly one of: {@code extracted} with its outbox event; {@code queued} again for a retry after a counted
 * failure below the attempt limit; {@code failed} with its dead-letter record after the limit; or {@code queued} again after a transient
 * failure, with the attempt not counted. Each ending applies only while the row is still {@code running}.
 */
final class ExtractionJobs {
    static final String DEAD_LETTER_TOPIC = "dlt.legacy-integration-extraction";
    /** A claimed job: the extraction row and the document it extracts. {@code attempts} includes this attempt. */
    record Job(UUID id, UUID tenantId, UUID documentId, String contentSha256, int attempts, String objectBucket, String objectKey, long sizeBytes,
            String sourceSystem, String sourceDocumentKey, int transientFailures, Instant firstTransientFailureAt) {
    }
    private final TenantTransactions tx;
    private final OutboxWriter outbox = new OutboxWriter(LegacyIntegrationPersistence.SCHEMA);
    ExtractionJobs(DataSource dataSource) {
        this.tx = new TenantTransactions(dataSource);
    }
    /**
     * At start: returns jobs left {@code running} by a stopped process to {@code queued} (their attempt stays counted), and makes jobs parked
     * after a storage refusal claimable again, because the adapter was just re-initialized and the refusal may be gone.
     */
    int requeueRunning(UUID tenant) throws SQLException {
        return tx.inTenant(tenant.toString(), c -> {
            int n;
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'queued' "
                    + "WHERE tenant_id = ? AND status = 'running'")) {
                ps.setObject(1, tenant);
                n = ps.executeUpdate();
            }
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET next_attempt_at = NULL "
                    + "WHERE tenant_id = ? AND status = 'queued' AND last_failure = 'storage-refused'")) {
                ps.setObject(1, tenant);
                n += ps.executeUpdate();
            }
            return n;
        });
    }
    Optional<Job> claim(UUID tenant, Instant now) throws SQLException {
        return tx.inTenant(tenant.toString(), c -> {
            UUID id;
            UUID documentId;
            String sha;
            int attempts;
            int transientFailures;
            Instant firstTransient;
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'running', "
                    + "attempts = attempts + 1, started_at = ?, finished_at = NULL, next_attempt_at = NULL WHERE id = (SELECT id FROM legacy_integration.document_extraction "
                    + "WHERE tenant_id = ? AND status = 'queued' AND (next_attempt_at IS NULL OR next_attempt_at <= ?) "
                    + "ORDER BY next_attempt_at NULLS FIRST, id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id, document_id, content_sha256, attempts, "
                    + "transient_failures, first_transient_failure_at")) {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setObject(2, tenant);
                ps.setTimestamp(3, Timestamp.from(now));
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.<Job>empty();
                    }
                    id = rs.getObject(1, UUID.class);
                    documentId = rs.getObject(2, UUID.class);
                    sha = rs.getString(3);
                    attempts = rs.getInt(4);
                    transientFailures = rs.getInt(5);
                    Timestamp first = rs.getTimestamp(6);
                    firstTransient = first == null ? null : first.toInstant();
                }
            }
            try (PreparedStatement ps = c.prepareStatement("SELECT object_bucket, object_key, size_bytes, source_system, source_document_key "
                    + "FROM legacy_integration.document WHERE tenant_id = ? AND document_id = ? AND content_sha256 = ?")) {
                ps.setObject(1, tenant);
                ps.setObject(2, documentId);
                ps.setString(3, sha);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return Optional.of(new Job(id, tenant, documentId, sha, attempts, rs.getString(1), rs.getString(2), rs.getLong(3), rs.getString(4),
                            rs.getString(5), transientFailures, firstTransient));
                }
            }
        });
    }
    /** The extraction result; {@code textBucket} and {@code textKey} are null for inline text. */
    record Result(String extractorVersion, int pageCount, String textSha256, long textSizeBytes, String textBucket, String textKey, UUID eventId,
            Instant finishedAt) {
    }
    /** Writes the result and the event in one transaction; false (and nothing written) when the job is no longer running. */
    boolean complete(Job job, Result result, JsonNode event, TraceContext trace) throws SQLException {
        return tx.inTenant(job.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'extracted', "
                    + "extractor_version = ?, page_count = ?, text_sha256 = ?, text_size_bytes = ?, text_object_bucket = ?, text_object_key = ?, "
                    + "event_id = ?, finished_at = ?, last_failure = NULL, transient_failures = 0, first_transient_failure_at = NULL "
                    + "WHERE id = ? AND status = 'running'")) {
                ps.setString(1, result.extractorVersion());
                ps.setInt(2, result.pageCount());
                ps.setString(3, result.textSha256());
                ps.setLong(4, result.textSizeBytes());
                ps.setString(5, result.textBucket());
                ps.setString(6, result.textKey());
                ps.setObject(7, result.eventId());
                ps.setTimestamp(8, Timestamp.from(result.finishedAt()));
                ps.setObject(9, job.id());
                if (ps.executeUpdate() != 1) {
                    return false;
                }
            }
            // A re-extraction of the same content version has the same eventId: its event is already in the outbox and is not written again.
            try (PreparedStatement ps = c.prepareStatement("SELECT EXISTS (SELECT 1 FROM legacy_integration.outbox WHERE id = ?)")) {
                ps.setObject(1, result.eventId());
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    if (rs.getBoolean(1)) {
                        return true;
                    }
                }
            }
            outbox.write(c, event, trace);
            return true;
        });
    }
    /**
     * A counted failure: below the attempt limit the job is queued again after {@code retryAt}; at the limit it fails with the reason and
     * its dead-letter record is written in the same transaction. Returns true when the job failed for good.
     */
    boolean fail(Job job, ExtractionFailure.Reason reason, int maxAttempts, Instant now, Instant retryAt, String extractorVersion,
            JsonNode deadLetter, TraceContext trace) throws SQLException {
        boolean last = job.attempts() >= maxAttempts;
        return tx.inTenant(job.tenantId().toString(), c -> {
            String sql = last
                    ? "UPDATE legacy_integration.document_extraction SET status = 'failed', failure_reason = ?, last_failure = ?, extractor_version = ?, "
                            + "finished_at = ? WHERE id = ? AND status = 'running'"
                    : "UPDATE legacy_integration.document_extraction SET status = 'queued', last_failure = ?, next_attempt_at = ?, "
                            + "transient_failures = 0, first_transient_failure_at = NULL WHERE id = ? AND status = 'running'";
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                if (last) {
                    ps.setString(1, reason.value);
                    ps.setString(2, reason.value);
                    ps.setString(3, extractorVersion);
                    ps.setTimestamp(4, Timestamp.from(now));
                    ps.setObject(5, job.id());
                } else {
                    ps.setString(1, reason.value);
                    ps.setTimestamp(2, Timestamp.from(retryAt));
                    ps.setObject(3, job.id());
                }
                if (ps.executeUpdate() != 1) {
                    return false;
                }
            }
            if (last) {
                outbox.writeRecord(c, UUID.randomUUID(), DEAD_LETTER_TOPIC, job.tenantId(), job.documentId().toString(), deadLetter, trace);
            }
            return last;
        });
    }
    /**
     * A transient failure (object store or database) within the retry budget: queued again after {@code retryAt}, the attempt not counted,
     * the outage episode's failure count raised and its start kept (set now when this is the first), nothing on the DLT.
     */
    void retryTransient(Job job, Instant now, Instant retryAt) throws SQLException {
        tx.inTenant(job.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'queued', "
                    + "attempts = attempts - 1, last_failure = 'storage-unavailable', next_attempt_at = ?, transient_failures = transient_failures + 1, "
                    + "first_transient_failure_at = COALESCE(first_transient_failure_at, ?) WHERE id = ? AND status = 'running'")) {
                ps.setTimestamp(1, Timestamp.from(retryAt));
                ps.setTimestamp(2, Timestamp.from(now));
                ps.setObject(3, job.id());
                return ps.executeUpdate();
            }
        });
    }
    /**
     * The transient retry budget is spent: the job fails as storage-unavailable and its dead-letter record is written in the same transaction.
     * The attempt is not counted (the PDF was never parsed).
     */
    boolean exhaustTransient(Job job, Instant now, String extractorVersion, JsonNode deadLetter, TraceContext trace) throws SQLException {
        return tx.inTenant(job.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'failed', "
                    + "attempts = GREATEST(attempts - 1, 1), failure_reason = 'storage-unavailable', last_failure = 'storage-unavailable', "
                    + "extractor_version = ?, finished_at = ? WHERE id = ? AND status = 'running'")) {
                ps.setString(1, extractorVersion);
                ps.setTimestamp(2, Timestamp.from(now));
                ps.setObject(3, job.id());
                if (ps.executeUpdate() != 1) {
                    return false;
                }
            }
            outbox.writeRecord(c, UUID.randomUUID(), DEAD_LETTER_TOPIC, job.tenantId(), job.documentId().toString(), deadLetter, trace);
            return true;
        });
    }
    /**
     * The storage adapter refused the tenant or the store denied access: the job is parked (not claimable) with the attempt not counted, until
     * the next start makes it claimable again ({@link #requeueRunning}). Nothing on the DLT, no retry loop.
     */
    void park(Job job) throws SQLException {
        tx.inTenant(job.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'queued', "
                    + "attempts = attempts - 1, last_failure = 'storage-refused', next_attempt_at = 'infinity' WHERE id = ? AND status = 'running'")) {
                ps.setObject(1, job.id());
                return ps.executeUpdate();
            }
        });
    }
}
