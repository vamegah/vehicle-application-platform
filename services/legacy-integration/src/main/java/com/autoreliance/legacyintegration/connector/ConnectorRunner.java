package com.autoreliance.legacyintegration.connector;
import com.autoreliance.events.EventIds;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AclMapper;
import com.autoreliance.legacyintegration.acl.AntiCorruptionLayer;
import com.autoreliance.legacyintegration.acl.CiTestResultMapper;
import com.autoreliance.legacyintegration.acl.RecordRejected;
import com.autoreliance.outbox.OutboxWriter;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Runs one connector for one tenant (task 7.2a, Req 3.1 to 3.5, 3.12, 3.13). The scheduler and, from task 7.6, the operator endpoint both
 * call {@link #trigger}. A run:
 * <ol>
 * <li>records a {@code connector_run} row (outcome running);</li>
 * <li>reads the tenant's credential at run time and holds it only for the run (never logged, never in an event or an exception);</li>
 * <li>tests the connection and extracts batches from the stored checkpoint, retrying connection failures with exponential backoff to the
 * configured maximum;</li>
 * <li>per batch, in one tenant-bound transaction: translates every record through the Anti_Corruption_Layer, writes the changed ones as
 * events of their ERP or MES topic through the outbox (an unchanged record writes nothing, a rejected one is counted), and commits the
 * batch's next checkpoint, so a run that stops resumes after the last committed batch;</li>
 * <li>finishes the run row and queues {@code audit.event.recorded} ({@code connector-run.completed}, with the outcome and counts) in one
 * transaction.</li>
 * </ol>
 * A failure records the connector name, the tenant, and a stable reason code. One run per connector and tenant runs at a time; a trigger
 * while one runs returns empty. There is no HTTP client to another context here: events leave only through the outbox.
 */
public final class ConnectorRunner {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectorRunner.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final UUID AUDIT_NAMESPACE = UUID.fromString("d4a1f6c2-7b3e-4c58-9e1a-2f6b8c0d4e71");
    static final int MAX_BATCHES_PER_RUN = 10_000;
    private final TenantTransactions tx;
    private final AntiCorruptionLayer acl;
    private final ConnectorCredential.Source credentials;
    private final Backoff backoff;
    private final Clock clock;
    private final SourceEventPublisher publisher = new SourceEventPublisher();
    private final TestResultPublisher testResults = new TestResultPublisher();
    private Duration pendingMaxAge = Duration.ofHours(24);
    private final CheckpointStore checkpoints = new CheckpointStore();
    private final OutboxWriter outbox = new OutboxWriter(SCHEMA);
    private final Set<String> running = ConcurrentHashMap.newKeySet();
    /** The last extractedAt per connector and tenant: each batch's extractedAt is strictly later (task 7.4), so no two batches share it. */
    private final Map<String, Instant> lastExtracted = new ConcurrentHashMap<>();
    private final SecureRandom random = new SecureRandom();
    public ConnectorRunner(DataSource dataSource, AntiCorruptionLayer acl, ConnectorCredential.Source credentials, Backoff backoff, Clock clock) {
        this.tx = new TenantTransactions(dataSource);
        this.acl = acl;
        this.credentials = credentials;
        this.backoff = backoff;
        this.clock = clock;
    }
    /** How long a CI test result may wait for its software artifact in the identity projection (default 24 h). */
    public ConnectorRunner withPendingMaxAge(Duration maxAge) {
        this.pendingMaxAge = maxAge;
        return this;
    }
    /** Runs the connector for the tenant now; empty when a run of the same connector and tenant is still going. */
    public Optional<RunSummary> trigger(Connector connector, String tenantId) {
        String key = connector.name() + "|" + tenantId;
        if (!running.add(key)) {
            LOG.info("connector {} for tenant {} is already running; trigger skipped", connector.name(), tenantId);
            return Optional.empty();
        }
        try {
            return Optional.of(run(connector, tenantId));
        } finally {
            running.remove(key);
        }
    }
    private RunSummary run(Connector connector, String tenantId) {
        UUID runId = UUID.randomUUID();
        TraceContext trace = newTrace();
        long[] counts = new long[6]; // read, published, unchanged, rejected, deferred, expired
        RunSummary.Outcome outcome;
        String reason = null;
        try {
            tx.inTenant(tenantId, c -> {
                // Task 7.6: a run resumes from its checkpoint when the previous run of the connector for the tenant failed or never
                // finished and a checkpoint is stored (Req 3.3).
                boolean resumed;
                try (PreparedStatement ps = c.prepareStatement("SELECT (SELECT outcome FROM " + SCHEMA + ".connector_run WHERE tenant_id = ?::uuid "
                        + "AND connector_name = ? ORDER BY started_at DESC, id DESC LIMIT 1) IN ('failed', 'running')")) {
                    ps.setString(1, tenantId);
                    ps.setString(2, connector.name());
                    try (var rs = ps.executeQuery()) {
                        resumed = rs.next() && rs.getBoolean(1) && checkpoints.read(c, tenantId, connector.name()) != null;
                    }
                }
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".connector_run (id, tenant_id, connector_name, started_at, "
                        + "resumed_from_checkpoint) VALUES (?, ?::uuid, ?, ?, ?)")) {
                    ps.setObject(1, runId);
                    ps.setString(2, tenantId);
                    ps.setString(3, connector.name());
                    ps.setObject(4, java.sql.Timestamp.from(clock.instant()));
                    ps.setBoolean(5, resumed);
                    ps.executeUpdate();
                }
                return null;
            });
        } catch (SQLException e) {
            LOG.error("connector {} for tenant {}: the run could not be recorded ({})", connector.name(), tenantId, e.getSQLState());
            return new RunSummary(runId, tenantId, connector.name(), RunSummary.Outcome.FAILED, 0, 0, 0, 0, "run-not-recorded");
        }
        try {
            ConnectorCredential credential = connector.needsCredential() ? credentials.credentialFor(tenantId, connector.name()) : ConnectorCredential.NONE;
            backoff.call(() -> {
                connector.testConnection(credential);
                return null;
            });
            TestResultPublisher.Retry retried = tx.inTenant(tenantId, c -> testResults.retryPending(c, tenantId, connector.name(), pendingMaxAge,
                    clock.instant(), timestamp(clock.instant()), trace));
            counts[1] += retried.published();
            counts[5] += retried.expired();
            for (int batches = 0; ; batches++) {
                if (batches >= MAX_BATCHES_PER_RUN) {
                    throw new IllegalStateException("batch limit");
                }
                String checkpoint = tx.inTenant(tenantId, c -> checkpoints.read(c, tenantId, connector.name()));
                Connector.Batch batch = backoff.call(() -> connector.extract(tenantId, credential, checkpoint));
                tx.inTenant(tenantId, c -> {
                    applyBatch(c, connector, tenantId, batch, trace, counts);
                    checkpoints.write(c, tenantId, connector.name(), batch.nextCheckpoint());
                    return null;
                });
                if (batch.last()) {
                    break;
                }
            }
            outcome = counts[3] > 0 ? RunSummary.Outcome.PARTIAL : RunSummary.Outcome.SUCCEEDED;
        } catch (Connector.ConnectionFailure e) {
            outcome = RunSummary.Outcome.FAILED;
            reason = "connection-failed";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            outcome = RunSummary.Outcome.FAILED;
            reason = "interrupted";
        } catch (CredentialUnavailable e) {
            outcome = RunSummary.Outcome.FAILED;
            reason = "credential-unavailable";
        } catch (SQLException e) {
            outcome = RunSummary.Outcome.FAILED;
            reason = "database-error";
        } catch (RuntimeException e) {
            outcome = RunSummary.Outcome.FAILED;
            reason = "internal-error";
        }
        RunSummary summary = new RunSummary(runId, tenantId, connector.name(), outcome, counts[0], counts[1], counts[2], counts[3], reason,
                counts[4], counts[5]);
        try {
            tx.inTenant(tenantId, c -> {
                finish(c, summary, trace);
                return null;
            });
        } catch (SQLException e) {
            LOG.error("connector {} for tenant {}: run {} could not be finished ({})", connector.name(), tenantId, runId, e.getSQLState());
        }
        if (outcome == RunSummary.Outcome.FAILED) {
            LOG.warn("connector {} for tenant {}: run {} failed ({})", connector.name(), tenantId, runId, reason);
        } else {
            LOG.info("connector {} for tenant {}: run {} {} (read {}, published {}, unchanged {}, rejected {})", connector.name(), tenantId, runId,
                    outcome.column, counts[0], counts[1], counts[2], counts[3]);
        }
        try {
            connector.onRunCompleted(summary);
        } catch (RuntimeException e) {
            LOG.warn("connector {}: onRunCompleted failed ({})", connector.name(), e.getClass().getSimpleName());
        }
        return summary;
    }
    private void applyBatch(Connection c, Connector connector, String tenantId, Connector.Batch batch, TraceContext trace, long[] counts)
            throws SQLException {
        String extractedAt = timestamp(nextExtractedAt(connector.name() + "|" + tenantId));
        long read = 0, published = 0, unchanged = 0, rejected = 0, deferred = 0;
        // First pass: translate every record and find, per (topic, naturalKey), the last version in this batch. Only that one is published;
        // an earlier version of the same record in the same extraction is superseded (counted as unchanged). Publishing it would give it the
        // same eventId as a later revert to the same content, which the outbox refuses (found by the task 7.4 property test).
        List<Object> translated = new ArrayList<>();
        Map<String, Integer> lastIndex = new HashMap<>();
        for (LegacyRecord record : batch.records()) {
            try {
                AclMapper.Mapped mapped = acl.translate(record);
                if (!mapped.topic().equals(CiTestResultMapper.TOPIC)) {
                    lastIndex.put(mapped.topic() + "|" + SourceEventPublisher.naturalKey(record.sourceSystem(), mapped.keySegments()), translated.size());
                }
                translated.add(mapped);
            } catch (RecordRejected e) {
                translated.add(e);
            }
        }
        for (int index = 0; index < batch.records().size(); index++) {
            LegacyRecord record = batch.records().get(index);
            read++;
            try {
                if (translated.get(index) instanceof RecordRejected e) {
                    throw e;
                }
                AclMapper.Mapped mapped = (AclMapper.Mapped) translated.get(index);
                if (!mapped.topic().equals(CiTestResultMapper.TOPIC)
                        && lastIndex.get(mapped.topic() + "|" + SourceEventPublisher.naturalKey(record.sourceSystem(), mapped.keySegments())) != index) {
                    unchanged++;
                } else if (mapped.topic().equals(CiTestResultMapper.TOPIC)) {
                    TestResultPublisher.Result r = testResults.publish(c, tenantId, connector.name(), mapped, extractedAt, trace);
                    published += r == TestResultPublisher.Result.PUBLISHED ? 1 : 0;
                    unchanged += r == TestResultPublisher.Result.UNCHANGED ? 1 : 0;
                    deferred += r == TestResultPublisher.Result.DEFERRED ? 1 : 0;
                } else if (publisher.publish(c, tenantId, record, mapped, connector.sourceProvidesVersions(), extractedAt, trace)
                        == SourceEventPublisher.Result.PUBLISHED) {
                    published++;
                } else {
                    unchanged++;
                }
            } catch (RecordRejected e) {
                rejected++;
                LOG.info("connector {} for tenant {}: a {} record was rejected ({})", connector.name(), tenantId, record.kind(), e.reason());
            }
        }
        // the counts move only once the batch transaction has done its work; a failure rolls the batch back and leaves them unchanged
        counts[0] += read;
        counts[1] += published;
        counts[2] += unchanged;
        counts[3] += rejected;
        counts[4] += deferred;
    }
    /** The clock's instant, or 1 ms after the previous batch's extractedAt of the same connector and tenant when the clock has not moved past it. */
    private Instant nextExtractedAt(String key) {
        return lastExtracted.compute(key, (k, last) -> {
            Instant now = clock.instant().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
            return last != null && !now.isAfter(last) ? last.plusMillis(1) : now;
        });
    }
    private void finish(Connection c, RunSummary s, TraceContext trace) throws SQLException {
        ObjectNode recordCounts = JSON.createObjectNode();
        recordCounts.put("read", s.read());
        recordCounts.put("published", s.published());
        recordCounts.put("unchanged", s.unchanged());
        recordCounts.put("rejected", s.rejected());
        recordCounts.put("failed", s.outcome() == RunSummary.Outcome.FAILED ? 1 : 0);
        recordCounts.put("deferred", s.deferred());
        recordCounts.put("expired", s.expired());
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + SCHEMA + ".connector_run SET finished_at = ?, outcome = ?, "
                + "record_counts = ?::jsonb, failure_reason = ? WHERE id = ?")) {
            ps.setObject(1, java.sql.Timestamp.from(clock.instant()));
            ps.setString(2, s.outcome().column);
            ps.setString(3, recordCounts.toString());
            ps.setString(4, s.outcome() == RunSummary.Outcome.FAILED ? s.failureReason() : null);
            ps.setObject(5, s.runId());
            ps.executeUpdate();
        }
        String now = timestamp(clock.instant());
        ObjectNode details = JSON.createObjectNode();
        details.put("connector", s.connectorName());
        details.put("outcome", s.outcome().column);
        recordCounts.properties().forEach(e -> details.put(e.getKey(), e.getValue().asString()));
        if (s.failureReason() != null) {
            details.put("failureReason", s.failureReason());
        }
        ObjectNode payload = JSON.createObjectNode();
        payload.put("sourceContext", "legacy-integration");
        payload.putObject("actor").put("type", "service").put("id", "connector:" + s.connectorName());
        payload.put("action", "connector-run.completed");
        payload.put("resourceType", "connector-run");
        payload.put("resourceId", s.runId().toString());
        payload.put("result", s.outcome() == RunSummary.Outcome.FAILED ? "failure" : "success");
        payload.put("occurredAt", now);
        payload.put("traceId", trace.traceparent().substring(3, 35));
        payload.set("details", details);
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", EventIds.uuid5(AUDIT_NAMESPACE, s.runId() + "|completed").toString());
        event.put("eventType", "audit.event.recorded");
        event.put("version", 1);
        event.put("tenantId", s.tenantId());
        event.put("occurredAt", now);
        event.set("payload", payload);
        outbox.write(c, event, trace);
    }
    private TraceContext newTrace() {
        byte[] traceId = new byte[16];
        byte[] spanId = new byte[8];
        do {
            random.nextBytes(traceId);
            random.nextBytes(spanId);
        } while (isZero(traceId) || isZero(spanId));
        return new TraceContext("00-" + HexFormat.of().formatHex(traceId) + "-" + HexFormat.of().formatHex(spanId) + "-01", null);
    }
    private static boolean isZero(byte[] bytes) {
        for (byte b : bytes) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    /** RFC 3339 in UTC with milliseconds, for example 2026-11-02T09:00:00.000Z. */
    static String timestamp(Instant instant) {
        return RFC3339_MILLIS.format(instant);
    }
    /** The credential source has no credential for this tenant and connector (its message names neither a path value nor a secret). */
    public static final class CredentialUnavailable extends RuntimeException {
        public CredentialUnavailable(String message) {
            super(message);
        }
    }
}
