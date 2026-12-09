package com.autoreliance.legacyintegration.connector;
import com.autoreliance.events.CanonicalJson;
import com.autoreliance.events.EventIds;
import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AclMapper;
import com.autoreliance.legacyintegration.acl.CiTestResultMapper;
import com.autoreliance.legacyintegration.acl.RecordRejected;
import com.autoreliance.legacyintegration.identity.SoftwareArtifactProjection;
import com.autoreliance.outbox.OutboxWriter;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Writes one CI test result as {@code test.result.recorded} through the outbox (task 7.3c, Req 3.8), on the caller's tenant-bound
 * transaction:
 * <ul>
 * <li>{@code testResultId} is the UUIDv5 of tenant, CI system, test run ID, and test case ID, so a re-reported result keeps its ID;</li>
 * <li>{@code softwareArtifactCanonicalId} comes from the identity projection (ECU, firmware version, calibration ID of the build); when
 * the projection has no single match the result is held in {@code test_result_pending} and retried on the connector's next run;</li>
 * <li>{@code coveredEntityCanonicalIds} is the artifact's ID (the contract requires one; Req 9.8 is applied by release-assurance);</li>
 * <li>the occurrence is compared with {@code test_result_published}: the same content publishes nothing, changed content publishes the next
 * {@code occurrenceVersion}; the eventId is the UUIDv5 of testResultId and occurrenceVersion (the contract defines no rule; ours is
 * deterministic, so a retried write is the same event).</li>
 * </ul>
 */
public final class TestResultPublisher {
    static final UUID TEST_RESULT_NAMESPACE = UUID.fromString("c3e8a1f4-5d2b-4a76-9f10-8b4e6d2c7a95");
    static final UUID EVENT_NAMESPACE = UUID.fromString("e7b2c9d1-3f4a-4e68-a5c0-1d9f7b3e2a84");
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String S = LegacyIntegrationPersistence.SCHEMA;
    private final OutboxWriter outbox = new OutboxWriter(S);
    public enum Result { PUBLISHED, UNCHANGED, DEFERRED }
    public Result publish(Connection c, String tenantId, String connectorName, AclMapper.Mapped mapped, String occurredAt, TraceContext trace)
            throws RecordRejected, SQLException {
        ObjectNode payload = mapped.payload().deepCopy();
        UUID testResultId = EventIds.uuid5(TEST_RESULT_NAMESPACE, tenantId + "|" + payload.get("ciSystem").asString() + "|"
                + payload.get("testRunId").asString() + "|" + payload.get("testCaseId").asString());
        String ecu = mapped.references().get("ecu");
        String firmware = mapped.references().get("firmwareVersion");
        String calibration = mapped.references().get("calibrationId");
        Optional<UUID> artifact = SoftwareArtifactProjection.lookup(c, ecu, firmware, calibration);
        if (artifact.isEmpty()) {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + S + ".test_result_pending (tenant_id, test_result_id, connector_name, payload, "
                    + "ecu, firmware_version, calibration_id) VALUES (?::uuid, ?, ?, ?::jsonb, ?, ?, ?) ON CONFLICT (tenant_id, test_result_id) DO UPDATE "
                    + "SET payload = EXCLUDED.payload, ecu = EXCLUDED.ecu, firmware_version = EXCLUDED.firmware_version, calibration_id = EXCLUDED.calibration_id")) {
                ps.setString(1, tenantId);
                ps.setObject(2, testResultId);
                ps.setString(3, connectorName);
                ps.setString(4, payload.toString());
                ps.setString(5, ecu);
                ps.setString(6, firmware);
                ps.setString(7, calibration);
                ps.executeUpdate();
            }
            return Result.DEFERRED;
        }
        payload.put("testResultId", testResultId.toString());
        payload.put("softwareArtifactCanonicalId", artifact.get().toString());
        payload.putArray("coveredEntityCanonicalIds").add(artifact.get().toString());
        String contentHash = CanonicalJson.contentHash(payload);
        int occurrence = 1;
        try (PreparedStatement ps = c.prepareStatement("SELECT occurrence_version, content_hash FROM " + S + ".test_result_published "
                + "WHERE tenant_id = ?::uuid AND test_result_id = ? FOR UPDATE")) {
            ps.setString(1, tenantId);
            ps.setObject(2, testResultId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    if (rs.getString(2).equals(contentHash)) {
                        deletePending(c, tenantId, testResultId);
                        return Result.UNCHANGED;
                    }
                    occurrence = rs.getInt(1) + 1;
                }
            }
        }
        payload.put("occurrenceVersion", occurrence);
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", EventIds.uuid5(EVENT_NAMESPACE, testResultId + "|" + occurrence).toString());
        event.put("eventType", CiTestResultMapper.TOPIC);
        event.put("version", 1);
        event.put("tenantId", tenantId);
        event.put("occurredAt", occurredAt);
        event.set("payload", payload);
        try {
            EventValidator.validateOutbound(event);
        } catch (IllegalArgumentException invalid) {
            throw new RecordRejected("contract-invalid");
        }
        outbox.write(c, event, trace);
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + S + ".test_result_published (tenant_id, test_result_id, occurrence_version, "
                + "content_hash) VALUES (?::uuid, ?, ?, ?) ON CONFLICT (tenant_id, test_result_id) DO UPDATE SET occurrence_version = EXCLUDED.occurrence_version, "
                + "content_hash = EXCLUDED.content_hash, published_at = now()")) {
            ps.setString(1, tenantId);
            ps.setObject(2, testResultId);
            ps.setInt(3, occurrence);
            ps.setString(4, contentHash);
            ps.executeUpdate();
        }
        deletePending(c, tenantId, testResultId);
        return Result.PUBLISHED;
    }
    /** The outcome of retrying a connector's held results. */
    public record Retry(long published, long stillDeferred, long expired) {
    }
    /**
     * Retries the connector's held results (oldest first): a result whose artifact is now known is published; one older than {@code maxAge}
     * is dropped and counted as expired; the rest stay.
     */
    public Retry retryPending(Connection c, String tenantId, String connectorName, Duration maxAge, Instant now, String occurredAt, TraceContext trace)
            throws SQLException {
        List<Object[]> rows = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("SELECT test_result_id, payload::text, ecu, firmware_version, calibration_id, first_seen_at FROM " + S
                + ".test_result_pending WHERE tenant_id = ?::uuid AND connector_name = ? ORDER BY first_seen_at LIMIT 1000")) {
            ps.setString(1, tenantId);
            ps.setString(2, connectorName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(new Object[] {rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5),
                            rs.getTimestamp(6).toInstant()});
                }
            }
        }
        long published = 0, deferred = 0, expired = 0;
        for (Object[] row : rows) {
            AclMapper.Mapped mapped = new AclMapper.Mapped(CiTestResultMapper.TOPIC, (ObjectNode) JSON.readTree((String) row[1]), List.of(),
                    java.util.Map.of("ecu", (String) row[2], "firmwareVersion", (String) row[3], "calibrationId", (String) row[4]));
            Result r;
            try {
                r = publish(c, tenantId, connectorName, mapped, occurredAt, trace);
            } catch (RecordRejected rejected) {
                r = Result.DEFERRED;
            }
            if (r != Result.DEFERRED) {
                published += r == Result.PUBLISHED ? 1 : 0;
            } else if (((Instant) row[5]).plus(maxAge).isBefore(now)) {
                deletePending(c, tenantId, (UUID) row[0]);
                expired++;
            } else {
                deferred++;
            }
        }
        return new Retry(published, deferred, expired);
    }
    private static void deletePending(Connection c, String tenantId, UUID testResultId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM " + S + ".test_result_pending WHERE tenant_id = ?::uuid AND test_result_id = ?")) {
            ps.setString(1, tenantId);
            ps.setObject(2, testResultId);
            ps.executeUpdate();
        }
    }
}
