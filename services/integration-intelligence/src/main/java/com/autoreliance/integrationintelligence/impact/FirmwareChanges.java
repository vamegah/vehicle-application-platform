package com.autoreliance.integrationintelligence.impact;

import com.autoreliance.events.EventIds;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer.Affected;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer.PathStep;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Firmware changes and their impact results in the {@code integration} schema (task 9.4), and the two events built from them:
 * {@code firmware.change.committed} and {@code dependency.impact.computed}. Every method runs on a connection already bound to the tenant
 * ({@code app.tenant_id}), so row-level security confines it to that tenant; the tenant is still written and filtered explicitly. The JSON
 * shapes are the contract's (FirmwareChange, Impact, AffectedEntity in contracts/openapi/integration-intelligence.yaml; the payloads in
 * contracts/asyncapi/integration-intelligence.yaml).
 */
public final class FirmwareChanges {

    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final UUID IMPACT_RESULT_NAMESPACE = UUID.fromString("4f8b2c1e-9d3a-4e6f-b7c5-1a2d3e4f5a6b");
    static final UUID IMPACT_EVENT_NAMESPACE = UUID.fromString("7a1c3e5f-2b4d-4f6a-8c9e-0d1f2a3b4c5d");
    static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    /** A recorded firmware change. {@code commitId} and {@code firmwareBuildId} may be null. */
    public record Change(UUID id, UUID artifactCanonicalId, String previousVersion, String newVersion, String origin, Instant committedAt,
            String commitId, String firmwareBuildId, String impactStatus) {
    }

    private FirmwareChanges() {
    }

    /** Millisecond precision, as stored and as written in events and responses. */
    public static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    public static String timestamp(Instant at) {
        return RFC3339_MILLIS.format(at);
    }

    // ------------------------------------------------------------------ firmware changes

    /** Records a change; with {@code ifAbsent}, a change whose id already exists is left as it is. Returns true when a row was written. */
    public static boolean insert(Connection c, UUID tenant, Change change, boolean ifAbsent) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".firmware_change (id, tenant_id, artifact_canonical_id, "
                + "previous_version, new_version, origin, commit_id, firmware_build_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                + (ifAbsent ? " ON CONFLICT (id) DO NOTHING" : ""))) {
            ps.setObject(1, change.id());
            ps.setObject(2, tenant);
            ps.setObject(3, change.artifactCanonicalId());
            ps.setString(4, change.previousVersion());
            ps.setString(5, change.newVersion());
            ps.setString(6, change.origin());
            ps.setString(7, change.commitId());
            ps.setString(8, change.firmwareBuildId());
            ps.setTimestamp(9, Timestamp.from(change.committedAt()));
            return ps.executeUpdate() == 1;
        }
    }

    public static Optional<Change> find(Connection c, UUID tenant, UUID id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT id, artifact_canonical_id, previous_version, new_version, origin, created_at, "
                + "commit_id, firmware_build_id, impact_status FROM " + SCHEMA + ".firmware_change WHERE tenant_id = ? AND id = ?")) {
            ps.setObject(1, tenant);
            ps.setObject(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(new Change(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class), rs.getString(3), rs.getString(4),
                        rs.getString(5), rs.getTimestamp(6).toInstant(), rs.getString(7), rs.getString(8), rs.getString(9)));
            }
        }
    }

    /**
     * The tenant's changes newest first (created_at, then id, both descending; task 9.11a), optionally of one artifact, after the keyset
     * position {@code (afterAt, afterId)} when given, at most {@code limit} rows.
     */
    public static List<Change> list(Connection c, UUID tenant, UUID artifact, Instant afterAt, UUID afterId, int limit) throws SQLException {
        StringBuilder sql = new StringBuilder("SELECT id, artifact_canonical_id, previous_version, new_version, origin, created_at, commit_id, "
                + "firmware_build_id, impact_status FROM " + SCHEMA + ".firmware_change WHERE tenant_id = ?");
        if (artifact != null) {
            sql.append(" AND artifact_canonical_id = ?");
        }
        if (afterAt != null) {
            sql.append(" AND (created_at, id) < (?, ?)");
        }
        sql.append(" ORDER BY created_at DESC, id DESC LIMIT ?");
        try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
            int i = 1;
            ps.setObject(i++, tenant);
            if (artifact != null) {
                ps.setObject(i++, artifact);
            }
            if (afterAt != null) {
                ps.setTimestamp(i++, Timestamp.from(afterAt));
                ps.setObject(i++, afterId);
            }
            ps.setInt(i, limit);
            List<Change> out = new java.util.ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new Change(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class), rs.getString(3), rs.getString(4), rs.getString(5),
                            rs.getTimestamp(6).toInstant(), rs.getString(7), rs.getString(8), rs.getString(9)));
                }
            }
            return out;
        }
    }

    public static void setImpactStatus(Connection c, UUID tenant, UUID id, String status) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + SCHEMA + ".firmware_change SET impact_status = ? WHERE tenant_id = ? AND id = ?")) {
            ps.setString(1, status);
            ps.setObject(2, tenant);
            ps.setObject(3, id);
            ps.executeUpdate();
        }
    }

    /** The contract's FirmwareChange object. */
    public static ObjectNode changeJson(Change change) {
        ObjectNode o = JSON.createObjectNode();
        o.put("firmwareChangeId", change.id().toString());
        o.put("artifactCanonicalId", change.artifactCanonicalId().toString());
        o.put("previousVersion", change.previousVersion());
        o.put("newVersion", change.newVersion());
        o.put("origin", change.origin());
        o.put("committedAt", timestamp(change.committedAt()));
        nullable(o, "commitId", change.commitId());
        nullable(o, "firmwareBuildId", change.firmwareBuildId());
        o.put("impactStatus", change.impactStatus());
        return o;
    }

    /** {@code firmware.change.committed} for a recorded change (Req 5.1); the key is {tenantId}:{artifactCanonicalId}. */
    public static ObjectNode committedEvent(UUID tenant, Change change) {
        ObjectNode payload = JSON.createObjectNode();
        payload.put("firmwareChangeId", change.id().toString());
        payload.put("artifactCanonicalId", change.artifactCanonicalId().toString());
        payload.put("previousVersion", change.previousVersion());
        payload.put("newVersion", change.newVersion());
        payload.put("origin", change.origin());
        payload.put("committedAt", timestamp(change.committedAt()));
        if (change.commitId() != null) {
            payload.put("commitId", change.commitId());
        }
        if (change.firmwareBuildId() != null) {
            payload.put("firmwareBuildId", change.firmwareBuildId());
        }
        return envelope(UUID.randomUUID(), "firmware.change.committed", tenant, change.committedAt(), payload);
    }

    /** A change read back from its event (the consumer records a change it has not seen, for example one a connector detected). */
    public static Change fromEvent(JsonNode payload) {
        return new Change(UUID.fromString(payload.get("firmwareChangeId").asString()), UUID.fromString(payload.get("artifactCanonicalId").asString()),
                payload.get("previousVersion").asString(), payload.get("newVersion").asString(), payload.get("origin").asString(),
                Instant.parse(payload.get("committedAt").asString()).truncatedTo(ChronoUnit.MILLIS), text(payload, "commitId"),
                text(payload, "firmwareBuildId"), "pending");
    }

    // ------------------------------------------------------------------ impact results

    /** The id of a change's impact result: one result per change, the same id on every retry. */
    public static UUID impactResultId(UUID tenant, UUID firmwareChangeId) {
        return EventIds.uuid5(IMPACT_RESULT_NAMESPACE, tenant + "|" + firmwareChangeId);
    }

    /** Stores the result unless the change already has one; returns true when it was stored. */
    public static boolean storeImpact(Connection c, UUID tenant, UUID firmwareChangeId, ImpactAnalyzer.Result result, Instant computedAt)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".impact_result (id, tenant_id, firmware_change_id, truncated, "
                + "max_depth, computed_at, affected, created_at) VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?) "
                + "ON CONFLICT (tenant_id, firmware_change_id) DO NOTHING")) {
            ps.setObject(1, impactResultId(tenant, firmwareChangeId));
            ps.setObject(2, tenant);
            ps.setObject(3, firmwareChangeId);
            ps.setBoolean(4, result.truncated());
            ps.setInt(5, result.maxDepth());
            ps.setTimestamp(6, Timestamp.from(computedAt));
            ps.setString(7, JSON.writeValueAsString(affectedJson(result.affected())));
            ps.setTimestamp(8, Timestamp.from(computedAt));
            return ps.executeUpdate() == 1;
        }
    }

    /** The contract's Impact object of a change, or empty when it has not been computed (pending, or the artifact was not found). */
    public static Optional<ObjectNode> findImpact(Connection c, UUID tenant, UUID firmwareChangeId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT r.id, f.id, f.artifact_canonical_id, r.max_depth, r.truncated, r.computed_at, "
                + "r.affected::text FROM " + SCHEMA + ".impact_result r JOIN " + SCHEMA + ".firmware_change f ON f.tenant_id = r.tenant_id "
                + "AND f.id = r.firmware_change_id WHERE r.tenant_id = ? AND r.firmware_change_id = ?")) {
            ps.setObject(1, tenant);
            ps.setObject(2, firmwareChangeId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                ObjectNode impact = JSON.createObjectNode();
                impact.put("impactResultId", rs.getObject(1, UUID.class).toString());
                impact.put("firmwareChangeId", rs.getObject(2, UUID.class).toString());
                impact.put("changedArtifactCanonicalId", rs.getObject(3, UUID.class).toString());
                impact.put("maxDepth", rs.getInt(4));
                impact.put("truncated", rs.getBoolean(5));
                impact.put("computedAt", timestamp(rs.getTimestamp(6).toInstant()));
                impact.set("affected", JSON.readTree(rs.getString(7)));
                return Optional.of(impact);
            }
        }
    }

    /** {@code dependency.impact.computed} for a stored result (Req 5.3); the key is {tenantId}:{changedArtifactCanonicalId}. */
    public static ObjectNode impactEvent(UUID tenant, UUID firmwareChangeId, UUID artifact, ImpactAnalyzer.Result result, Instant computedAt) {
        UUID resultId = impactResultId(tenant, firmwareChangeId);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("impactResultId", resultId.toString());
        payload.put("firmwareChangeId", firmwareChangeId.toString());
        payload.put("changedArtifactCanonicalId", artifact.toString());
        payload.put("maxDepth", result.maxDepth());
        payload.put("truncated", result.truncated());
        payload.put("computedAt", timestamp(computedAt));
        payload.set("affected", affectedJson(result.affected()));
        return envelope(EventIds.uuid5(IMPACT_EVENT_NAMESPACE, resultId.toString()), "dependency.impact.computed", tenant, computedAt, payload);
    }

    static ArrayNode affectedJson(List<Affected> affected) {
        ArrayNode out = JSON.createArrayNode();
        for (Affected a : affected) {
            ObjectNode o = out.addObject();
            o.put("canonicalId", a.canonicalId().toString());
            o.put("entityType", a.entityType());
            o.put("depth", a.depth());
            ArrayNode path = o.putArray("path");
            for (PathStep s : a.path()) {
                path.addObject().put("fromCanonicalId", s.from().toString()).put("relationship", s.relationship()).put("toCanonicalId", s.to().toString());
            }
        }
        return out;
    }

    // ------------------------------------------------------------------ helpers

    private static ObjectNode envelope(UUID eventId, String type, UUID tenant, Instant occurredAt, ObjectNode payload) {
        ObjectNode e = JSON.createObjectNode();
        e.put("eventId", eventId.toString());
        e.put("eventType", type);
        e.put("version", 1);
        e.put("tenantId", tenant.toString());
        e.put("occurredAt", timestamp(occurredAt));
        e.set("payload", payload);
        return e;
    }

    private static void nullable(ObjectNode o, String field, String value) {
        if (value == null) {
            o.putNull(field);
        } else {
            o.put(field, value);
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? null : v.asString();
    }
}
