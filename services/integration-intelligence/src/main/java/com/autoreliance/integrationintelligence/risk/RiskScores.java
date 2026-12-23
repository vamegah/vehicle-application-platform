package com.autoreliance.integrationintelligence.risk;

import com.autoreliance.events.EventIds;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Citation;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Factor;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Score;
import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Integration risk scores and the defect history in the {@code integration} schema (task 9.9), and the {@code integration.risk.scored}
 * event built from a score. Every method runs on a connection already bound to the tenant ({@code app.tenant_id}); the tenant is still
 * written and filtered explicitly.
 */
public final class RiskScores {

    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final UUID SCORE_NAMESPACE = UUID.fromString("c3e5a7b9-1d2f-4a6c-9e8b-7f6a5b4c3d2e");
    static final UUID EVENT_NAMESPACE = UUID.fromString("d4f6b8c0-2e3a-4b7d-8f9c-6e5d4c3b2a1f");
    static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private RiskScores() {
    }

    /** The id of a change's score: one score per change, the same id on every retry. */
    public static UUID scoreId(UUID tenant, UUID firmwareChangeId) {
        return EventIds.uuid5(SCORE_NAMESPACE, tenant + "|" + firmwareChangeId);
    }

    /**
     * The tenant's defect history for these entities: empty when the tenant has no defect history at all (the factor is unavailable),
     * otherwise the recorded defects of the entities that have a row.
     */
    public static Optional<Map<UUID, Integer>> defects(Connection c, UUID tenant, List<UUID> ids) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT EXISTS (SELECT 1 FROM " + SCHEMA + ".defect_history WHERE tenant_id = ?)")) {
            ps.setObject(1, tenant);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (!rs.getBoolean(1)) {
                    return Optional.empty();
                }
            }
        }
        Map<UUID, Integer> out = new HashMap<>();
        Array array = c.createArrayOf("uuid", ids.toArray());
        try (PreparedStatement ps = c.prepareStatement("SELECT canonical_id, defect_count FROM " + SCHEMA + ".defect_history WHERE tenant_id = ? "
                + "AND canonical_id = ANY (?)")) {
            ps.setObject(1, tenant);
            ps.setArray(2, array);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.put(rs.getObject(1, UUID.class), rs.getInt(2));
                }
            }
        } finally {
            array.free();
        }
        return Optional.of(out);
    }

    /** Stores the score unless the change already has one; returns true when it was stored. */
    public static boolean store(Connection c, UUID tenant, UUID firmwareChangeId, UUID artifact, Score score, Instant computedAt) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".integration_risk_score (id, tenant_id, firmware_change_id, score, "
                + "confidence, model_version, factors, citations, artifact_canonical_id, computed_at, created_at) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb, ?, ?, ?) ON CONFLICT (tenant_id, firmware_change_id) DO NOTHING")) {
            ps.setObject(1, scoreId(tenant, firmwareChangeId));
            ps.setObject(2, tenant);
            ps.setObject(3, firmwareChangeId);
            ps.setBigDecimal(4, BigDecimal.valueOf(score.score()));
            ps.setBigDecimal(5, BigDecimal.valueOf(score.confidence()));
            ps.setString(6, score.modelVersion());
            ps.setString(7, JSON.writeValueAsString(factorsJson(score.factors())));
            ps.setString(8, JSON.writeValueAsString(citationsJson(score.citations())));
            ps.setObject(9, artifact);
            ps.setTimestamp(10, Timestamp.from(computedAt));
            ps.setTimestamp(11, Timestamp.from(computedAt));
            return ps.executeUpdate() == 1;
        }
    }

    /** The statement every AI-generated output carries (contracts/openapi/common/components.yaml DecisionSupportStatement, Req 11.6). */
    public static final String DECISION_SUPPORT_STATEMENT = "Decision support only. AutoReliance AI does not certify any vehicle, component, or "
            + "software; release decisions remain with authorized people.";

    /**
     * The contract's IntegrationRiskScore of a change (task 9.11a), or empty when it has not been scored: the AI output labels, the score,
     * and each factor with its weight, its contribution (null when unavailable), and its supporting entities as citations.
     */
    public static Optional<ObjectNode> findJson(Connection c, UUID tenant, UUID firmwareChangeId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT firmware_change_id, artifact_canonical_id, score, confidence, model_version, factors::text, "
                + "citations::text, computed_at FROM " + SCHEMA + ".integration_risk_score WHERE tenant_id = ? AND firmware_change_id = ?")) {
            ps.setObject(1, tenant);
            ps.setObject(2, firmwareChangeId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                ObjectNode o = JSON.createObjectNode();
                o.put("aiGenerated", true);
                o.put("estimate", true);
                o.put("requiresHumanReview", true);
                o.set("citations", JSON.readTree(rs.getString(7)));
                o.put("decisionSupportStatement", DECISION_SUPPORT_STATEMENT);
                o.put("firmwareChangeId", rs.getObject(1, UUID.class).toString());
                o.put("artifactCanonicalId", rs.getObject(2, UUID.class).toString());
                o.put("score", rs.getBigDecimal(3).doubleValue());
                o.put("confidence", rs.getBigDecimal(4).doubleValue());
                o.put("modelVersion", rs.getString(5));
                ArrayNode factors = o.putArray("factors");
                for (tools.jackson.databind.JsonNode f : JSON.readTree(rs.getString(6))) {
                    ObjectNode out = factors.addObject();
                    out.put("name", f.get("name").asString());
                    out.put("weight", f.get("weight").asDouble());
                    if (f.has("contribution")) {
                        out.put("contribution", f.get("contribution").asDouble());
                    } else {
                        out.putNull("contribution");
                    }
                    out.put("available", f.get("available").asBoolean());
                    ArrayNode cited = out.putArray("citations");
                    f.get("supportingIds").forEach(id -> cited.addObject().put("type", "graph-entity").put("id", id.asString()));
                }
                o.put("computedAt", RFC3339_MILLIS.format(rs.getTimestamp(8).toInstant()));
                return Optional.of(o);
            }
        }
    }

    /** {@code integration.risk.scored} for a stored score (Req 6.6); the key is {tenantId}:{artifactCanonicalId}. */
    public static ObjectNode scoredEvent(UUID tenant, UUID firmwareChangeId, UUID artifact, Score score, Instant computedAt) {
        ObjectNode payload = JSON.createObjectNode();
        payload.put("firmwareChangeId", firmwareChangeId.toString());
        payload.put("artifactCanonicalId", artifact.toString());
        payload.put("score", score.score());
        payload.put("confidence", score.confidence());
        payload.put("estimate", true);
        payload.put("requiresHumanReview", true);
        payload.put("modelVersion", score.modelVersion());
        payload.set("factors", factorsJson(score.factors()));
        payload.set("citations", citationsJson(score.citations()));
        ObjectNode e = JSON.createObjectNode();
        e.put("eventId", EventIds.uuid5(EVENT_NAMESPACE, scoreId(tenant, firmwareChangeId).toString()).toString());
        e.put("eventType", "integration.risk.scored");
        e.put("version", 1);
        e.put("tenantId", tenant.toString());
        e.put("occurredAt", RFC3339_MILLIS.format(computedAt));
        e.set("payload", payload);
        return e;
    }

    static ArrayNode factorsJson(List<Factor> factors) {
        ArrayNode out = JSON.createArrayNode();
        for (Factor f : factors) {
            ObjectNode o = out.addObject();
            o.put("name", f.name());
            o.put("weight", f.weight());
            if (f.available()) {
                o.put("contribution", f.contribution());
            }
            o.put("available", f.available());
            ArrayNode ids = o.putArray("supportingIds");
            f.supportingIds().forEach(ids::add);
        }
        return out;
    }

    static ArrayNode citationsJson(List<Citation> citations) {
        ArrayNode out = JSON.createArrayNode();
        citations.forEach(c -> out.addObject().put("type", c.type()).put("id", c.id()));
        return out;
    }
}
