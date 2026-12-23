package com.autoreliance.configurationassurance.validation;

import com.autoreliance.configurationassurance.ConfigurationAssurancePersistence;
import com.autoreliance.configurationassurance.rules.RuleEngine;
import com.autoreliance.configurationassurance.rules.RuleInput;
import com.autoreliance.configurationassurance.rules.RuleSet;
import com.autoreliance.events.EventIds;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The `configuration` schema's snapshots, rule sets, and validation results (task 10.2), and the {@code config.validation.completed} event
 * built from a result. Every method runs on a connection already bound to the tenant ({@code app.tenant_id}); the tenant is still written
 * and filtered explicitly.
 */
public final class ValidationStore {

    static final String SCHEMA = ConfigurationAssurancePersistence.SCHEMA;
    static final UUID RESULT_NAMESPACE = UUID.fromString("e1a2b3c4-d5e6-4f70-8192-a3b4c5d6e7f8");
    static final UUID RULE_RESULT_NAMESPACE = UUID.fromString("f2b3c4d5-e6f7-4081-92a3-b4c5d6e7f809");
    static final UUID EVENT_NAMESPACE = UUID.fromString("a3c4d5e6-f708-4192-83a4-c5d6e7f8091a");
    static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    /** What started an evaluation: the contract's ValidationTrigger. */
    public record Trigger(String type, UUID impactResultId, UUID firmwareChangeId) {
        public static Trigger snapshot(boolean created) {
            return new Trigger(created ? "snapshot-created" : "snapshot-updated", null, null);
        }

        public static Trigger impact(UUID impactResultId, UUID firmwareChangeId) {
            return new Trigger("impact-computed", impactResultId, firmwareChangeId);
        }
    }

    private ValidationStore() {
    }

    public static String timestamp(Instant at) {
        return RFC3339_MILLIS.format(at);
    }

    // ------------------------------------------------------------------ snapshots

    /** Stores the snapshot unless the stored version is equal or newer; returns true when it was written. */
    public static boolean upsertSnapshot(Connection c, UUID tenant, RuleInput.Snapshot s, int version, UUID vehicle) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".configuration_snapshot (tenant_id, canonical_id, entity_version, "
                + "vehicle_canonical_id, region, artifact_ids) VALUES (?, ?, ?, ?, ?, ?::jsonb) ON CONFLICT (tenant_id, canonical_id) DO UPDATE SET "
                + "entity_version = EXCLUDED.entity_version, vehicle_canonical_id = EXCLUDED.vehicle_canonical_id, region = EXCLUDED.region, "
                + "artifact_ids = EXCLUDED.artifact_ids, updated_at = now() WHERE " + SCHEMA + ".configuration_snapshot.entity_version < EXCLUDED.entity_version")) {
            ps.setObject(1, tenant);
            ps.setObject(2, s.canonicalId());
            ps.setInt(3, version);
            ps.setObject(4, vehicle);
            ps.setString(5, s.region());
            ps.setString(6, JSON.writeValueAsString(s.artifactIds().stream().map(UUID::toString).toList()));
            return ps.executeUpdate() == 1;
        }
    }

    public static Optional<RuleInput.Snapshot> findSnapshot(Connection c, UUID tenant, UUID canonicalId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT region, artifact_ids::text FROM " + SCHEMA + ".configuration_snapshot WHERE tenant_id = ? "
                + "AND canonical_id = ?")) {
            ps.setObject(1, tenant);
            ps.setObject(2, canonicalId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                List<UUID> ids = new ArrayList<>();
                JSON.readTree(rs.getString(2)).forEach(n -> ids.add(UUID.fromString(n.asString())));
                return Optional.of(new RuleInput.Snapshot(canonicalId, rs.getString(1), ids));
            }
        }
    }

    // ------------------------------------------------------------------ rule sets

    /**
     * Makes {@code ruleSet} the tenant's active rule set (the one with the latest activation): a version not yet stored is stored and
     * activated; a stored version that is not the active one is activated again; the active version changes nothing.
     */
    public static void activate(Connection c, UUID tenant, RuleSet ruleSet) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT version FROM " + SCHEMA + ".rule_set WHERE tenant_id = ? AND activated_at IS NOT NULL "
                + "ORDER BY activated_at DESC, version LIMIT 1")) {
            ps.setObject(1, tenant);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && rs.getString(1).equals(ruleSet.version())) {
                    return;
                }
            }
        }
        ObjectNode definition = JSON.createObjectNode();
        ArrayNode rules = definition.putArray("rules");
        ruleSet.rules().forEach(r -> rules.addObject().put("ruleId", r.ruleId()).put("ruleCategory", r.ruleCategory()).put("enabled", r.enabled())
                .put("description", r.description()));
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".rule_set (tenant_id, version, definition_json, activated_at) "
                + "VALUES (?, ?, ?::jsonb, clock_timestamp()) ON CONFLICT (tenant_id, version) DO UPDATE SET activated_at = clock_timestamp()")) {
            ps.setObject(1, tenant);
            ps.setString(2, ruleSet.version());
            ps.setString(3, JSON.writeValueAsString(definition));
            ps.executeUpdate();
        }
    }

    // ------------------------------------------------------------------ results

    /** The id of the validation an inbound event starts: the same on a redelivery after a crash. */
    public static UUID resultId(UUID tenant, UUID eventId, UUID snapshot) {
        return EventIds.uuid5(RESULT_NAMESPACE, tenant + "|" + eventId + "|" + snapshot);
    }

    static UUID ruleResultId(UUID resultId, String ruleId) {
        return EventIds.uuid5(RULE_RESULT_NAMESPACE, resultId + "|" + ruleId);
    }

    /** Stores a validation and its rule results; returns false, writing nothing, when the result already exists. */
    public static boolean store(Connection c, UUID tenant, UUID resultId, UUID snapshot, RuleEngine.Evaluation evaluation, Instant at) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".config_validation_result (id, tenant_id, snapshot_canonical_id, "
                + "rule_set_version, overall_status, created_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING")) {
            ps.setObject(1, resultId);
            ps.setObject(2, tenant);
            ps.setObject(3, snapshot);
            ps.setString(4, evaluation.ruleSetVersion());
            ps.setString(5, evaluation.overallStatus());
            ps.setTimestamp(6, Timestamp.from(at));
            if (ps.executeUpdate() == 0) {
                return false;
            }
        }
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".config_validation_rule_result (id, tenant_id, result_id, rule_id, "
                + "rule_category, status, offending_entities, missing_data) VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb)")) {
            for (RuleEngine.RuleEvaluation r : evaluation.results()) {
                ps.setObject(1, ruleResultId(resultId, r.rule().id()));
                ps.setObject(2, tenant);
                ps.setObject(3, resultId);
                ps.setString(4, r.rule().id());
                ps.setString(5, r.rule().category());
                ps.setString(6, r.outcome().status());
                ps.setString(7, JSON.writeValueAsString(r.outcome().offending().stream().map(UUID::toString).toList()));
                ps.setString(8, JSON.writeValueAsString(r.outcome().missing()));
                ps.addBatch();
            }
            ps.executeBatch();
        }
        return true;
    }

    /** {@code config.validation.completed} for a stored validation (Req 7.4); the key is {tenantId}:{snapshotCanonicalId}. */
    public static ObjectNode completedEvent(UUID tenant, UUID resultId, UUID snapshot, RuleEngine.Evaluation evaluation, Trigger trigger, Instant at) {
        ObjectNode payload = JSON.createObjectNode();
        payload.put("validationResultId", resultId.toString());
        payload.put("snapshotCanonicalId", snapshot.toString());
        payload.put("ruleSetVersion", evaluation.ruleSetVersion());
        payload.put("overallStatus", evaluation.overallStatus());
        ArrayNode failed = payload.putArray("failedRuleIds");
        evaluation.failedRuleIds().forEach(failed::add);
        ArrayNode results = payload.putArray("ruleResults");
        for (RuleEngine.RuleEvaluation r : evaluation.results()) {
            ObjectNode o = results.addObject();
            o.put("ruleResultId", ruleResultId(resultId, r.rule().id()).toString());
            o.put("ruleId", r.rule().id());
            o.put("ruleCategory", r.rule().category());
            o.put("status", r.outcome().status());
            ArrayNode offending = o.putArray("offendingEntityCanonicalIds");
            r.outcome().offending().forEach(id -> offending.add(id.toString()));
            ArrayNode missing = o.putArray("missingData");
            r.outcome().missing().forEach(missing::add);
        }
        ObjectNode t = payload.putObject("trigger");
        t.put("type", trigger.type());
        if (trigger.impactResultId() != null) {
            t.put("impactResultId", trigger.impactResultId().toString());
            t.put("firmwareChangeId", trigger.firmwareChangeId().toString());
        }
        payload.put("evaluatedAt", timestamp(at));
        ObjectNode e = JSON.createObjectNode();
        e.put("eventId", EventIds.uuid5(EVENT_NAMESPACE, resultId.toString()).toString());
        e.put("eventType", "config.validation.completed");
        e.put("version", 1);
        e.put("tenantId", tenant.toString());
        e.put("occurredAt", timestamp(at));
        e.set("payload", payload);
        return e;
    }
}
