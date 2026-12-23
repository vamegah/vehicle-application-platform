package com.autoreliance.configurationassurance.validation;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.configurationassurance.ConfigurationAssurancePersistence;
import com.autoreliance.configurationassurance.rules.RuleSet;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphNode;
import com.autoreliance.contracts.integration.v1.GraphRelationship;
import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.graphfacts.GraphFactsClient;
import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 10.2 integration tests on the bootstrapped PostgreSQL Testcontainer, with a test double for {@code GraphFactsClient} (the real
 * binding is task 10.6) and the handlers run the way the inbox consumer runs them (one transaction, app.tenant_id bound): a new snapshot is
 * stored and validated, and config.validation.completed is written to the outbox, validates against its own contract, and carries the
 * snapshot ID, the overall status, the failed rule IDs, and the rule-set version; an equal or older snapshot version changes nothing; an
 * impact event validates every listed snapshot it has stored and skips one it has not; a redelivered impact event publishes nothing more;
 * without graph facts every rule is not-evaluable with the reason; changing the disabled rules stores and activates a new rule-set version
 * and switching back reactivates the old one; tenant B sees nothing of tenant A's. All data is fictional; each test uses a fresh tenant.
 */
class ValidationIntegrationTest {

    static final String SCHEMA = ConfigurationAssurancePersistence.SCHEMA;
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Instant AT = Instant.parse("2026-12-24T09:00:00.000Z");
    static final java.util.concurrent.atomic.AtomicLong TICKS = new java.util.concurrent.atomic.AtomicLong();
    static final TraceContext TRACE = new TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null);

    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    final Map<UUID, Set<String>> disabled = new HashMap<>();

    @BeforeAll
    static void start() {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new ConfigurationAssurancePersistence().configurationFlyway(dataSource).migrate();
    }

    @AfterAll
    static void stop() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    // ------------------------------------------------------------------ a fixture graph and the test double

    record Fixture(UUID tenant, UUID snapshot, UUID fw, UUID ecu, UUID cal) {
    }

    static Fixture fixture() {
        return new Fixture(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
    }

    /** Facts in which CAL-001 passes and REGION-001 fails (the artifact is released for FIC-US only); the rest lack data. */
    static GraphFactsClient facts(Fixture f) {
        return request -> GetSnapshotGraphFactsResponse.newBuilder().setSnapshotCanonicalId(request.getSnapshotCanonicalId()).setGraphVersion(1)
                .addNodes(GraphNode.newBuilder().setCanonicalId(f.fw().toString()).setNodeType(NodeType.NODE_TYPE_SOFTWARE_ARTIFACT).setEntityVersion(1)
                        .putAttributes("calibrationId", "FICT-CAL-1").putAttributes("supportedRegions", "FIC-US"))
                .addNodes(GraphNode.newBuilder().setCanonicalId(f.ecu().toString()).setNodeType(NodeType.NODE_TYPE_ECU).setEntityVersion(1))
                .addNodes(GraphNode.newBuilder().setCanonicalId(f.cal().toString()).setNodeType(NodeType.NODE_TYPE_CALIBRATION_FILE).setEntityVersion(1)
                        .putAttributes("name", "FICT-CAL-1"))
                .addRelationships(rel(f.snapshot(), RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, f.fw()))
                .addRelationships(rel(f.fw(), RelationshipType.RELATIONSHIP_TYPE_INSTALLED_ON, f.ecu()))
                .addRelationships(rel(f.fw(), RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, f.cal())).build();
    }

    static GraphRelationship rel(UUID from, RelationshipType type, UUID to) {
        return GraphRelationship.newBuilder().setFromCanonicalId(from.toString()).setRelationshipType(type).setToCanonicalId(to.toString()).build();
    }

    SnapshotValidator validator(GraphFactsClient client) {
        // One second later per validation, so ORDER BY created_at follows the order of the validations (a fixed instant ties them and
        // leaves the order to the random ids).
        return new SnapshotValidator(client, t -> disabled.getOrDefault(t, Set.of()), () -> AT.plusSeconds(TICKS.getAndIncrement()));
    }

    // ------------------------------------------------------------------ the tests

    @Test
    void aNewSnapshotIsValidatedAndThePublishedEventMatchesTheContract() throws Exception {
        Fixture f = fixture();
        apply(f.tenant(), new SnapshotIdentityHandler(validator(facts(f))), identity(f, 1, "created"));

        List<JsonNode> events = events(f.tenant());
        assertThat(events).singleElement().satisfies(e -> {
            EventValidator.validateOutbound(e);
            JsonNode p = e.get("payload");
            assertThat(p.get("snapshotCanonicalId").asString()).isEqualTo(f.snapshot().toString());
            assertThat(p.get("overallStatus").asString()).isEqualTo("fail");
            assertThat(p.get("failedRuleIds")).extracting(JsonNode::asString).containsExactly("REGION-001");
            assertThat(p.get("ruleSetVersion").asString()).isEqualTo(RuleSet.effective(Set.of()).version());
            assertThat(p.get("trigger").get("type").asString()).isEqualTo("snapshot-created");
            assertThat(p.get("ruleResults")).hasSize(6);
            Map<String, String> status = new HashMap<>();
            p.get("ruleResults").forEach(r -> status.put(r.get("ruleId").asString(), r.get("status").asString()));
            assertThat(status).containsEntry("CAL-001", "pass").containsEntry("REGION-001", "fail").containsEntry("HW-001", "not-evaluable")
                    .containsEntry("PROG-001", "not-evaluable");
            JsonNode region = null;
            for (JsonNode r : p.get("ruleResults")) {
                if (r.get("ruleId").asString().equals("REGION-001")) {
                    region = r;
                }
            }
            assertThat(region.get("offendingEntityCanonicalIds")).extracting(JsonNode::asString).containsExactly(f.fw().toString());
        });
        assertThat(partitionKeys(f.tenant())).containsExactly(f.tenant() + ":" + f.snapshot());
        assertThat(count(f.tenant(), "config_validation_result")).isEqualTo(1);
        assertThat(count(f.tenant(), "config_validation_rule_result")).isEqualTo(6);
        assertThat(activeRuleSet(f.tenant())).isEqualTo(RuleSet.effective(Set.of()).version());
    }

    @Test
    void anEqualOrOlderSnapshotVersionChangesNothing() throws Exception {
        Fixture f = fixture();
        SnapshotIdentityHandler handler = new SnapshotIdentityHandler(validator(facts(f)));
        apply(f.tenant(), handler, identity(f, 2, "updated"));
        apply(f.tenant(), handler, identity(f, 2, "updated"));
        apply(f.tenant(), handler, identity(f, 1, "created"));
        assertThat(events(f.tenant())).hasSize(1).first().satisfies(e -> assertThat(e.get("payload").get("trigger").get("type").asString())
                .isEqualTo("snapshot-updated"));
        apply(f.tenant(), handler, identity(f, 3, "updated"));
        assertThat(events(f.tenant())).hasSize(2);
    }

    @Test
    void anImpactValidatesTheListedSnapshotsItHasAndSkipsTheOthers() throws Exception {
        Fixture f = fixture();
        apply(f.tenant(), new SnapshotIdentityHandler(validator(facts(f))), identity(f, 1, "created"));
        UUID unknown = UUID.randomUUID();
        UUID impactResult = UUID.randomUUID();
        UUID change = UUID.randomUUID();
        InboundEvent impact = impact(f.tenant(), impactResult, change, f.fw(), List.of(f.snapshot(), unknown), List.of(f.ecu()));
        ImpactHandler handler = new ImpactHandler(validator(facts(f)));
        apply(f.tenant(), handler, impact);
        apply(f.tenant(), handler, impact);
        List<JsonNode> events = events(f.tenant());
        assertThat(events).as("one for the snapshot event, one for the impact, none for the redelivery or the unknown snapshot").hasSize(2);
        JsonNode trigger = events.get(1).get("payload").get("trigger");
        EventValidator.validateOutbound(events.get(1));
        assertThat(trigger.get("type").asString()).isEqualTo("impact-computed");
        assertThat(trigger.get("impactResultId").asString()).isEqualTo(impactResult.toString());
        assertThat(trigger.get("firmwareChangeId").asString()).isEqualTo(change.toString());
        assertThat(events).extracting(e -> e.get("payload").get("snapshotCanonicalId").asString()).containsOnly(f.snapshot().toString());
    }

    @Test
    void withoutGraphFactsEveryRuleIsNotEvaluableWithTheReason() throws Exception {
        Fixture f = fixture();
        apply(f.tenant(), new SnapshotIdentityHandler(validator(new UnavailableGraphFactsClient())), identity(f, 1, "created"));
        JsonNode p = events(f.tenant()).get(0).get("payload");
        EventValidator.validateOutbound(events(f.tenant()).get(0));
        assertThat(p.get("overallStatus").asString()).isEqualTo("not-evaluable");
        assertThat(p.get("failedRuleIds")).isEmpty();
        assertThat(p.get("ruleResults")).allSatisfy(r -> {
            assertThat(r.get("status").asString()).isEqualTo("not-evaluable");
            assertThat(r.get("missingData").get(0).asString()).isEqualTo("graph-facts: graph facts unavailable (UNAVAILABLE)");
        });
    }

    @Test
    void changingTheDisabledRulesStoresAndActivatesANewVersionAndSwitchingBackReactivatesTheOld() throws Exception {
        Fixture f = fixture();
        SnapshotIdentityHandler handler = new SnapshotIdentityHandler(validator(facts(f)));
        String all = RuleSet.effective(Set.of()).version();
        apply(f.tenant(), handler, identity(f, 1, "created"));
        disabled.put(f.tenant(), Set.of("REGION-001"));
        apply(f.tenant(), handler, identity(f, 2, "updated"));
        String noRegion = RuleSet.effective(Set.of("REGION-001")).version();
        assertThat(activeRuleSet(f.tenant())).isEqualTo(noRegion);
        JsonNode second = events(f.tenant()).get(1).get("payload");
        assertThat(second.get("ruleSetVersion").asString()).isEqualTo(noRegion);
        assertThat(second.get("ruleResults")).hasSize(5);
        assertThat(second.get("overallStatus").asString()).isEqualTo("not-evaluable");
        disabled.remove(f.tenant());
        apply(f.tenant(), handler, identity(f, 3, "updated"));
        assertThat(activeRuleSet(f.tenant())).isEqualTo(all);
        assertThat(count(f.tenant(), "rule_set")).as("each version is stored once").isEqualTo(2);
        assertThat(resultVersions(f.tenant())).containsExactly(all, noRegion, all);
    }

    @Test
    void tenantBSeesNothingOfTenantAs() throws Exception {
        Fixture f = fixture();
        apply(f.tenant(), new SnapshotIdentityHandler(validator(facts(f))), identity(f, 1, "created"));
        UUID b = UUID.randomUUID();
        for (String table : List.of("configuration_snapshot", "config_validation_result", "config_validation_rule_result", "rule_set", "outbox")) {
            assertThat(count(b, table)).as(table).isZero();
        }
        InboundEvent impact = impact(b, UUID.randomUUID(), UUID.randomUUID(), f.fw(), List.of(f.snapshot()), List.of());
        apply(b, new ImpactHandler(validator(facts(f))), impact);
        assertThat(events(b)).as("tenant A's snapshot is unknown to tenant B").isEmpty();
    }

    // ------------------------------------------------------------------ events

    static InboundEvent identity(Fixture f, int version, String change) {
        ObjectNode e = JSON.createObjectNode();
        UUID eventId = UUID.randomUUID();
        e.put("eventId", eventId.toString()).put("eventType", "vehicle.identity.resolved").put("version", 1).put("tenantId", f.tenant().toString())
                .put("occurredAt", "2026-12-24T08:00:00.000Z");
        ObjectNode p = e.putObject("payload");
        p.put("canonicalId", f.snapshot().toString()).put("entityType", "configuration-snapshot").put("entityVersion", version).put("change", change)
                .put("resolvedAt", "2026-12-24T07:59:59Z");
        ObjectNode a = p.putObject("attributes");
        a.put("vehicleCanonicalId", UUID.randomUUID().toString()).put("region", "FIC-EU");
        a.putArray("softwareArtifactCanonicalIds").add(f.fw().toString());
        EventValidator.validateOutbound(e);
        return inbound(e, eventId, f.tenant(), SnapshotIdentityHandler.TOPIC, f.snapshot());
    }

    static InboundEvent impact(UUID tenant, UUID impactResult, UUID change, UUID artifact, List<UUID> snapshots, List<UUID> ecus) {
        ObjectNode e = JSON.createObjectNode();
        UUID eventId = UUID.randomUUID();
        e.put("eventId", eventId.toString()).put("eventType", "dependency.impact.computed").put("version", 1).put("tenantId", tenant.toString())
                .put("occurredAt", "2026-12-24T08:30:00.000Z");
        ObjectNode p = e.putObject("payload");
        p.put("impactResultId", impactResult.toString()).put("firmwareChangeId", change.toString()).put("changedArtifactCanonicalId", artifact.toString())
                .put("maxDepth", 4).put("truncated", false).put("computedAt", "2026-12-24T08:30:00.000Z");
        ArrayNode affected = p.putArray("affected");
        for (UUID s : snapshots) {
            ObjectNode o = affected.addObject().put("canonicalId", s.toString()).put("entityType", "configuration-snapshot").put("depth", 1);
            o.putArray("path").addObject().put("fromCanonicalId", s.toString()).put("relationship", "depends-on").put("toCanonicalId", artifact.toString());
        }
        for (UUID ecu : ecus) {
            ObjectNode o = affected.addObject().put("canonicalId", ecu.toString()).put("entityType", "ecu").put("depth", 1);
            o.putArray("path").addObject().put("fromCanonicalId", artifact.toString()).put("relationship", "installed-on").put("toCanonicalId", ecu.toString());
        }
        EventValidator.validateOutbound(e);
        return inbound(e, eventId, tenant, ImpactHandler.TOPIC, artifact);
    }

    static InboundEvent inbound(ObjectNode envelope, UUID eventId, UUID tenant, String topic, UUID key) {
        return new InboundEvent(envelope, eventId, tenant, envelope.get("eventType").asString(), 1, topic, 0, 0L, tenant + ":" + key, TRACE, Map.of());
    }

    // ------------------------------------------------------------------ database helpers

    @FunctionalInterface
    interface Work<T> {
        T run(Connection c) throws Exception;
    }

    static <T> T inTenant(UUID tenant, Work<T> work) throws Exception {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                ps.setString(1, tenant.toString());
                ps.executeQuery().close();
            }
            T out = work.run(c);
            c.commit();
            return out;
        }
    }

    static void apply(UUID tenant, EventHandler handler, InboundEvent event) throws Exception {
        inTenant(tenant, c -> {
            handler.handle(c, event);
            return null;
        });
    }

    static List<JsonNode> events(UUID tenant) throws Exception {
        return inTenant(tenant, c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM " + SCHEMA + ".outbox WHERE tenant_id = ? "
                    + "AND event_type = 'config.validation.completed' ORDER BY created_at, id")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(JSON.readTree(rs.getString(1)));
                    }
                }
            }
            out.sort(java.util.Comparator.comparing((JsonNode n) -> n.get("payload").get("evaluatedAt").asString()));
            return out;
        });
    }

    static List<String> partitionKeys(UUID tenant) throws Exception {
        return inTenant(tenant, c -> {
            List<String> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT partition_key FROM " + SCHEMA + ".outbox WHERE tenant_id = ?")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(rs.getString(1));
                    }
                }
            }
            return out;
        });
    }

    static long count(UUID tenant, String table) throws Exception {
        return inTenant(tenant, c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM " + SCHEMA + "." + table + " WHERE tenant_id = ?")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getLong(1);
                }
            }
        });
    }

    static String activeRuleSet(UUID tenant) throws Exception {
        return inTenant(tenant, c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT version FROM " + SCHEMA + ".rule_set WHERE tenant_id = ? AND activated_at IS NOT NULL "
                    + "ORDER BY activated_at DESC LIMIT 1")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? rs.getString(1) : null;
                }
            }
        });
    }

    static List<String> resultVersions(UUID tenant) throws Exception {
        return inTenant(tenant, c -> {
            List<String> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT rule_set_version FROM " + SCHEMA + ".config_validation_result WHERE tenant_id = ? "
                    + "ORDER BY created_at, id")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(rs.getString(1));
                    }
                }
            }
            return out;
        });
    }
}
