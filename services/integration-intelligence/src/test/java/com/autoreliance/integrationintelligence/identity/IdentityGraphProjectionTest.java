package com.autoreliance.integrationintelligence.identity;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.DeadLetterRecords;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.tenancy.graph.TenantCypher;
import com.autoreliance.tenancy.graph.TenantGraph;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 9.2 Testcontainers tests (PostgreSQL and Neo4j) of the identity consumer's handler and retry sweeper: nodes and relationships are
 * created; an equal or older version is a no-op; duplicate and out-of-order delivery end in the state of in-order delivery; a snapshot
 * that names an unknown artifact is held, released when the artifact arrives, and dead-lettered after the attempt limit; tenants stay
 * apart. The handler runs the way the inbox consumer runs it (one transaction, app.tenant_id bound). Each test uses its own random tenants,
 * so the shared containers need no cleanup. All data is fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class IdentityGraphProjectionTest {

    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;

    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    static Driver driver;
    static DependencyGraphRepository graph;
    static IdentityGraphProjection projection;

    @BeforeAll
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new IntegrationIntelligencePersistence().integrationFlyway(dataSource).migrate();
        driver = GraphDatabase.driver(Neo4jTestGraph.shared().getBoltUrl(), AuthTokens.basic("neo4j", Neo4jTestGraph.password()));
        new DependencyGraphSchema(driver).apply();
        graph = new DependencyGraphRepository(new TenantGraph(driver));
        projection = new IdentityGraphProjection(graph);
    }

    @AfterAll
    static void stop() {
        if (driver != null) {
            driver.close();
        }
        if (dataSource != null) {
            dataSource.close();
        }
    }

    // ------------------------------------------------------------------ node and relationship creation

    @Test
    void anArtifactCreatesItsNodesAndRelationshipsAndASnapshotDependsOnIt() throws Exception {
        UUID t = UUID.randomUUID();
        UUID fw = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        apply(t, artifact(t, fw, 1, "FIC-ECU-BRAKE", "4.2.1", "FIC-CAL-0099"));
        apply(t, snapshot(t, snap, 1, "FIC-EU", fw));

        assertThat(graph.find(t, DependencyGraph.FIRMWARE_VERSION, fw)).get().satisfies(n -> {
            assertThat(n.properties()).containsEntry("name", "4.2.1").containsEntry("ecu", "FIC-ECU-BRAKE").containsEntry("version", 1L);
        });
        UUID ecu = IdentityGraphProjection.derivedId(t, DependencyGraph.ECU, "FIC-ECU-BRAKE");
        UUID cal = IdentityGraphProjection.derivedId(t, DependencyGraph.CALIBRATION_FILE, "FIC-CAL-0099");
        assertThat(graph.find(t, DependencyGraph.ECU, ecu)).isPresent();
        assertThat(graph.find(t, DependencyGraph.CALIBRATION_FILE, cal)).isPresent();
        assertThat(signature(t)).containsExactlyInAnyOrder(
                "N ConfigurationSnapshot FIC-EU 1", "N FirmwareVersion 4.2.1 1", "N Ecu FIC-ECU-BRAKE 1", "N CalibrationFile FIC-CAL-0099 1",
                "R FirmwareVersion 4.2.1 INSTALLED_ON Ecu FIC-ECU-BRAKE", "R FirmwareVersion 4.2.1 CALIBRATED_BY CalibrationFile FIC-CAL-0099",
                "R ConfigurationSnapshot FIC-EU DEPENDS_ON FirmwareVersion 4.2.1");
        assertThat(rawNodeCount(t)).as("exactly the four nodes, each tenant-labelled").isEqualTo(4);
    }

    @Test
    void oneEcuIsOneNodeAcrossArtifacts() throws Exception {
        UUID t = UUID.randomUUID();
        apply(t, artifact(t, UUID.randomUUID(), 1, "FIC-ECU-BRAKE", "4.2.1", "FIC-CAL-1"));
        apply(t, artifact(t, UUID.randomUUID(), 1, "FIC-ECU-BRAKE", "4.2.2", "FIC-CAL-2"));
        assertThat(signature(t).stream().filter(s -> s.startsWith("N Ecu"))).containsExactly("N Ecu FIC-ECU-BRAKE 1");
        assertThat(signature(t).stream().filter(s -> s.contains("INSTALLED_ON"))).hasSize(2);
    }

    @Test
    void vehicleAndComponentEventsChangeNothing() throws Exception {
        UUID t = UUID.randomUUID();
        apply(t, other(t, UUID.randomUUID(), "vehicle"));
        apply(t, other(t, UUID.randomUUID(), "component-instance"));
        assertThat(rawNodeCount(t)).isZero();
    }

    // ------------------------------------------------------------------ versions, duplicates, order

    @Test
    void anEqualOrOlderVersionIsANoOp() throws Exception {
        UUID t = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        UUID fw = UUID.randomUUID();
        apply(t, artifact(t, fw, 1, "E", "1.0", "C"));
        apply(t, snapshot(t, snap, 3, "FIC-EU", fw));
        Set<String> before = signature(t);
        apply(t, snapshot(t, snap, 3, "CHANGED-EQUAL", fw));
        apply(t, snapshot(t, snap, 2, "CHANGED-OLDER", fw));
        apply(t, artifact(t, fw, 1, "E", "1.0-changed", "C"));
        assertThat(signature(t)).isEqualTo(before);
        apply(t, snapshot(t, snap, 4, "FIC-EU-V4", fw));
        assertThat(signature(t)).contains("N ConfigurationSnapshot FIC-EU-V4 4").doesNotContain("N ConfigurationSnapshot FIC-EU 3");
    }

    @Test
    void duplicateAndOutOfOrderDeliveryEndInTheStateOfInOrderDelivery() throws Exception {
        UUID inOrder = UUID.randomUUID();
        UUID shuffled = UUID.randomUUID();
        UUID fw1 = UUID.fromString("00000000-0000-4000-8000-000000000001");
        UUID fw2 = UUID.fromString("00000000-0000-4000-8000-000000000002");
        UUID snap = UUID.fromString("00000000-0000-4000-8000-0000000000aa");
        // In order: both artifacts, snapshot v1 over fw1 and fw2, then v2 over fw2 only, then v3 over fw1 only.
        apply(inOrder, artifact(inOrder, fw1, 1, "ECU-1", "1.0", "CAL-1"));
        apply(inOrder, artifact(inOrder, fw2, 1, "ECU-2", "2.0", "CAL-2"));
        apply(inOrder, snapshot(inOrder, snap, 1, "R1", fw1, fw2));
        apply(inOrder, snapshot(inOrder, snap, 2, "R2", fw2));
        apply(inOrder, snapshot(inOrder, snap, 3, "R3", fw1));
        // Shuffled with duplicates: v3 first, v1 and v2 late, the artifacts last and twice.
        apply(shuffled, snapshot(shuffled, snap, 3, "R3", fw1));
        apply(shuffled, snapshot(shuffled, snap, 1, "R1", fw1, fw2));
        apply(shuffled, snapshot(shuffled, snap, 2, "R2", fw2));
        apply(shuffled, artifact(shuffled, fw2, 1, "ECU-2", "2.0", "CAL-2"));
        apply(shuffled, artifact(shuffled, fw1, 1, "ECU-1", "1.0", "CAL-1"));
        apply(shuffled, artifact(shuffled, fw1, 1, "ECU-1", "1.0", "CAL-1"));
        apply(shuffled, snapshot(shuffled, snap, 3, "R3", fw1));

        assertThat(signature(shuffled)).isEqualTo(signature(inOrder));
        assertThat(signature(shuffled)).contains("N ConfigurationSnapshot R3 3", "R ConfigurationSnapshot R3 DEPENDS_ON FirmwareVersion 1.0")
                .noneMatch(s -> s.contains("DEPENDS_ON FirmwareVersion 2.0"));
        assertThat(pending(shuffled)).as("nothing stays held").isZero();
    }

    @Test
    void aNewerSnapshotReplacesItsWholeRelationshipSet() throws Exception {
        UUID t = UUID.randomUUID();
        UUID fw1 = UUID.randomUUID();
        UUID fw2 = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        apply(t, artifact(t, fw1, 1, "E1", "1.0", "C1"));
        apply(t, artifact(t, fw2, 1, "E2", "2.0", "C2"));
        apply(t, snapshot(t, snap, 1, "R", fw1, fw2));
        assertThat(signature(t).stream().filter(s -> s.contains("DEPENDS_ON"))).hasSize(2);
        apply(t, snapshot(t, snap, 2, "R", fw2));
        assertThat(signature(t).stream().filter(s -> s.contains("DEPENDS_ON"))).containsExactly("R ConfigurationSnapshot R DEPENDS_ON FirmwareVersion 2.0");
    }

    // ------------------------------------------------------------------ retry buffer and dead letters

    @Test
    void aSnapshotWithAnUnknownArtifactIsHeldAndReleasedWhenTheArtifactArrives() throws Exception {
        UUID t = UUID.randomUUID();
        UUID known = UUID.randomUUID();
        UUID later = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        apply(t, artifact(t, known, 1, "E1", "1.0", "C1"));
        apply(t, snapshot(t, snap, 1, "R", known, later));
        assertThat(graph.find(t, DependencyGraph.CONFIGURATION_SNAPSHOT, snap)).as("nothing is written for a held snapshot").isEmpty();
        assertThat(pending(t)).isEqualTo(1);

        apply(t, artifact(t, later, 1, "E2", "2.0", "C2"));
        assertThat(pending(t)).isZero();
        assertThat(signature(t)).contains("R ConfigurationSnapshot R DEPENDS_ON FirmwareVersion 1.0", "R ConfigurationSnapshot R DEPENDS_ON FirmwareVersion 2.0");
    }

    @Test
    void aHeldSnapshotIsReplacedByANewerVersionAndARedeliveryKeepsItsAttempts() throws Exception {
        UUID t = UUID.randomUUID();
        UUID missing = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        InboundEvent v1 = snapshot(t, snap, 1, "R", missing);
        apply(t, v1);
        sweeper(t, 5, mockProducer()).sweep();
        assertThat(attempts(t)).isEqualTo(1);
        apply(t, v1);
        assertThat(attempts(t)).as("a redelivery does not reset the count").isEqualTo(1);
        apply(t, snapshot(t, snap, 2, "R2", missing));
        assertThat(pending(t)).isEqualTo(1);
        assertThat(attempts(t)).as("a newer version starts again").isZero();
    }

    @Test
    void anUnresolvedSnapshotGoesToTheDeadLetterTopicAfterTheLimit() throws Exception {
        UUID t = UUID.randomUUID();
        UUID missing = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        InboundEvent held = snapshot(t, snap, 1, "R", missing);
        apply(t, held);
        MockProducer<String, byte[]> producer = mockProducer();
        IdentityRetrySweeper sweeper = sweeper(t, 3, producer);

        sweeper.sweep();
        sweeper.sweep();
        assertThat(producer.history()).as("not before the limit").isEmpty();
        assertThat(pending(t)).isEqualTo(1);

        sweeper.sweep();
        assertThat(pending(t)).as("the row leaves the buffer").isZero();
        assertThat(producer.history()).hasSize(1);
        ProducerRecord<String, byte[]> sent = producer.history().get(0);
        assertThat(sent.topic()).isEqualTo("dlt.integration-intelligence-identity");
        assertThat(sent.key()).isEqualTo(held.key());
        JsonNode record = JSON.readTree(sent.value());
        assertThat(DeadLetterRecords.errors(record)).isEmpty();
        assertThat(record.get("tenantId").asString()).isEqualTo(t.toString());
        assertThat(record.get("failureKind").asString()).isEqualTo("unknown-reference");
        assertThat(record.get("failureReason").asString()).contains(missing.toString());
        assertThat(record.get("originalEventId").asString()).isEqualTo(held.eventId().toString());
        assertThat(JSON.readTree(record.get("originalValue").asString()).get("payload").get("canonicalId").asString()).isEqualTo(snap.toString());
        assertThat(graph.find(t, DependencyGraph.CONFIGURATION_SNAPSHOT, snap)).isEmpty();
    }

    @Test
    void theSweeperAppliesAHeldSnapshotWhoseArtifactArrivedOutOfBand() throws Exception {
        UUID t = UUID.randomUUID();
        UUID fw = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        apply(t, snapshot(t, snap, 1, "R", fw));
        // The artifact reaches the graph without going through the handler (for example another partition's consumer wrote it first).
        graph.mergeNodeIfNewer(t, DependencyGraph.FIRMWARE_VERSION, fw, 1, Map.of("name", "1.0", "ecu", "E", "calibrationId", "C"));
        MockProducer<String, byte[]> producer = mockProducer();
        sweeper(t, 3, producer).sweep();
        assertThat(pending(t)).isZero();
        assertThat(producer.history()).isEmpty();
        assertThat(graph.find(t, DependencyGraph.CONFIGURATION_SNAPSHOT, snap)).isPresent();
    }

    // ------------------------------------------------------------------ tenants

    @Test
    void anArtifactOfAnotherTenantDoesNotResolveAReference() throws Exception {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID fw = UUID.randomUUID();
        UUID snap = UUID.randomUUID();
        apply(b, artifact(b, fw, 1, "E", "1.0", "C"));
        apply(a, snapshot(a, snap, 1, "R", fw));
        assertThat(pending(a)).isEqualTo(1);
        assertThat(graph.find(a, DependencyGraph.CONFIGURATION_SNAPSHOT, snap)).isEmpty();
        assertThat(signature(a)).isEmpty();
        assertThat(pending(b)).isZero();
        assertThat(signature(b)).as("tenant B keeps its own artifact graph").hasSize(5).anyMatch(s -> s.startsWith("N FirmwareVersion"));
    }

    @Test
    void theHeldRowsAreTenantScopedByRowLevelSecurity() throws Exception {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        apply(a, snapshot(a, UUID.randomUUID(), 1, "R", UUID.randomUUID()));
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            bind(c, b);
            assertThat(new HeldIdentityEvents().count(c, a)).as("tenant B's connection sees none of tenant A's rows").isZero();
            c.rollback();
        }
    }

    // ------------------------------------------------------------------ helpers

    static Connection connect() throws Exception {
        return DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA));
    }

    static void bind(Connection c, UUID tenant) throws Exception {
        try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
            ps.setString(1, tenant.toString());
            ps.executeQuery().close();
        }
    }

    /** Runs the handler the way the inbox consumer does: one transaction, the tenant bound. */
    static void apply(UUID tenant, InboundEvent event) throws Exception {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            bind(c, tenant);
            projection.handle(c, event);
            c.commit();
        }
    }

    /** Kafka 4 has no constructor without a partitioner; this one sends every record to partition 0 of its topic. */
    static MockProducer<String, byte[]> mockProducer() {
        return new MockProducer<>(true, new org.apache.kafka.clients.producer.Partitioner() {
            @Override
            public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, org.apache.kafka.common.Cluster cluster) {
                return 0;
            }

            @Override
            public void close() {
            }

            @Override
            public void configure(Map<String, ?> configs) {
            }
        }, new StringSerializer(), new ByteArraySerializer());
    }

    static IdentityRetrySweeper sweeper(UUID tenant, int maxAttempts, MockProducer<String, byte[]> producer) {
        return new IdentityRetrySweeper(dataSource, projection, () -> Set.of(tenant), producer, maxAttempts, Duration.ofSeconds(5));
    }

    static long pending(UUID tenant) throws Exception {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            bind(c, tenant);
            return new HeldIdentityEvents().count(c, tenant);
        }
    }

    static int attempts(UUID tenant) throws Exception {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            bind(c, tenant);
            try (PreparedStatement ps = c.prepareStatement("SELECT attempts FROM " + HeldIdentityEvents.TABLE + " WHERE tenant_id = ?")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getInt(1);
                }
            }
        }
    }

    static long rawNodeCount(UUID tenant) {
        try (Session s = driver.session()) {
            return s.run("MATCH (n:`" + TenantCypher.tenantLabel(tenant) + "`) WHERE n.tenantId = $t RETURN count(n) AS n", Map.of("t", tenant.toString()))
                    .single().get("n").asLong();
        }
    }

    /** The tenant's graph as comparable lines: nodes by label, name (or region), and version; relationships by their end nodes. */
    static Set<String> signature(UUID tenant) {
        Set<String> out = new TreeSet<>();
        String label = TenantCypher.tenantLabel(tenant);
        try (Session s = driver.session()) {
            s.run("MATCH (n:`" + label + "`) RETURN [l IN labels(n) WHERE NOT l STARTS WITH 'Tenant_'][0] AS l, coalesce(n.name, n.region) AS k, n.version AS v")
                    .forEachRemaining(r -> out.add("N " + r.get("l").asString() + " " + r.get("k").asString() + " " + r.get("v").asLong()));
            s.run("MATCH (a:`" + label + "`)-[r]->(b:`" + label + "`) RETURN [l IN labels(a) WHERE NOT l STARTS WITH 'Tenant_'][0] AS al, "
                    + "coalesce(a.name, a.region) AS ak, type(r) AS t, [l IN labels(b) WHERE NOT l STARTS WITH 'Tenant_'][0] AS bl, "
                    + "coalesce(b.name, b.region) AS bk").forEachRemaining(r -> out.add("R " + r.get("al").asString() + " " + r.get("ak").asString() + " "
                            + r.get("t").asString() + " " + r.get("bl").asString() + " " + r.get("bk").asString()));
        }
        return out;
    }

    static InboundEvent artifact(UUID tenant, UUID canonicalId, int version, String ecu, String firmware, String calibration) {
        ObjectNode attributes = JSON.createObjectNode().put("ecu", ecu).put("firmwareVersion", firmware).put("calibrationId", calibration);
        return event(tenant, canonicalId, "software-artifact", version, attributes);
    }

    static InboundEvent snapshot(UUID tenant, UUID canonicalId, int version, String region, UUID... artifacts) {
        ObjectNode attributes = JSON.createObjectNode().put("vehicleCanonicalId", UUID.nameUUIDFromBytes(("veh" + canonicalId).getBytes()).toString())
                .put("region", region);
        ArrayNode ids = attributes.putArray("softwareArtifactCanonicalIds");
        for (UUID a : artifacts) {
            ids.add(a.toString());
        }
        return event(tenant, canonicalId, "configuration-snapshot", version, attributes);
    }

    static InboundEvent other(UUID tenant, UUID canonicalId, String entityType) {
        return event(tenant, canonicalId, entityType, 1, JSON.createObjectNode().put("note", "fictional"));
    }

    static InboundEvent event(UUID tenant, UUID canonicalId, String entityType, int version, ObjectNode attributes) {
        UUID eventId = UUID.randomUUID();
        ObjectNode envelope = JSON.createObjectNode();
        envelope.put("eventId", eventId.toString()).put("eventType", IdentityGraphProjection.TOPIC).put("version", 1)
                .put("tenantId", tenant.toString()).put("occurredAt", "2026-12-21T09:00:00.000Z");
        ObjectNode payload = envelope.putObject("payload");
        payload.put("canonicalId", canonicalId.toString()).put("entityType", entityType).put("entityVersion", version).put("change", "updated")
                .put("resolvedAt", "2026-12-21T08:59:59Z");
        payload.set("attributes", attributes);
        String key = tenant + ":" + canonicalId;
        return new InboundEvent(envelope, eventId, tenant, IdentityGraphProjection.TOPIC, 1, IdentityGraphProjection.TOPIC, 0, 0L, key,
                new TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null), Map.of());
    }
}
