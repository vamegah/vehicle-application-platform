package com.autoreliance.integrationintelligence.impact;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.tenancy.graph.TenantGraph;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 9.4 Testcontainers tests (PostgreSQL and Neo4j) of the firmware.change.committed handler, run the way the inbox consumer runs it (one
 * transaction, app.tenant_id bound): the result is stored and the change marked computed; dependency.impact.computed is written to the
 * outbox with the contract's content and key; an artifact missing from the graph marks the change artifact-not-found and writes no event;
 * a second delivery writes nothing more; a change the context has not recorded is recorded from the event; tenant B sees none of tenant
 * A's rows. All data is fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class ImpactProjectionTest {

    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Instant AT = Instant.parse("2026-12-22T10:00:00.000Z");

    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    static Driver driver;
    static DependencyGraphRepository graph;
    static ImpactProjection projection;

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
        projection = new ImpactProjection(new ImpactAnalyzer(graph, 4), () -> AT);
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

    record Graph(UUID tenant, UUID fw, UUID ecu, UUID snapshot) {
    }

    /** FW -INSTALLED_ON-> ECU, SNAPSHOT -DEPENDS_ON-> FW. */
    static Graph graph() {
        Graph g = new Graph(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        graph.mergeNode(g.tenant(), DependencyGraph.FIRMWARE_VERSION, g.fw(), Map.of());
        graph.mergeNode(g.tenant(), DependencyGraph.ECU, g.ecu(), Map.of());
        graph.mergeNode(g.tenant(), DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), Map.of());
        graph.mergeRelationship(g.tenant(), DependencyGraph.FIRMWARE_VERSION, g.fw(), DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, g.ecu());
        graph.mergeRelationship(g.tenant(), DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), DependencyGraph.DEPENDS_ON,
                DependencyGraph.FIRMWARE_VERSION, g.fw());
        return g;
    }

    static FirmwareChanges.Change change(UUID artifact) {
        return new FirmwareChanges.Change(UUID.randomUUID(), artifact, "4.2.0", "4.2.1", "gateway", AT.minusSeconds(5), "fic-commit-1", null, "pending");
    }

    @Test
    void theImpactIsStoredAndPublishedWithTheContractsContent() throws Exception {
        Graph g = graph();
        FirmwareChanges.Change change = change(g.fw());
        record(g.tenant(), change);
        InboundEvent event = inbound(g.tenant(), change);
        apply(g.tenant(), event);

        assertThat(status(g.tenant(), change.id())).isEqualTo("computed");
        ObjectNode impact = findImpact(g.tenant(), change.id()).orElseThrow();
        assertThat(impact.get("impactResultId").asString()).isEqualTo(FirmwareChanges.impactResultId(g.tenant(), change.id()).toString());
        assertThat(impact.get("changedArtifactCanonicalId").asString()).isEqualTo(g.fw().toString());
        assertThat(impact.get("maxDepth").asInt()).isEqualTo(4);
        assertThat(impact.get("truncated").asBoolean()).isFalse();
        assertThat(impact.get("computedAt").asString()).isEqualTo("2026-12-22T10:00:00.000Z");
        assertThat(impact.get("affected")).hasSize(2);

        List<Row> rows = outbox(g.tenant());
        assertThat(rows).singleElement().satisfies(r -> {
            assertThat(r.topic()).isEqualTo("dependency.impact.computed");
            assertThat(r.partitionKey()).isEqualTo(g.tenant() + ":" + g.fw());
            JsonNode published = r.payload();
            EventValidator.validateOutbound(published);
            JsonNode p = published.get("payload");
            assertThat(p.get("firmwareChangeId").asString()).isEqualTo(change.id().toString());
            assertThat(p.get("impactResultId").asString()).isEqualTo(impact.get("impactResultId").asString());
            assertThat(p.get("affected")).as("the event lists what the API returns").isEqualTo(impact.get("affected"));
            JsonNode snapshot = null;
            for (JsonNode a : p.get("affected")) {
                if (a.get("canonicalId").asString().equals(g.snapshot().toString())) {
                    snapshot = a;
                }
            }
            assertThat(snapshot).isNotNull();
            assertThat(snapshot.get("entityType").asString()).isEqualTo("configuration-snapshot");
            assertThat(snapshot.get("depth").asInt()).isEqualTo(1);
            assertThat(snapshot.get("path").get(0).get("fromCanonicalId").asString()).isEqualTo(g.snapshot().toString());
            assertThat(snapshot.get("path").get(0).get("relationship").asString()).isEqualTo("depends-on");
        });
    }

    @Test
    void anArtifactMissingFromTheGraphPublishesNothing() throws Exception {
        UUID tenant = UUID.randomUUID();
        FirmwareChanges.Change change = change(UUID.randomUUID());
        record(tenant, change);
        apply(tenant, inbound(tenant, change));
        assertThat(status(tenant, change.id())).isEqualTo("artifact-not-found");
        assertThat(findImpact(tenant, change.id())).isEmpty();
        assertThat(outbox(tenant)).isEmpty();
    }

    @Test
    void aSecondDeliveryWritesNothingMore() throws Exception {
        Graph g = graph();
        FirmwareChanges.Change change = change(g.fw());
        record(g.tenant(), change);
        InboundEvent event = inbound(g.tenant(), change);
        apply(g.tenant(), event);
        apply(g.tenant(), event);
        assertThat(outbox(g.tenant())).hasSize(1);
    }

    @Test
    void aChangeTheContextHasNotRecordedIsRecordedFromTheEvent() throws Exception {
        Graph g = graph();
        FirmwareChanges.Change change = new FirmwareChanges.Change(UUID.randomUUID(), g.fw(), "1.0", "1.1", "connector", AT.minusSeconds(1), null,
                "fic-build-7", "pending");
        apply(g.tenant(), inbound(g.tenant(), change));
        FirmwareChanges.Change stored = inTenant(g.tenant(), c -> FirmwareChanges.find(c, g.tenant(), change.id())).orElseThrow();
        assertThat(stored.origin()).isEqualTo("connector");
        assertThat(stored.firmwareBuildId()).isEqualTo("fic-build-7");
        assertThat(stored.impactStatus()).isEqualTo("computed");
    }

    @Test
    void tenantBSeesNoneOfTenantAsResults() throws Exception {
        Graph g = graph();
        FirmwareChanges.Change change = change(g.fw());
        record(g.tenant(), change);
        apply(g.tenant(), inbound(g.tenant(), change));
        UUID b = UUID.randomUUID();
        assertThat(findImpact(b, change.id())).isEmpty();
        Optional<FirmwareChanges.Change> seenByB = inTenant(b, c -> FirmwareChanges.find(c, g.tenant(), change.id()));
        assertThat(seenByB).as("row-level security hides the row from B's transaction").isEmpty();
        assertThat(outbox(b)).isEmpty();
    }

    // ------------------------------------------------------------------ helpers

    @FunctionalInterface
    interface Work<T> {
        T run(Connection c) throws Exception;
    }

    static <T> T inTenant(UUID tenant, Work<T> work) throws Exception {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA))) {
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

    static void record(UUID tenant, FirmwareChanges.Change change) throws Exception {
        inTenant(tenant, c -> FirmwareChanges.insert(c, tenant, change, false));
    }

    static void apply(UUID tenant, InboundEvent event) throws Exception {
        inTenant(tenant, c -> {
            projection.handle(c, event);
            return null;
        });
    }

    static String status(UUID tenant, UUID id) throws Exception {
        return inTenant(tenant, c -> FirmwareChanges.find(c, tenant, id).orElseThrow().impactStatus());
    }

    static Optional<ObjectNode> findImpact(UUID tenant, UUID id) throws Exception {
        return inTenant(tenant, c -> FirmwareChanges.findImpact(c, tenant, id));
    }

    record Row(String topic, String partitionKey, JsonNode payload) {
    }

    static List<Row> outbox(UUID tenant) throws Exception {
        return inTenant(tenant, c -> {
            List<Row> rows = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT topic, partition_key, payload::text FROM " + SCHEMA + ".outbox WHERE tenant_id = ? "
                    + "AND event_type <> 'audit.event.recorded' ORDER BY created_at")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rows.add(new Row(rs.getString(1), rs.getString(2), JSON.readTree(rs.getString(3))));
                    }
                }
            }
            return rows;
        });
    }

    static InboundEvent inbound(UUID tenant, FirmwareChanges.Change change) {
        ObjectNode envelope = FirmwareChanges.committedEvent(tenant, change);
        EventValidator.validateOutbound(envelope);
        return new InboundEvent(envelope, UUID.fromString(envelope.get("eventId").asString()), tenant, "firmware.change.committed", 1,
                ImpactProjection.TOPIC, 0, 0L, tenant + ":" + change.artifactCanonicalId(),
                new TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null), Map.of());
    }
}
