package com.autoreliance.integrationintelligence.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository.GraphNode;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository.Reached;
import com.autoreliance.tenancy.graph.TenantGraph;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.exceptions.ClientException;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Task 9.1: the Dependency_Graph schema and the tenant-scoped repository against Neo4j 5 Community (the image of platform/docker-compose.yml).
 * The constraints exist once per label, are created idempotently, refuse a second node with the same (tenantId, canonicalId), and allow the
 * same canonicalId in two tenants. Tenant B cannot read, update, connect to, or traverse to tenant A's nodes, even across a stray edge
 * written around the builder. All tenants and entities are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class DependencyGraphRepositoryTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final UUID ECU = UUID.fromString("11111111-1111-4111-8111-111111111111");
    static final UUID FW = UUID.fromString("22222222-2222-4222-8222-222222222222");
    static final UUID CAL = UUID.fromString("33333333-3333-4333-8333-333333333333");
    static final UUID SENSOR = UUID.fromString("44444444-4444-4444-8444-444444444444");

    static Driver driver;
    static DependencyGraphRepository repo;

    @BeforeAll
    static void start() throws Exception {
        var neo4j = Neo4jTestGraph.shared();
        driver = GraphDatabase.driver(neo4j.getBoltUrl(), AuthTokens.basic("neo4j", Neo4jTestGraph.password()));
        new DependencyGraphSchema(driver).apply();
        repo = new DependencyGraphRepository(new TenantGraph(driver));
    }

    @AfterAll
    static void stop() {
        if (driver != null) {
            driver.close();
        }
    }

    @BeforeEach
    void clean() {
        try (Session s = driver.session()) {
            s.run("MATCH (n) DETACH DELETE n").consume();
        }
    }

    static List<Record> run(String cypher, Map<String, Object> params) {
        try (Session s = driver.session()) {
            return s.run(cypher, params).list();
        }
    }

    @Test
    void eachLabelHasOneUniquenessConstraintOnTenantAndCanonicalIdAndApplyingAgainChangesNothing() {
        new DependencyGraphSchema(driver).apply();
        new DependencyGraphSchema(driver).apply();
        Map<String, List<Object>> found = new HashMap<>();
        for (Record r : run("SHOW CONSTRAINTS YIELD name, type, labelsOrTypes, properties", Map.of())) {
            assertThat(r.get("type").asString()).isEqualTo("UNIQUENESS");
            found.put(r.get("labelsOrTypes").asList().get(0).toString(), r.get("properties").asList());
            assertThat(r.get("name").asString()).isEqualTo(DependencyGraphSchema.constraintName(r.get("labelsOrTypes").asList().get(0).toString()));
        }
        assertThat(found.keySet()).containsExactlyInAnyOrderElementsOf(DependencyGraph.LABELS);
        found.values().forEach(p -> assertThat(p).containsExactly("tenantId", "canonicalId"));
        // Each constraint brings its range index on (tenantId, canonicalId).
        List<Record> indexes = run("SHOW INDEXES YIELD type, labelsOrTypes, properties, owningConstraint WHERE owningConstraint IS NOT NULL", Map.of());
        assertThat(indexes).hasSize(DependencyGraph.LABELS.size());
        indexes.forEach(i -> assertThat(i.get("properties").asList()).containsExactly("tenantId", "canonicalId"));
    }

    @Test
    void aSecondNodeWithTheSameTenantAndCanonicalIdIsRefusedByTheDatabase() {
        repo.mergeNode(A, DependencyGraph.ECU, ECU, Map.of("name", "fictional ECU"));
        assertThatThrownBy(() -> run("CREATE (:Ecu {tenantId: $t, canonicalId: $c})", Map.of("t", A.toString(), "c", ECU.toString())))
                .isInstanceOf(ClientException.class).hasMessageContaining("already exists");
    }

    @Test
    void theSameCanonicalIdInTwoTenantsIsTwoNodes() {
        repo.mergeNode(A, DependencyGraph.ECU, ECU, Map.of("name", "ECU of A"));
        repo.mergeNode(B, DependencyGraph.ECU, ECU, Map.of("name", "ECU of B"));
        assertThat(run("MATCH (n:Ecu {canonicalId: $c}) RETURN n", Map.of("c", ECU.toString()))).hasSize(2);
        assertThat(repo.find(A, DependencyGraph.ECU, ECU)).map(GraphNode::properties).hasValue(Map.of("name", "ECU of A"));
        assertThat(repo.find(B, DependencyGraph.ECU, ECU)).map(GraphNode::properties).hasValue(Map.of("name", "ECU of B"));
    }

    @Test
    void mergeNodeWritesTheTenantLabelAndPropertyAndMergesOnCanonicalId() {
        GraphNode first = repo.mergeNode(A, DependencyGraph.FIRMWARE_VERSION, FW, Map.of("version", 1L, "name", "fw 1.0"));
        GraphNode second = repo.mergeNode(A, DependencyGraph.FIRMWARE_VERSION, FW, Map.of("version", 2L));
        assertThat(first.label()).isEqualTo(DependencyGraph.FIRMWARE_VERSION);
        assertThat(second.properties()).containsEntry("version", 2L).containsEntry("name", "fw 1.0").doesNotContainKey("tenantId");
        List<Record> raw = run("MATCH (n:FirmwareVersion {canonicalId: $c}) RETURN n.tenantId AS t, labels(n) AS l", Map.of("c", FW.toString()));
        assertThat(raw).hasSize(1);
        assertThat(raw.get(0).get("t").asString()).isEqualTo(A.toString());
        assertThat(raw.get(0).get("l").asList()).contains("FirmwareVersion", "Tenant_" + A.toString().replace('-', '_'));
        assertThatThrownBy(() -> repo.mergeNode(A, DependencyGraph.ECU, ECU, Map.of("canonicalId", "x"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> repo.mergeNode(A, "Vehicle", ECU, Map.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void tenantBCannotReadUpdateOrConnectToTenantAsNodes() {
        repo.mergeNode(A, DependencyGraph.ECU, ECU, Map.of("name", "ECU of A"));
        repo.mergeNode(A, DependencyGraph.FIRMWARE_VERSION, FW, Map.of());
        repo.mergeNode(B, DependencyGraph.SENSOR, SENSOR, Map.of());
        assertThat(repo.find(B, DependencyGraph.ECU, ECU)).isEmpty();
        assertThat(repo.mergeRelationship(B, DependencyGraph.SENSOR, SENSOR, DependencyGraph.COMMUNICATES_WITH, DependencyGraph.ECU, ECU))
                .as("B cannot connect to A's node").isFalse();
        assertThat(repo.mergeRelationship(B, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ECU))
                .as("B cannot connect two of A's nodes").isFalse();
        repo.mergeNode(B, DependencyGraph.ECU, ECU, Map.of("name", "ECU of B"));
        assertThat(repo.find(A, DependencyGraph.ECU, ECU)).map(GraphNode::properties).hasValue(Map.of("name", "ECU of A"));
        assertThat(run("MATCH ()-[r]->() RETURN r", Map.of())).isEmpty();
    }

    @Test
    void aTraversalReachesOnlyTheTenantsOwnNodesEvenAcrossAStrayEdge() {
        for (UUID t : List.of(A, B)) {
            repo.mergeNode(t, DependencyGraph.ECU, ECU, Map.of());
            repo.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, FW, Map.of());
            repo.mergeNode(t, DependencyGraph.CALIBRATION_FILE, CAL, Map.of());
            assertThat(repo.mergeRelationship(t, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ECU)).isTrue();
            assertThat(repo.mergeRelationship(t, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.CALIBRATED_BY, DependencyGraph.CALIBRATION_FILE, CAL)).isTrue();
        }
        repo.mergeNode(B, DependencyGraph.SENSOR, SENSOR, Map.of());
        // A stray edge from A's ECU to B's sensor, written around the builder (a bug or bad data).
        run("MATCH (a:Ecu {tenantId: $a, canonicalId: $e}), (b:Sensor {tenantId: $b, canonicalId: $s}) CREATE (a)-[:COMMUNICATES_WITH {tenantId: $a}]->(b)",
                Map.of("a", A.toString(), "b", B.toString(), "e", ECU.toString(), "s", SENSOR.toString()));
        List<Reached> fromA = repo.neighborhood(A, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.RELATIONSHIP_TYPES, 3, 100);
        assertThat(fromA).extracting(r -> r.node().canonicalId()).containsExactlyInAnyOrder(ECU, CAL);
        assertThat(fromA).allSatisfy(r -> assertThat(r.depth()).isEqualTo(1));
        assertThat(repo.neighborhood(A, DependencyGraph.ECU, ECU, Set.of(DependencyGraph.COMMUNICATES_WITH), 3, 100)).as("the stray edge is not followed").isEmpty();
        assertThat(repo.neighborhood(B, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.RELATIONSHIP_TYPES, 3, 100))
                .extracting(r -> r.node().canonicalId()).containsExactlyInAnyOrder(ECU, CAL);
    }

    @Test
    void aTraversalReportsTheFewestHopsAndRespectsTheDepthBound() {
        repo.mergeNode(A, DependencyGraph.CLOUD_SERVICE, SENSOR, Map.of());
        repo.mergeNode(A, DependencyGraph.ECU, ECU, Map.of());
        repo.mergeNode(A, DependencyGraph.FIRMWARE_VERSION, FW, Map.of());
        repo.mergeRelationship(A, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ECU);
        repo.mergeRelationship(A, DependencyGraph.ECU, ECU, DependencyGraph.COMMUNICATES_WITH, DependencyGraph.CLOUD_SERVICE, SENSOR);
        assertThat(repo.neighborhood(A, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.RELATIONSHIP_TYPES, 1, 100))
                .extracting(r -> r.node().canonicalId()).containsExactly(ECU);
        List<Reached> two = repo.neighborhood(A, DependencyGraph.FIRMWARE_VERSION, FW, DependencyGraph.RELATIONSHIP_TYPES, 2, 100);
        assertThat(two).extracting(r -> r.node().canonicalId() + "@" + r.depth()).containsExactlyInAnyOrder(ECU + "@1", SENSOR + "@2");
    }

    @Test
    void aMissingNodeIsEmptyAndNoMethodRunsWithoutATenant() {
        assertThat(repo.find(A, DependencyGraph.ECU, ECU)).isEmpty();
        assertThatThrownBy(() -> repo.find(null, DependencyGraph.ECU, ECU)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> repo.mergeNode(null, DependencyGraph.ECU, ECU, Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> repo.find(A, DependencyGraph.ECU, null)).isInstanceOf(IllegalArgumentException.class);
    }
}
