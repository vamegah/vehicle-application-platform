package com.autoreliance.tenancy.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.types.Node;
import org.neo4j.driver.types.Path.Segment;
import org.testcontainers.neo4j.Neo4jContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Task 4.4 Testcontainers tests (the Neo4j image of platform/docker-compose.yml) of the tenant-scoped Cypher builder:
 * tenant A cannot read tenant B's nodes, a neighbourhood never crosses into another tenant even over a stray edge, and
 * the builder accepts no free-form identifiers. All data is fictional.
 */
class TenantGraphTest {

    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final GraphVocabulary VOCAB = GraphVocabulary.of(Set.of("Vehicle", "Ecu"), Set.of("HAS_ECU"));
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();
    static Neo4jContainer neo4j;
    static Driver driver;
    static TenantGraph graph;

    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+profiles:.*\\R)?(?:\\s+#.*\\R)*\\s+image:\\s*(\\S+)")
                .matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image");
        }
        return m.group(1);
    }

    @BeforeAll
    static void start() throws Exception {
        String credential = UUID.randomUUID().toString();
        neo4j = new Neo4jContainer(DockerImageName.parse(composeImage("neo4j")).asCompatibleSubstituteFor("neo4j")).withAdminPassword(credential);
        neo4j.start();
        driver = GraphDatabase.driver(neo4j.getBoltUrl(), AuthTokens.basic("neo4j", credential));
        graph = new TenantGraph(driver);
        for (UUID t : List.of(A, B)) {
            TenantCypher q = TenantCypher.forTenant(t, VOCAB);
            graph.write(q.mergeNode("Vehicle", Map.of("canonicalId", "veh-1"), Map.of("modelYear", 2026L, "note", "fictional")));
            graph.write(q.mergeNode("Ecu", Map.of("canonicalId", "ecu-1"), Map.of("firmware", "fw-" + t)));
            graph.write(q.mergeRelationship("Vehicle", Map.of("canonicalId", "veh-1"), "HAS_ECU", "Ecu", Map.of("canonicalId", "ecu-1"), Map.of()));
        }
        // A stray edge from tenant A's vehicle to a tenant B node, written around the builder (a bug or bad data).
        try (Session s = driver.session()) {
            s.run("MATCH (a:Vehicle {tenantId: $a, canonicalId: 'veh-1'}), (b:Ecu {tenantId: $b, canonicalId: 'ecu-1'}) "
                    + "CREATE (a)-[:HAS_ECU {tenantId: $a}]->(b)", Map.of("a", A.toString(), "b", B.toString())).consume();
        }
    }

    @AfterAll
    static void stop() {
        if (driver != null) {
            driver.close();
        }
        if (neo4j != null) {
            neo4j.stop();
        }
    }

    @Test
    void tenantACannotReadTenantBNodes() {
        List<Record> a = graph.read(TenantCypher.forTenant(A, VOCAB).matchNodes("Ecu", Map.of("canonicalId", "ecu-1"), 10));
        assertThat(a).singleElement().satisfies(r -> {
            Node n = r.get("n").asNode();
            assertThat(n.get("tenantId").asString()).isEqualTo(A.toString());
            assertThat(n.get("firmware").asString()).isEqualTo("fw-" + A);
            assertThat(n.labels()).contains(TenantCypher.tenantLabel(A)).doesNotContain(TenantCypher.tenantLabel(B));
        });
        assertThat(graph.read(TenantCypher.forTenant(A, VOCAB).matchNodes("Ecu", Map.of("firmware", "fw-" + B), 10))).isEmpty();
    }

    @Test
    void aNeighbourhoodNeverCrossesIntoAnotherTenant() {
        List<Record> paths = graph.read(TenantCypher.forTenant(A, VOCAB)
                .neighborhood("Vehicle", Map.of("canonicalId", "veh-1"), Set.of("HAS_ECU"), 3, 100));
        assertThat(paths).isNotEmpty();
        for (Record r : paths) {
            for (Segment seg : r.get("p").asPath()) {
                assertThat(seg.start().get("tenantId").asString()).isEqualTo(A.toString());
                assertThat(seg.end().get("tenantId").asString()).isEqualTo(A.toString());
            }
        }
        try (Session s = driver.session()) {
            long raw = s.run("MATCH (:Vehicle {tenantId: $a})-[:HAS_ECU]->(e) RETURN count(e) AS n", Map.of("a", A.toString())).single().get("n").asLong();
            assertThat(raw).as("the stray cross-tenant edge exists in the graph").isEqualTo(2);
        }
    }

    @Test
    void everyStatementCarriesTheTenantLabelAndParameter() {
        TenantCypher q = TenantCypher.forTenant(A, VOCAB);
        for (CypherStatement s : List.of(q.matchNodes("Vehicle", Map.of(), 5), q.mergeNode("Ecu", Map.of("canonicalId", "x"), Map.of()),
                q.mergeRelationship("Vehicle", Map.of("canonicalId", "v"), "HAS_ECU", "Ecu", Map.of("canonicalId", "e"), Map.of()),
                q.neighborhood("Vehicle", Map.of("canonicalId", "v"), Set.of("HAS_ECU"), 2, 5))) {
            assertThat(s.text()).contains("`" + TenantCypher.tenantLabel(A) + "`").contains("$tenantId");
            assertThat(s.parameters()).containsEntry("tenantId", A.toString());
            assertThat(s.text()).doesNotContain(A.toString());
        }
        assertThat(TenantCypher.tenantLabel(A)).isEqualTo("Tenant_0a1b2c3d_4e5f_4a6b_8c7d_9e0f1a2b3c4d");
    }

    @Test
    void deleteOutgoingExceptRemovesOnlyThisTenantsOtherRelationshipsAndNeverNodes() {
        for (UUID t : List.of(A, B)) {
            TenantCypher q = TenantCypher.forTenant(t, VOCAB);
            graph.write(q.mergeNode("Vehicle", Map.of("canonicalId", "veh-del"), Map.of()));
            for (String e : List.of("ecu-keep", "ecu-drop")) {
                graph.write(q.mergeNode("Ecu", Map.of("canonicalId", e), Map.of()));
                graph.write(q.mergeRelationship("Vehicle", Map.of("canonicalId", "veh-del"), "HAS_ECU", "Ecu", Map.of("canonicalId", e), Map.of()));
            }
        }
        TenantCypher a = TenantCypher.forTenant(A, VOCAB);
        List<Record> removed = graph.write(a.deleteOutgoingExcept("Vehicle", Map.of("canonicalId", "veh-del"), "HAS_ECU", "Ecu", "canonicalId",
                List.of("ecu-keep")));
        assertThat(removed.get(0).get("removed").asLong()).isEqualTo(1);
        try (Session s = driver.session()) {
            assertThat(s.run("MATCH (:Vehicle {tenantId: $t, canonicalId: 'veh-del'})-[:HAS_ECU]->(e) RETURN e.canonicalId AS id ORDER BY id",
                    Map.of("t", A.toString())).list(r -> r.get("id").asString())).containsExactly("ecu-keep");
            assertThat(s.run("MATCH (:Vehicle {tenantId: $t, canonicalId: 'veh-del'})-[:HAS_ECU]->(e) RETURN count(e) AS n",
                    Map.of("t", B.toString())).single().get("n").asLong()).as("tenant B is untouched").isEqualTo(2);
            assertThat(s.run("MATCH (e:Ecu {tenantId: $t, canonicalId: 'ecu-drop'}) RETURN count(e) AS n", Map.of("t", A.toString()))
                    .single().get("n").asLong()).as("the node stays").isEqualTo(1);
        }
        assertThat(graph.write(a.deleteOutgoingExcept("Vehicle", Map.of("canonicalId", "veh-del"), "HAS_ECU", "Ecu", "canonicalId", List.of()))
                .get(0).get("removed").asLong()).isEqualTo(1);
        assertThatThrownBy(() -> a.deleteOutgoingExcept("Vehicle", Map.of("canonicalId", "v"), "OWNS", "Ecu", "canonicalId", List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> a.deleteOutgoingExcept("Vehicle", Map.of("canonicalId", "v"), "HAS_ECU", "Ecu", "x` OR true //", List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void expandFollowsBothDirectionsAndNeverCrossesIntoAnotherTenant() {
        TenantCypher a = TenantCypher.forTenant(A, VOCAB);
        List<Record> rows = graph.read(a.expand("Ecu", "canonicalId", List.of("ecu-1"), Set.of("HAS_ECU"), 100));
        assertThat(rows).isNotEmpty().allSatisfy(r -> {
            assertThat(r.get("from").asString()).isEqualTo("ecu-1");
            assertThat(r.get("outgoing").asBoolean()).as("HAS_ECU points at the ECU, so it is incoming here").isFalse();
            assertThat(r.get("labels").asList()).contains("Vehicle", TenantCypher.tenantLabel(A)).doesNotContain(TenantCypher.tenantLabel(B));
            assertThat(r.get("key").asString()).isEqualTo("veh-1");
        });
        List<Record> out = graph.read(a.expand("Vehicle", "canonicalId", List.of("veh-1"), Set.of("HAS_ECU"), 100));
        assertThat(out).as("the stray edge to tenant B's ECU is not followed").hasSize(1)
                .allSatisfy(r -> assertThat(r.get("outgoing").asBoolean()).isTrue());
        assertThat(a.expand("Ecu", "canonicalId", List.of("x"), Set.of("HAS_ECU"), 5).text()).contains("`Ecu`:`" + TenantCypher.tenantLabel(A) + "`");
        assertThatThrownBy(() -> a.expand("Ecu", "canonicalId", List.of(), Set.of("HAS_ECU"), 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> a.expand("Ecu", "canonicalId", List.of("x"), Set.of("OWNS"), 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> a.expand("Ecu", "x` OR true //", List.of("x"), Set.of("HAS_ECU"), 5)).isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void matchNodesInReadsOnlyThisTenantsNodesOfTheLabel() {
        List<Record> a = graph.read(TenantCypher.forTenant(A, VOCAB).matchNodesIn("Ecu", "canonicalId", List.of("ecu-1", "missing"), 10));
        assertThat(a).singleElement().satisfies(r -> assertThat(r.get("n").asNode().get("tenantId").asString()).isEqualTo(A.toString()));
        assertThat(graph.read(TenantCypher.forTenant(A, VOCAB).matchNodesIn("Vehicle", "canonicalId", List.of("ecu-1"), 10))).isEmpty();
        assertThatThrownBy(() -> TenantCypher.forTenant(A, VOCAB).matchNodesIn("Ecu", "canonicalId", List.of(), 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TenantCypher.forTenant(A, VOCAB).matchNodesIn("Ecu", "tenantId", List.of("x"), 10))
                .isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void theBuilderRejectsIdentifiersOutsideTheVocabularyAndTenantOverrides() {
        TenantCypher q = TenantCypher.forTenant(A, VOCAB);
        assertThatThrownBy(() -> q.matchNodes("Supplier", Map.of(), 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.matchNodes("Vehicle) DETACH DELETE n //", Map.of(), 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.matchNodes("Vehicle", Map.of("x` = 1 OR true //", "v"), 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.matchNodes("Vehicle", Map.of("tenantId", B.toString()), 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.mergeNode("Vehicle", Map.of("canonicalId", "v"), Map.of("tenantId", B.toString())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.neighborhood("Vehicle", Map.of("canonicalId", "v"), Set.of("OWNS"), 2, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.neighborhood("Vehicle", Map.of("canonicalId", "v"), Set.of("HAS_ECU"), 99, 5))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.mergeNode("Vehicle", Map.of(), Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> q.mergeNode("Vehicle", Map.of("canonicalId", "v"), Map.of("blob", new Object())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GraphVocabulary.of(Set.of("Tenant_x"), Set.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TenantCypher.forTenant(null, VOCAB)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anInjectedPropertyValueIsDataNotCypher() {
        TenantCypher q = TenantCypher.forTenant(A, VOCAB);
        String hostile = "x'}) MATCH (m) DETACH DELETE m //";
        graph.write(q.mergeNode("Vehicle", Map.of("canonicalId", hostile), Map.of()));
        assertThat(graph.read(q.matchNodes("Vehicle", Map.of("canonicalId", hostile), 5))).hasSize(1);
        assertThat(graph.read(TenantCypher.forTenant(B, VOCAB).matchNodes("Vehicle", Map.of("canonicalId", "veh-1"), 5))).hasSize(1);
    }
}
