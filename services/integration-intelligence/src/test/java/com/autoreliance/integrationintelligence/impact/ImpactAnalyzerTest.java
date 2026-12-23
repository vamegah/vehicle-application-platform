package com.autoreliance.integrationintelligence.impact;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer.Affected;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer.PathStep;
import com.autoreliance.tenancy.graph.TenantGraph;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Task 9.4 Testcontainers tests (Neo4j, the image of platform/docker-compose.yml) of the Impact_Analyzer on a small hand-built graph:
 * direct and transitive impact with depths, path correctness and the deterministic choice between two shortest paths, the same result
 * twice, truncation (cut at the limit, and not cut when the frontier empties exactly at the limit), an unknown artifact, and tenant A
 * versus tenant B. All data is fictional.
 *
 * <pre>
 *   FW1 -INSTALLED_ON-> ECU_A <-INSTALLED_ON- FW2
 *   FW1 -CALIBRATED_BY-> CAL1 <-CALIBRATED_BY- FW2
 *   SNAP -DEPENDS_ON-> FW1,  SNAP -DEPENDS_ON-> FW3,  FW3 -INSTALLED_ON-> ECU_B
 * </pre>
 * From FW1: depth 1 ECU_A, CAL1, SNAP; depth 2 FW2 (two parents: CAL1 wins over ECU_A by label), FW3; depth 3 ECU_B.
 */
@Testcontainers(disabledWithoutDocker = true)
class ImpactAnalyzerTest {

    static Driver driver;
    static DependencyGraphRepository graph;

    static final UUID FW1 = id(1);
    static final UUID FW2 = id(2);
    static final UUID FW3 = id(3);
    static final UUID ECU_A = id(11);
    static final UUID ECU_B = id(12);
    static final UUID CAL1 = id(21);
    static final UUID SNAP = id(31);

    @BeforeAll
    static void start() throws Exception {
        driver = GraphDatabase.driver(Neo4jTestGraph.shared().getBoltUrl(), AuthTokens.basic("neo4j", Neo4jTestGraph.password()));
        new DependencyGraphSchema(driver).apply();
        graph = new DependencyGraphRepository(new TenantGraph(driver));
    }

    @AfterAll
    static void stop() {
        if (driver != null) {
            driver.close();
        }
    }

    static UUID id(int n) {
        return UUID.fromString(String.format("00000000-0000-4000-8000-%012d", n));
    }

    static UUID tenantWithGraph() {
        UUID t = UUID.randomUUID();
        for (UUID fw : List.of(FW1, FW2, FW3)) {
            graph.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, fw, Map.of("name", "fictional"));
        }
        graph.mergeNode(t, DependencyGraph.ECU, ECU_A, Map.of());
        graph.mergeNode(t, DependencyGraph.ECU, ECU_B, Map.of());
        graph.mergeNode(t, DependencyGraph.CALIBRATION_FILE, CAL1, Map.of());
        graph.mergeNode(t, DependencyGraph.CONFIGURATION_SNAPSHOT, SNAP, Map.of());
        link(t, DependencyGraph.FIRMWARE_VERSION, FW1, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ECU_A);
        link(t, DependencyGraph.FIRMWARE_VERSION, FW2, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ECU_A);
        link(t, DependencyGraph.FIRMWARE_VERSION, FW1, DependencyGraph.CALIBRATED_BY, DependencyGraph.CALIBRATION_FILE, CAL1);
        link(t, DependencyGraph.FIRMWARE_VERSION, FW2, DependencyGraph.CALIBRATED_BY, DependencyGraph.CALIBRATION_FILE, CAL1);
        link(t, DependencyGraph.CONFIGURATION_SNAPSHOT, SNAP, DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, FW1);
        link(t, DependencyGraph.CONFIGURATION_SNAPSHOT, SNAP, DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, FW3);
        link(t, DependencyGraph.FIRMWARE_VERSION, FW3, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ECU_B);
        return t;
    }

    static void link(UUID t, String fromLabel, UUID from, String type, String toLabel, UUID to) {
        assertThat(graph.mergeRelationship(t, fromLabel, from, type, toLabel, to)).isTrue();
    }

    static Map<UUID, Affected> byId(ImpactAnalyzer.Result r) {
        return r.affected().stream().collect(Collectors.toMap(Affected::canonicalId, a -> a));
    }

    @Test
    void directAndTransitiveImpactWithDepthsAndTypes() {
        UUID t = tenantWithGraph();
        ImpactAnalyzer.Result r = new ImpactAnalyzer(graph, 4).analyze(t, FW1);
        assertThat(r.found()).isTrue();
        assertThat(r.truncated()).isFalse();
        assertThat(r.maxDepth()).isEqualTo(4);
        Map<UUID, Affected> a = byId(r);
        assertThat(a).containsOnlyKeys(ECU_A, CAL1, SNAP, FW2, FW3, ECU_B);
        assertThat(a.get(ECU_A).depth()).isEqualTo(1);
        assertThat(a.get(CAL1).depth()).isEqualTo(1);
        assertThat(a.get(SNAP).depth()).isEqualTo(1);
        assertThat(a.get(FW2).depth()).isEqualTo(2);
        assertThat(a.get(FW3).depth()).isEqualTo(2);
        assertThat(a.get(ECU_B).depth()).isEqualTo(3);
        assertThat(a.get(SNAP).entityType()).isEqualTo("configuration-snapshot");
        assertThat(a.get(FW2).entityType()).isEqualTo("firmware-version");
        assertThat(a.get(CAL1).entityType()).isEqualTo("calibration-file");
        assertThat(a.get(ECU_B).entityType()).isEqualTo("ecu");
        assertThat(r.affected()).allSatisfy(e -> assertThat(e.path()).hasSize(e.depth()));
        assertThat(r.affected()).extracting(Affected::depth).isSorted();
    }

    @Test
    void pathsNameTheStoredRelationshipsInTraversalOrder() {
        UUID t = tenantWithGraph();
        Map<UUID, Affected> a = byId(new ImpactAnalyzer(graph, 4).analyze(t, FW1));
        assertThat(a.get(ECU_A).path()).containsExactly(new PathStep(FW1, "installed-on", ECU_A));
        assertThat(a.get(SNAP).path()).as("an incoming relationship keeps its stored direction").containsExactly(new PathStep(SNAP, "depends-on", FW1));
        assertThat(a.get(FW3).path()).containsExactly(new PathStep(SNAP, "depends-on", FW1), new PathStep(SNAP, "depends-on", FW3));
        assertThat(a.get(ECU_B).path()).containsExactly(new PathStep(SNAP, "depends-on", FW1), new PathStep(SNAP, "depends-on", FW3),
                new PathStep(FW3, "installed-on", ECU_B));
        assertThat(a.get(FW2).path()).as("of two shortest paths, the one through the smaller parent key (CalibrationFile before Ecu)")
                .containsExactly(new PathStep(FW1, "calibrated-by", CAL1), new PathStep(FW2, "calibrated-by", CAL1));
    }

    @Test
    void twoTraversalsOfAnUnchangedGraphAreIdentical() {
        UUID t = tenantWithGraph();
        ImpactAnalyzer analyzer = new ImpactAnalyzer(graph, 4);
        assertThat(analyzer.analyze(t, FW1)).isEqualTo(analyzer.analyze(t, FW1));
    }

    @Test
    void theDepthLimitTruncatesOnlyWhenTheFrontierIsNotEmpty() {
        UUID t = tenantWithGraph();
        ImpactAnalyzer.Result two = new ImpactAnalyzer(graph, 2).analyze(t, FW1);
        assertThat(two.truncated()).as("ECU_B is one level beyond the limit").isTrue();
        assertThat(byId(two)).containsOnlyKeys(ECU_A, CAL1, SNAP, FW2, FW3);
        ImpactAnalyzer.Result three = new ImpactAnalyzer(graph, 3).analyze(t, FW1);
        assertThat(three.truncated()).as("the frontier empties exactly at the limit").isFalse();
        assertThat(byId(three)).containsKey(ECU_B);
        ImpactAnalyzer.Result one = new ImpactAnalyzer(graph, 1).analyze(t, FW1);
        assertThat(one.truncated()).isTrue();
        assertThat(byId(one)).containsOnlyKeys(ECU_A, CAL1, SNAP);
    }

    @Test
    void anArtifactWithNoRelationshipsHasNoImpact() {
        UUID t = UUID.randomUUID();
        UUID lone = UUID.randomUUID();
        graph.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, lone, Map.of());
        ImpactAnalyzer.Result r = new ImpactAnalyzer(graph, 4).analyze(t, lone);
        assertThat(r.found()).isTrue();
        assertThat(r.truncated()).isFalse();
        assertThat(r.affected()).isEmpty();
    }

    @Test
    void anUnknownArtifactIsNotFound() {
        UUID t = tenantWithGraph();
        ImpactAnalyzer.Result r = new ImpactAnalyzer(graph, 4).analyze(t, UUID.randomUUID());
        assertThat(r.found()).isFalse();
        assertThat(r.affected()).isEmpty();
        assertThat(new ImpactAnalyzer(graph, 4).analyze(t, ECU_A).found()).as("only a firmware version is a changed artifact").isFalse();
    }

    @Test
    void tenantAAndTenantBNeverSeeEachOthersGraph() {
        UUID a = tenantWithGraph();
        UUID b = UUID.randomUUID();
        UUID onlyInB = UUID.randomUUID();
        UUID ecuOfB = UUID.randomUUID();
        graph.mergeNode(b, DependencyGraph.FIRMWARE_VERSION, FW1, Map.of());
        graph.mergeNode(b, DependencyGraph.FIRMWARE_VERSION, onlyInB, Map.of());
        graph.mergeNode(b, DependencyGraph.ECU, ecuOfB, Map.of());
        link(b, DependencyGraph.FIRMWARE_VERSION, FW1, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ecuOfB);
        ImpactAnalyzer analyzer = new ImpactAnalyzer(graph, 4);
        assertThat(byId(analyzer.analyze(a, FW1))).doesNotContainKey(ecuOfB).containsOnlyKeys(ECU_A, CAL1, SNAP, FW2, FW3, ECU_B);
        assertThat(byId(analyzer.analyze(b, FW1))).containsOnlyKeys(ecuOfB);
        assertThat(analyzer.analyze(a, onlyInB).found()).isFalse();
        assertThat(analyzer.exists(a, onlyInB)).isFalse();
        assertThat(analyzer.exists(b, onlyInB)).isTrue();
    }

    @Test
    void aReadThatReachesTheLimitIsSplitAndLosesNoRows() {
        UUID t = tenantWithGraph();
        List<UUID> start = List.of(FW1, FW2, FW3);
        java.util.Set<String> types = DependencyGraph.RELATIONSHIP_TYPES;
        List<DependencyGraphRepository.Hop> all = graph.expand(t, DependencyGraph.FIRMWARE_VERSION, start, types, 1000);
        assertThat(all).hasSize(7);
        List<DependencyGraphRepository.Hop> split = graph.expand(t, DependencyGraph.FIRMWARE_VERSION, start, types, 4);
        assertThat(split).as("three firmware versions with 7 relationships, read with a limit of 4").containsExactlyInAnyOrderElementsOf(all);
        assertThatThrownBy(() -> graph.expand(t, DependencyGraph.FIRMWARE_VERSION, List.of(FW1), types, 3))
                .as("one node with 3 relationships at a limit of 3").isInstanceOf(IllegalStateException.class);
    }

    @Test
    void theMaximumDepthIsBounded() {
        assertThatThrownBy(() -> new ImpactAnalyzer(graph, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ImpactAnalyzer(graph, ImpactAnalyzer.MAX_DEPTH_LIMIT + 1)).isInstanceOf(IllegalArgumentException.class);
    }
}
