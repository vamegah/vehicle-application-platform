package com.autoreliance.integrationintelligence.impact;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.tenancy.graph.TenantCypher;
import com.autoreliance.tenancy.graph.TenantGraph;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Task 9.8 load test (Req 5.6): the Impact_Analyzer's traversal on a fictional 10,000-node Dependency_Graph completes within 2 seconds at the
 * 95th percentile, on the Neo4j Testcontainer of the CI environment (the image of platform/docker-compose.yml). Tagged {@value #TAG}; it runs
 * in the normal build so every change is held to the target, and {@code -DexcludedGroups=performance} skips it locally.
 *
 * <p>The graph (one tenant, 10,000 nodes, 17,000 to 20,000 relationships, a fixed seed): 6,000 firmware versions, each INSTALLED_ON one
 * of 300 ECUs and CALIBRATED_BY one of 1,200 calibration files; 2,000 configuration snapshots, each DEPENDS_ON 3 to 8 firmware versions;
 * 400 sensors, each ECU COMMUNICATES_WITH two sensors and one other ECU; 100 cloud services, each DEPENDS_ON two ECUs. It is written in
 * bulk with tenant-labelled Cypher (test data setup only; the traversal under test reads through the tenant-scoped builder).
 *
 * <p>After {@value #WARMUP} warm-up traversals, {@value #TRAVERSALS} traversals from different firmware versions are timed at the default
 * maximum depth ({@value ImpactConsumerConfig#DEFAULT_MAX_DEPTH}). The p50, p95, and maximum are logged and written to
 * {@code target/performance/impact-traversal.txt}; the test fails when the p95 is above {@value #P95_LIMIT_MS} ms. Each traversal must reach
 * more than 200 entities, so the timing covers real work.
 */
@Tag(ImpactTraversalPerformanceTest.TAG)
@Testcontainers(disabledWithoutDocker = true)
class ImpactTraversalPerformanceTest {

    static final String TAG = "performance";
    static final int NODES = 10_000;
    static final int WARMUP = 10;
    static final int TRAVERSALS = 100;
    static final long P95_LIMIT_MS = 2_000;
    static final int WRITE_BATCH = 5_000;

    static Driver driver;
    static DependencyGraphRepository graph;
    static final UUID TENANT = UUID.randomUUID();
    static final Map<String, List<UUID>> NODES_BY_LABEL = new LinkedHashMap<>();

    @BeforeAll
    static void load() throws Exception {
        driver = GraphDatabase.driver(Neo4jTestGraph.shared().getBoltUrl(), AuthTokens.basic("neo4j", Neo4jTestGraph.password()));
        new DependencyGraphSchema(driver).apply();
        graph = new DependencyGraphRepository(new TenantGraph(driver));
        Random r = new Random(9_8L);
        Map<String, Integer> counts = new LinkedHashMap<>();
        counts.put(DependencyGraph.FIRMWARE_VERSION, 6_000);
        counts.put(DependencyGraph.ECU, 300);
        counts.put(DependencyGraph.CALIBRATION_FILE, 1_200);
        counts.put(DependencyGraph.CONFIGURATION_SNAPSHOT, 2_000);
        counts.put(DependencyGraph.SENSOR, 400);
        counts.put(DependencyGraph.CLOUD_SERVICE, 100);
        counts.forEach((label, n) -> {
            List<UUID> ids = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                ids.add(new UUID(r.nextLong(), r.nextLong()));
            }
            NODES_BY_LABEL.put(label, ids);
            writeNodes(label, ids);
        });
        List<UUID> fws = NODES_BY_LABEL.get(DependencyGraph.FIRMWARE_VERSION);
        List<UUID> ecus = NODES_BY_LABEL.get(DependencyGraph.ECU);
        List<UUID> cals = NODES_BY_LABEL.get(DependencyGraph.CALIBRATION_FILE);
        List<UUID> sensors = NODES_BY_LABEL.get(DependencyGraph.SENSOR);
        Map<String, List<String[]>> rels = new LinkedHashMap<>();
        for (UUID fw : fws) {
            add(rels, DependencyGraph.FIRMWARE_VERSION, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, fw, pick(ecus, r));
            add(rels, DependencyGraph.FIRMWARE_VERSION, DependencyGraph.CALIBRATED_BY, DependencyGraph.CALIBRATION_FILE, fw, pick(cals, r));
        }
        for (UUID snap : NODES_BY_LABEL.get(DependencyGraph.CONFIGURATION_SNAPSHOT)) {
            int n = 3 + r.nextInt(6);
            java.util.Set<UUID> chosen = new java.util.LinkedHashSet<>();
            while (chosen.size() < n) {
                chosen.add(pick(fws, r));
            }
            chosen.forEach(fw -> add(rels, DependencyGraph.CONFIGURATION_SNAPSHOT, DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, snap, fw));
        }
        for (int i = 0; i < ecus.size(); i++) {
            UUID ecu = ecus.get(i);
            add(rels, DependencyGraph.ECU, DependencyGraph.COMMUNICATES_WITH, DependencyGraph.SENSOR, ecu, sensors.get((2 * i) % sensors.size()));
            add(rels, DependencyGraph.ECU, DependencyGraph.COMMUNICATES_WITH, DependencyGraph.SENSOR, ecu, sensors.get((2 * i + 1) % sensors.size()));
            add(rels, DependencyGraph.ECU, DependencyGraph.COMMUNICATES_WITH, DependencyGraph.ECU, ecu, ecus.get((i + 1) % ecus.size()));
        }
        for (UUID cloud : NODES_BY_LABEL.get(DependencyGraph.CLOUD_SERVICE)) {
            add(rels, DependencyGraph.CLOUD_SERVICE, DependencyGraph.DEPENDS_ON, DependencyGraph.ECU, cloud, pick(ecus, r));
            add(rels, DependencyGraph.CLOUD_SERVICE, DependencyGraph.DEPENDS_ON, DependencyGraph.ECU, cloud, pick(ecus, r));
        }
        rels.forEach(ImpactTraversalPerformanceTest::writeRelationships);
    }

    @AfterAll
    static void stop() {
        if (driver != null) {
            driver.close();
        }
    }

    @Test
    void theTraversalOnA10000NodeGraphStaysWithinTwoSecondsAtP95() throws Exception {
        assertThat(count("MATCH (n:`" + TenantCypher.tenantLabel(TENANT) + "`) RETURN count(n) AS n")).isEqualTo(NODES);
        long relationships = count("MATCH (:`" + TenantCypher.tenantLabel(TENANT) + "`)-[r]->() RETURN count(r) AS n");
        ImpactAnalyzer analyzer = new ImpactAnalyzer(graph, ImpactConsumerConfig.DEFAULT_MAX_DEPTH);
        List<UUID> fws = NODES_BY_LABEL.get(DependencyGraph.FIRMWARE_VERSION);
        Random r = new Random(42);
        for (int i = 0; i < WARMUP; i++) {
            analyzer.analyze(TENANT, pick(fws, r));
        }
        long[] millis = new long[TRAVERSALS];
        int minAffected = Integer.MAX_VALUE;
        int truncated = 0;
        for (int i = 0; i < TRAVERSALS; i++) {
            UUID start = fws.get((i * 59) % fws.size());
            long t0 = System.nanoTime();
            ImpactAnalyzer.Result result = analyzer.analyze(TENANT, start);
            millis[i] = (System.nanoTime() - t0) / 1_000_000;
            assertThat(result.found()).isTrue();
            minAffected = Math.min(minAffected, result.affected().size());
            truncated += result.truncated() ? 1 : 0;
        }
        long[] sorted = millis.clone();
        Arrays.sort(sorted);
        long p50 = percentile(sorted, 50);
        long p95 = percentile(sorted, 95);
        long max = sorted[sorted.length - 1];
        String report = String.format("impact traversal, %d nodes, %d relationships, maxDepth %d, %d traversals: p50 %d ms, p95 %d ms, max %d ms; "
                + "fewest affected %d; truncated %d of %d; limit p95 %d ms%n", NODES, relationships, ImpactConsumerConfig.DEFAULT_MAX_DEPTH, TRAVERSALS,
                p50, p95, max, minAffected, truncated, TRAVERSALS, P95_LIMIT_MS);
        System.out.print(report);
        Path out = Path.of("target", "performance", "impact-traversal.txt");
        Files.createDirectories(out.getParent());
        Files.writeString(out, report);
        assertThat(minAffected).as("every timed traversal reaches more than 200 entities").isGreaterThan(200);
        assertThat(p95).as(report).isLessThanOrEqualTo(P95_LIMIT_MS);
    }

    /** Nearest-rank percentile of an ascending array. */
    static long percentile(long[] sorted, int p) {
        int rank = (int) Math.ceil(p / 100.0 * sorted.length);
        return sorted[Math.max(0, rank - 1)];
    }

    static UUID pick(List<UUID> from, Random r) {
        return from.get(r.nextInt(from.size()));
    }

    static void add(Map<String, List<String[]>> rels, String fromLabel, String type, String toLabel, UUID from, UUID to) {
        rels.computeIfAbsent(fromLabel + "|" + type + "|" + toLabel, k -> new ArrayList<>()).add(new String[] {from.toString(), to.toString()});
    }

    static void writeNodes(String label, List<UUID> ids) {
        String tenant = TenantCypher.tenantLabel(TENANT);
        try (Session s = driver.session()) {
            for (int i = 0; i < ids.size(); i += WRITE_BATCH) {
                List<String> batch = ids.subList(i, Math.min(ids.size(), i + WRITE_BATCH)).stream().map(UUID::toString).toList();
                s.run("UNWIND $ids AS id CREATE (:`" + label + "`:`" + tenant + "` {tenantId: $t, canonicalId: id, version: 1})",
                        Map.of("ids", batch, "t", TENANT.toString())).consume();
            }
        }
    }

    static void writeRelationships(String key, List<String[]> pairs) {
        String[] parts = key.split("\\|");
        String tenant = TenantCypher.tenantLabel(TENANT);
        try (Session s = driver.session()) {
            for (int i = 0; i < pairs.size(); i += WRITE_BATCH) {
                List<List<String>> batch = pairs.subList(i, Math.min(pairs.size(), i + WRITE_BATCH)).stream().map(p -> List.of(p[0], p[1])).toList();
                s.run("UNWIND $pairs AS p MATCH (a:`" + parts[0] + "`:`" + tenant + "` {tenantId: $t, canonicalId: p[0]}) "
                        + "MATCH (b:`" + parts[2] + "`:`" + tenant + "` {tenantId: $t, canonicalId: p[1]}) "
                        + "MERGE (a)-[r:`" + parts[1] + "`]->(b) SET r.tenantId = $t", Map.of("pairs", batch, "t", TENANT.toString())).consume();
            }
        }
    }

    static long count(String cypher) {
        try (Session s = driver.session()) {
            return s.run(cypher).single().get("n").asLong();
        }
    }
}
