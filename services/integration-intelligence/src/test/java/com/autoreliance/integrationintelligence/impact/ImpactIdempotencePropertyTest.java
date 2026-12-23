package com.autoreliance.integrationintelligence.impact;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.tenancy.graph.TenantGraph;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;

/**
 * Task 9.5 property test (jqwik, 100 tries), Property 9: impact traversal is idempotent (Req 5.8). The real Impact_Analyzer of task 9.4
 * runs on a Neo4j Testcontainer (the image of platform/docker-compose.yml). A generated scenario is a random Dependency_Graph of firmware
 * versions, ECUs, calibration files, configuration snapshots, sensors, and cloud services over all four relationship types, a maximum
 * depth from 1 to 5, and a changed artifact (usually one of the firmware versions, sometimes one that is not in the graph).
 *
 * <p>The property: computing the impact twice in succession on the unchanged graph gives identical results: the same affected entities,
 * depths, paths, and truncation, and the same stored JSON. As a stricter check of the same determinism, the same graph written into a
 * second tenant in a shuffled order also gives the identical result, so the answer cannot depend on the order Neo4j returns rows in. A
 * non-vacuity example checks that the generator produces transitive impact and truncated traversals. All data is fictional.
 */
class ImpactIdempotencePropertyTest {
    // Feature: autoreliance-phase1-foundation-release-wedge, Property 9: Impact traversal is idempotent

    static Driver driver;
    static DependencyGraphRepository graph;

    @BeforeContainer
    static void start() throws Exception {
        driver = GraphDatabase.driver(Neo4jTestGraph.shared().getBoltUrl(), AuthTokens.basic("neo4j", Neo4jTestGraph.password()));
        new DependencyGraphSchema(driver).apply();
        graph = new DependencyGraphRepository(new TenantGraph(driver));
    }

    @AfterContainer
    static void stop() {
        if (driver != null) {
            driver.close();
        }
    }

    // ------------------------------------------------------------------ the property

    @Property(tries = 100)
    void computingTheImpactTwiceOnAnUnchangedGraphGivesIdenticalResults(@ForAll long seed) {
        Scenario s = Scenario.generate(new Random(seed));
        UUID tenant = UUID.randomUUID();
        s.write(tenant, s.edges());
        ImpactAnalyzer analyzer = new ImpactAnalyzer(graph, s.maxDepth());

        ImpactAnalyzer.Result first = analyzer.analyze(tenant, s.changed());
        ImpactAnalyzer.Result second = analyzer.analyze(tenant, s.changed());
        assertThat(second).as(s.toString()).isEqualTo(first);
        assertThat(FirmwareChanges.affectedJson(second.affected())).isEqualTo(FirmwareChanges.affectedJson(first.affected()));

        UUID shuffled = UUID.randomUUID();
        List<Edge> edges = new ArrayList<>(s.edges());
        Collections.shuffle(edges, new Random(seed ^ 0x5DEECE66DL));
        s.write(shuffled, edges);
        assertThat(analyzer.analyze(shuffled, s.changed())).as("the same graph written in another order").isEqualTo(first);
    }

    /** The generator produces non-trivial traversals, so the property does not pass by comparing empty results. */
    @Example
    void theGeneratedGraphsHaveTransitiveImpactAndTruncation() {
        boolean transitive = false;
        boolean truncated = false;
        boolean notFound = false;
        for (long seed = 0; seed < 300 && !(transitive && truncated && notFound); seed++) {
            Scenario s = Scenario.generate(new Random(seed));
            UUID tenant = UUID.randomUUID();
            s.write(tenant, s.edges());
            ImpactAnalyzer.Result r = new ImpactAnalyzer(graph, s.maxDepth()).analyze(tenant, s.changed());
            transitive |= r.affected().stream().anyMatch(a -> a.depth() >= 2);
            truncated |= r.truncated();
            notFound |= !r.found();
        }
        assertThat(transitive).as("some scenario has impact at depth 2 or more").isTrue();
        assertThat(truncated).as("some scenario is cut at its depth limit").isTrue();
        assertThat(notFound).as("some scenario changes an artifact that is not in the graph").isTrue();
    }

    // ------------------------------------------------------------------ scenario

    record Node(String label, UUID id) {
    }

    record Edge(Node from, String type, Node to) {
    }

    record Scenario(List<Node> nodes, List<Edge> edges, int maxDepth, UUID changed) {

        static Scenario generate(Random r) {
            List<Node> fws = nodes(DependencyGraph.FIRMWARE_VERSION, 1 + r.nextInt(6), r);
            List<Node> ecus = nodes(DependencyGraph.ECU, 1 + r.nextInt(3), r);
            List<Node> cals = nodes(DependencyGraph.CALIBRATION_FILE, 1 + r.nextInt(3), r);
            List<Node> snaps = nodes(DependencyGraph.CONFIGURATION_SNAPSHOT, r.nextInt(4), r);
            List<Node> sensors = nodes(DependencyGraph.SENSOR, r.nextInt(3), r);
            List<Node> clouds = nodes(DependencyGraph.CLOUD_SERVICE, r.nextInt(2), r);
            List<Edge> edges = new ArrayList<>();
            for (Node fw : fws) {
                edges.add(new Edge(fw, DependencyGraph.INSTALLED_ON, pick(ecus, r)));
                if (r.nextInt(4) != 0) {
                    edges.add(new Edge(fw, DependencyGraph.CALIBRATED_BY, pick(cals, r)));
                }
            }
            for (Node snap : snaps) {
                for (Node fw : fws) {
                    if (r.nextInt(3) == 0) {
                        edges.add(new Edge(snap, DependencyGraph.DEPENDS_ON, fw));
                    }
                }
            }
            List<Node> peers = new ArrayList<>(ecus);
            peers.addAll(sensors);
            peers.addAll(clouds);
            for (Node ecu : ecus) {
                for (Node peer : peers) {
                    if (!peer.equals(ecu) && r.nextInt(4) == 0) {
                        edges.add(new Edge(ecu, DependencyGraph.COMMUNICATES_WITH, peer));
                    }
                }
            }
            for (Node cloud : clouds) {
                if (r.nextBoolean()) {
                    edges.add(new Edge(cloud, DependencyGraph.DEPENDS_ON, pick(sensors.isEmpty() ? ecus : sensors, r)));
                }
            }
            List<Node> all = new ArrayList<>();
            for (List<Node> group : List.of(fws, ecus, cals, snaps, sensors, clouds)) {
                all.addAll(group);
            }
            UUID changed = r.nextInt(10) == 0 ? UUID.randomUUID() : pick(fws, r).id();
            return new Scenario(List.copyOf(all), List.copyOf(edges.stream().distinct().toList()), 1 + r.nextInt(5), changed);
        }

        /** Writes the scenario into the tenant: every node, then the edges in the given order. */
        void write(UUID tenant, List<Edge> order) {
            for (Node n : nodes) {
                graph.mergeNode(tenant, n.label(), n.id(), Map.of());
            }
            for (Edge e : order) {
                assertThat(graph.mergeRelationship(tenant, e.from().label(), e.from().id(), e.type(), e.to().label(), e.to().id())).isTrue();
            }
        }

        private static List<Node> nodes(String label, int count, Random r) {
            List<Node> out = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                out.add(new Node(label, new UUID(r.nextLong(), r.nextLong())));
            }
            return out;
        }

        private static Node pick(List<Node> from, Random r) {
            return from.get(r.nextInt(from.size()));
        }

        @Override
        public String toString() {
            return "Scenario[nodes=" + nodes.size() + ", edges=" + edges.size() + ", maxDepth=" + maxDepth + ", changed=" + changed + "]";
        }
    }
}
