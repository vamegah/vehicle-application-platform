package com.autoreliance.integrationintelligence.impact;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.tenancy.graph.TenantGraph;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.stream.Collectors;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;

/**
 * Task 9.7 property test (jqwik, 100 tries), Property 11: truncation is reported when the depth limit is reached (Req 5.5). The real 9.4
 * Impact_Analyzer runs on a Neo4j Testcontainer (the image of platform/docker-compose.yml) and is compared with an independent oracle: a
 * breadth-first search in memory over the same relationships, in either direction, from the changed firmware version.
 *
 * <p>A generated scenario is a backbone chain of 1 to 8 hops from the changed artifact (so traversals of many depths occur), random extra
 * relationships of all four types among the nodes, a component that the artifact cannot reach, and a maximum depth from 1 to 8. The
 * property:
 * <ul>
 * <li>the result is truncated exactly when some node is reachable at a distance greater than the maximum depth (the frontier is non-empty
 * at the limit), and not truncated when every reachable node is within it (the frontier empties before or at the limit);</li>
 * <li>the affected entities are exactly the nodes at distance 1 to the maximum depth, each with its oracle distance as depth;</li>
 * <li>at the boundary, a maximum depth equal to the farthest distance is not truncated, and one less is truncated.</li>
 * </ul>
 * A non-vacuity example checks that the generator produces truncated and untruncated traversals and unreachable nodes. All data is
 * fictional; each try uses fresh tenants.
 */
class TruncationPropertyTest {
    // Feature: autoreliance-phase1-foundation-release-wedge, Property 11: Truncation is reported when the depth limit is reached

    static final int MAX_GENERATED_DEPTH = 8;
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
    void truncationIsReportedExactlyWhenTheFrontierIsNotEmptyAtTheLimit(@ForAll long seed) {
        Scenario s = Scenario.generate(new Random(seed));
        UUID tenant = UUID.randomUUID();
        s.write(tenant);
        Map<UUID, Integer> distance = s.distances();
        int farthest = distance.values().stream().mapToInt(Integer::intValue).max().orElse(0);

        ImpactAnalyzer.Result r = new ImpactAnalyzer(graph, s.maxDepth()).analyze(tenant, s.start().id());
        assertThat(r.found()).isTrue();
        assertThat(r.truncated()).as("%s, farthest reachable node at %d", s, farthest).isEqualTo(farthest > s.maxDepth());
        Map<UUID, Integer> expected = distance.entrySet().stream().filter(e -> e.getValue() >= 1 && e.getValue() <= s.maxDepth())
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<UUID, Integer> actual = r.affected().stream().collect(Collectors.toMap(ImpactAnalyzer.Affected::canonicalId, ImpactAnalyzer.Affected::depth));
        assertThat(actual).as("the affected entities and their depths").isEqualTo(expected);

        if (farthest >= 1 && farthest <= ImpactAnalyzer.MAX_DEPTH_LIMIT) {
            assertThat(new ImpactAnalyzer(graph, farthest).analyze(tenant, s.start().id()).truncated())
                    .as("the frontier empties exactly at the limit %d", farthest).isFalse();
        }
        if (farthest >= 2) {
            assertThat(new ImpactAnalyzer(graph, farthest - 1).analyze(tenant, s.start().id()).truncated())
                    .as("one level short of the farthest node %d", farthest).isTrue();
        }
    }

    /** Both outcomes and unreachable nodes are generated, so the property is not satisfied by one constant answer. */
    @Example
    void theGeneratorProducesBothOutcomesAndUnreachableNodes() {
        boolean truncated = false;
        boolean complete = false;
        boolean unreachable = false;
        for (long seed = 0; seed < 300 && !(truncated && complete && unreachable); seed++) {
            Scenario s = Scenario.generate(new Random(seed));
            int farthest = s.distances().values().stream().mapToInt(Integer::intValue).max().orElse(0);
            truncated |= farthest > s.maxDepth();
            complete |= farthest <= s.maxDepth();
            unreachable |= s.distances().size() < s.nodes().size();
        }
        assertThat(truncated).isTrue();
        assertThat(complete).isTrue();
        assertThat(unreachable).isTrue();
    }

    // ------------------------------------------------------------------ scenario and oracle

    static final List<String> LABELS = DependencyGraph.LABELS;
    static final List<String> TYPES = DependencyGraph.RELATIONSHIP_TYPES.stream().sorted().toList();

    record Node(String label, UUID id) {
    }

    record Edge(Node from, String type, Node to) {
    }

    record Scenario(Node start, List<Node> nodes, List<Edge> edges, int maxDepth) {

        static Scenario generate(Random r) {
            Node start = node(DependencyGraph.FIRMWARE_VERSION, r);
            List<Node> nodes = new ArrayList<>(List.of(start));
            List<Edge> edges = new ArrayList<>();
            Node previous = start;
            int chain = 1 + r.nextInt(MAX_GENERATED_DEPTH);
            for (int i = 0; i < chain; i++) {
                Node next = node(LABELS.get(r.nextInt(LABELS.size())), r);
                nodes.add(next);
                edges.add(r.nextBoolean() ? new Edge(previous, type(r), next) : new Edge(next, type(r), previous));
                previous = next;
            }
            int island = r.nextInt(3);
            List<Node> islandNodes = new ArrayList<>();
            for (int i = 0; i < island; i++) {
                islandNodes.add(node(LABELS.get(r.nextInt(LABELS.size())), r));
            }
            for (int i = 1; i < islandNodes.size(); i++) {
                edges.add(new Edge(islandNodes.get(i - 1), type(r), islandNodes.get(i)));
            }
            int extra = r.nextInt(4);
            List<Node> reachable = List.copyOf(nodes);
            for (int i = 0; i < extra; i++) {
                Node a = reachable.get(r.nextInt(reachable.size()));
                Node b = reachable.get(r.nextInt(reachable.size()));
                if (!a.equals(b)) {
                    edges.add(new Edge(a, type(r), b));
                }
            }
            nodes.addAll(islandNodes);
            return new Scenario(start, List.copyOf(nodes), List.copyOf(edges.stream().distinct().toList()), 1 + r.nextInt(MAX_GENERATED_DEPTH));
        }

        void write(UUID tenant) {
            for (Node n : nodes) {
                graph.mergeNode(tenant, n.label(), n.id(), Map.of());
            }
            for (Edge e : edges) {
                assertThat(graph.mergeRelationship(tenant, e.from().label(), e.from().id(), e.type(), e.to().label(), e.to().id())).isTrue();
            }
        }

        /** The oracle: the fewest hops from the start to every reachable node, over the relationships in either direction. */
        Map<UUID, Integer> distances() {
            Map<UUID, List<UUID>> adjacent = new HashMap<>();
            for (Edge e : edges) {
                adjacent.computeIfAbsent(e.from().id(), k -> new ArrayList<>()).add(e.to().id());
                adjacent.computeIfAbsent(e.to().id(), k -> new ArrayList<>()).add(e.from().id());
            }
            Map<UUID, Integer> distance = new HashMap<>();
            distance.put(start.id(), 0);
            ArrayDeque<UUID> queue = new ArrayDeque<>(List.of(start.id()));
            while (!queue.isEmpty()) {
                UUID n = queue.poll();
                for (UUID m : adjacent.getOrDefault(n, List.of())) {
                    if (!distance.containsKey(m)) {
                        distance.put(m, distance.get(n) + 1);
                        queue.add(m);
                    }
                }
            }
            return distance;
        }

        private static Node node(String label, Random r) {
            return new Node(label, new UUID(r.nextLong(), r.nextLong()));
        }

        private static String type(Random r) {
            return TYPES.get(r.nextInt(TYPES.size()));
        }

        @Override
        public String toString() {
            return "Scenario[nodes=" + nodes.size() + ", edges=" + edges.size() + ", maxDepth=" + maxDepth + "]";
        }
    }
}
