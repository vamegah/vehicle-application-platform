package com.autoreliance.integrationintelligence.impact;

import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository.Hop;
import com.autoreliance.tenancy.graph.TenantCypher;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * The Impact_Analyzer (task 9.4, Req 5.2, 5.3, 5.5, 5.7, 5.8): a breadth-first traversal of the Dependency_Graph from a changed software
 * artifact (its {@code FirmwareVersion} node), over the four relationship types in either direction (decided by the user on 2026-12-22),
 * one read per level and label rather than an enumeration of paths. Every reached entity gets its depth (the fewest hops) and one shortest
 * path. The path is deterministic: among the relationships that reach a new node at a level, the one from the smallest parent key wins
 * (label, then Canonical_ID), then the relationship type, then outgoing before incoming. So two traversals of an unchanged graph return
 * the same result (Req 5.8). A path step names the relationship as stored: {@code from} is its start node and {@code to} its end node, so
 * a step may point back towards the changed artifact (a snapshot DEPENDS_ON the firmware version it reached).
 *
 * <p>Truncation (Req 5.5): after level {@code maxDepth} the traversal reads one level further; when that level reaches a node not yet
 * visited, the frontier was non-empty at the limit and the result is {@code truncated}. When a level reaches nothing new before the limit,
 * the traversal stops early and is not truncated.
 */
public final class ImpactAnalyzer {

    /** The highest configurable maximum depth. */
    public static final int MAX_DEPTH_LIMIT = 10;
    /**
     * Start nodes per read (task 9.8: 2,000, so a level of a 10,000-node graph is a handful of reads). A read that reaches the read limit is
     * split and read again by the repository, so a large batch never loses rows.
     */
    static final int BATCH = 2000;
    static final int READ_LIMIT = TenantCypher.MAX_LIMIT;

    static final Map<String, String> ENTITY_TYPES = Map.of(DependencyGraph.ECU, "ecu", DependencyGraph.FIRMWARE_VERSION, "firmware-version",
            DependencyGraph.CALIBRATION_FILE, "calibration-file", DependencyGraph.SENSOR, "sensor", DependencyGraph.CLOUD_SERVICE, "cloud-service",
            DependencyGraph.CONFIGURATION_SNAPSHOT, "configuration-snapshot");
    static final Map<String, String> RELATIONSHIPS = Map.of(DependencyGraph.DEPENDS_ON, "depends-on", DependencyGraph.COMMUNICATES_WITH,
            "communicates-with", DependencyGraph.CALIBRATED_BY, "calibrated-by", DependencyGraph.INSTALLED_ON, "installed-on");

    /** One relationship of a path, as stored: from its start node to its end node, with the contract's relationship name. */
    public record PathStep(UUID from, String relationship, UUID to) {
    }

    /** One affected entity: its Canonical_ID, the contract's entity type, its depth, and the path from the changed artifact. */
    public record Affected(UUID canonicalId, String entityType, int depth, List<PathStep> path) {
    }

    /** The traversal: whether the changed artifact exists, whether the depth limit cut it short, and every affected entity. */
    public record Result(boolean found, boolean truncated, int maxDepth, List<Affected> affected) {
        static Result notFound(int maxDepth) {
            return new Result(false, false, maxDepth, List.of());
        }
    }

    private record Key(String label, UUID id) implements Comparable<Key> {
        @Override
        public int compareTo(Key o) {
            int c = label.compareTo(o.label);
            return c != 0 ? c : id.toString().compareTo(o.id.toString());
        }
    }

    private record Visit(Key key, int depth, List<PathStep> path) {
    }

    /** A candidate relationship that reaches a new node at the current level. */
    private record Candidate(Key parent, String type, boolean outgoing, Key node) {
    }

    private static final Comparator<Candidate> PREFERENCE = Comparator.comparing(Candidate::parent).thenComparing(Candidate::type)
            .thenComparing(c -> !c.outgoing());

    private final DependencyGraphRepository graph;
    private final int maxDepth;

    public ImpactAnalyzer(DependencyGraphRepository graph, int maxDepth) {
        if (maxDepth < 1 || maxDepth > MAX_DEPTH_LIMIT) {
            throw new IllegalArgumentException("maxDepth must be 1 to " + MAX_DEPTH_LIMIT);
        }
        this.graph = graph;
        this.maxDepth = maxDepth;
    }

    public int maxDepth() {
        return maxDepth;
    }

    /** True when the tenant's graph holds the artifact (its FirmwareVersion node). */
    public boolean exists(UUID tenant, UUID artifact) {
        return graph.find(tenant, DependencyGraph.FIRMWARE_VERSION, artifact).isPresent();
    }

    public Result analyze(UUID tenant, UUID artifact) {
        if (!exists(tenant, artifact)) {
            return Result.notFound(maxDepth);
        }
        Key start = new Key(DependencyGraph.FIRMWARE_VERSION, artifact);
        Map<Key, Visit> visited = new LinkedHashMap<>();
        visited.put(start, new Visit(start, 0, List.of()));
        List<Key> frontier = List.of(start);
        boolean truncated = false;
        for (int depth = 1; ; depth++) {
            Map<Key, Candidate> reached = level(tenant, frontier, visited);
            if (depth > maxDepth) {
                truncated = !reached.isEmpty();
                break;
            }
            if (reached.isEmpty()) {
                break;
            }
            List<Key> next = new ArrayList<>();
            for (Candidate c : reached.values()) {
                List<PathStep> path = new ArrayList<>(visited.get(c.parent()).path());
                path.add(c.outgoing() ? new PathStep(c.parent().id(), RELATIONSHIPS.get(c.type()), c.node().id())
                        : new PathStep(c.node().id(), RELATIONSHIPS.get(c.type()), c.parent().id()));
                visited.put(c.node(), new Visit(c.node(), depth, List.copyOf(path)));
                next.add(c.node());
            }
            frontier = next;
        }
        List<Affected> affected = new ArrayList<>();
        visited.values().stream().filter(v -> v.depth() > 0)
                .sorted(Comparator.comparingInt(Visit::depth).thenComparing(Visit::key))
                .forEach(v -> affected.add(new Affected(v.key().id(), ENTITY_TYPES.get(v.key().label()), v.depth(), v.path())));
        return new Result(true, truncated, maxDepth, List.copyOf(affected));
    }

    /** The nodes one hop from the frontier that are not yet visited, each with its preferred relationship, in key order. */
    private Map<Key, Candidate> level(UUID tenant, List<Key> frontier, Map<Key, Visit> visited) {
        Map<String, List<UUID>> byLabel = new TreeMap<>();
        frontier.stream().sorted().forEach(k -> byLabel.computeIfAbsent(k.label(), l -> new ArrayList<>()).add(k.id()));
        Map<Key, Candidate> best = new HashMap<>();
        for (Map.Entry<String, List<UUID>> e : byLabel.entrySet()) {
            List<UUID> ids = e.getValue();
            for (int i = 0; i < ids.size(); i += BATCH) {
                for (Hop hop : graph.expand(tenant, e.getKey(), ids.subList(i, Math.min(ids.size(), i + BATCH)), DependencyGraph.RELATIONSHIP_TYPES,
                        READ_LIMIT)) {
                    if (hop.toLabel() == null) {
                        continue;
                    }
                    Key node = new Key(hop.toLabel(), hop.to());
                    if (visited.containsKey(node)) {
                        continue;
                    }
                    Candidate c = new Candidate(new Key(e.getKey(), hop.from()), hop.type(), hop.outgoing(), node);
                    best.merge(node, c, (a, b) -> PREFERENCE.compare(a, b) <= 0 ? a : b);
                }
            }
        }
        return new TreeMap<>(best);
    }
}
