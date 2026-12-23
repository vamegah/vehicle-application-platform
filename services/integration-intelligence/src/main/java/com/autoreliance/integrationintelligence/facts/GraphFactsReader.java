package com.autoreliance.integrationintelligence.facts;

import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository.GraphNode;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository.Hop;
import com.autoreliance.tenancy.graph.TenantCypher;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/**
 * The graph facts of a configuration snapshot (task 9.11a; the content of contracts/proto/integration-intelligence/graph_facts.proto and of
 * the REST route {@code integrationGetSnapshotGraphFacts}). The REST route reads it now; the gRPC service and the in-process adapter of
 * task 9.11b read the same thing, so both return identical facts.
 *
 * <p>Decided by the user on 2026-12-23:
 * <ul>
 * <li>Depth counts from the snapshot's software artifacts (its DEPENDS_ON targets, depth 0). The requested depth is capped at
 * {@value #MAX_DEPTH} (default {@value #DEFAULT_DEPTH}); {@code truncated} is true when the level after the effective depth reaches a node
 * not yet returned. The neighborhood is read one level at a time (one read per level and label), not as one path enumeration, so a
 * large neighborhood is never cut short silently.</li>
 * <li>A FirmwareVersion node (the Canonical_Software_Artifact of task 9.2) is a {@code software-artifact} node with the attributes
 * {@code firmwareVersion}, {@code ecu}, and {@code calibrationId}; other nodes carry {@code name}.</li>
 * <li>Configuration snapshots are not nodes: the requested snapshot's DEPENDS_ON relationships to its artifacts are returned, other
 * snapshots are neither returned nor traversed.</li>
 * <li>{@code graphVersion} is the snapshot node's stored entity version.</li>
 * </ul>
 * Relationships are every relationship between two returned nodes, plus the snapshot's own DEPENDS_ON relationships, each once.
 */
public final class GraphFactsReader {

    public static final int MAX_DEPTH = 5;
    public static final int DEFAULT_DEPTH = 4;
    static final int BATCH = 2_000;

    static final Map<String, String> NODE_TYPES = Map.of(DependencyGraph.ECU, "ecu", DependencyGraph.FIRMWARE_VERSION, "software-artifact",
            DependencyGraph.CALIBRATION_FILE, "calibration-file", DependencyGraph.SENSOR, "sensor", DependencyGraph.CLOUD_SERVICE, "cloud-service");
    static final Map<String, String> RELATIONSHIPS = Map.of(DependencyGraph.DEPENDS_ON, "depends-on", DependencyGraph.COMMUNICATES_WITH,
            "communicates-with", DependencyGraph.CALIBRATED_BY, "calibrated-by", DependencyGraph.INSTALLED_ON, "installed-on");

    public record Node(UUID canonicalId, String nodeType, long entityVersion, Map<String, String> attributes) {
    }

    public record Relationship(UUID from, String relationshipType, UUID to) {
    }

    public record Facts(UUID snapshotCanonicalId, List<Node> nodes, List<Relationship> relationships, boolean truncated, long graphVersion) {
    }

    private record Key(String label, UUID id) implements Comparable<Key> {
        @Override
        public int compareTo(Key o) {
            int c = label.compareTo(o.label);
            return c != 0 ? c : id.toString().compareTo(o.id.toString());
        }
    }

    private final DependencyGraphRepository graph;

    public GraphFactsReader(DependencyGraphRepository graph) {
        this.graph = graph;
    }

    /** The effective depth of a request: {@code requested} 0 or absent means the default; above the cap means the cap. */
    public static int effectiveDepth(Integer requested) {
        if (requested == null || requested == 0) {
            return DEFAULT_DEPTH;
        }
        if (requested < 0) {
            throw new IllegalArgumentException("maxDepth must not be negative");
        }
        return Math.min(requested, MAX_DEPTH);
    }

    /** The facts of the tenant's snapshot, or empty when the tenant has no such snapshot. */
    public Optional<Facts> read(UUID tenant, UUID snapshot, Integer requestedDepth) {
        int depth = effectiveDepth(requestedDepth);
        Optional<GraphNode> root = graph.find(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, snapshot);
        if (root.isEmpty()) {
            return Optional.empty();
        }
        long graphVersion = root.get().properties().get(DependencyGraph.VERSION) instanceof Number n ? n.longValue() : 0L;
        Set<Relationship> relationships = new LinkedHashSet<>();
        Map<Key, Integer> visited = new LinkedHashMap<>();
        for (Hop hop : graph.expand(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, List.of(snapshot), Set.of(DependencyGraph.DEPENDS_ON),
                TenantCypher.MAX_LIMIT)) {
            if (hop.outgoing() && DependencyGraph.FIRMWARE_VERSION.equals(hop.toLabel())) {
                visited.put(new Key(hop.toLabel(), hop.to()), 0);
                relationships.add(new Relationship(snapshot, RELATIONSHIPS.get(hop.type()), hop.to()));
            }
        }
        List<Hop> hops = new ArrayList<>();
        List<Key> frontier = visited.keySet().stream().sorted().toList();
        boolean truncated = false;
        for (int level = 1; level <= depth + 1 && !frontier.isEmpty(); level++) {
            List<Hop> read = level(tenant, frontier);
            hops.addAll(read);
            List<Key> next = new ArrayList<>();
            for (Hop hop : read) {
                if (hop.toLabel() == null || DependencyGraph.CONFIGURATION_SNAPSHOT.equals(hop.toLabel())) {
                    continue;
                }
                Key k = new Key(hop.toLabel(), hop.to());
                if (!visited.containsKey(k)) {
                    if (level > depth) {
                        truncated = true;
                        break;
                    }
                    visited.put(k, level);
                    next.add(k);
                }
            }
            frontier = next.stream().distinct().sorted().toList();
        }
        Map<UUID, Key> returned = new HashMap<>();
        visited.keySet().forEach(k -> returned.put(k.id(), k));
        for (Hop hop : hops) {
            Key to = hop.toLabel() == null ? null : returned.get(hop.to());
            if (to == null || !to.label().equals(hop.toLabel()) || !returned.containsKey(hop.from())) {
                continue;
            }
            relationships.add(hop.outgoing() ? new Relationship(hop.from(), RELATIONSHIPS.get(hop.type()), hop.to())
                    : new Relationship(hop.to(), RELATIONSHIPS.get(hop.type()), hop.from()));
        }
        List<Node> nodes = nodes(tenant, visited.keySet());
        List<Relationship> ordered = relationships.stream().sorted(Comparator.comparing((Relationship r) -> r.from().toString())
                .thenComparing(Relationship::relationshipType).thenComparing(r -> r.to().toString())).toList();
        return Optional.of(new Facts(snapshot, nodes, ordered, truncated, graphVersion));
    }

    /** One level: the relationships of every frontier node, read per label in batches. */
    private List<Hop> level(UUID tenant, List<Key> frontier) {
        Map<String, List<UUID>> byLabel = new TreeMap<>();
        frontier.forEach(k -> byLabel.computeIfAbsent(k.label(), l -> new ArrayList<>()).add(k.id()));
        List<Hop> out = new ArrayList<>();
        for (Map.Entry<String, List<UUID>> e : byLabel.entrySet()) {
            List<UUID> ids = e.getValue();
            for (int i = 0; i < ids.size(); i += BATCH) {
                out.addAll(graph.expand(tenant, e.getKey(), ids.subList(i, Math.min(ids.size(), i + BATCH)), DependencyGraph.RELATIONSHIP_TYPES,
                        TenantCypher.MAX_LIMIT));
            }
        }
        return out;
    }

    /** The returned nodes with their contract type, version, and string attributes, ordered by type then Canonical_ID. */
    private List<Node> nodes(UUID tenant, Set<Key> keys) {
        Map<String, List<UUID>> byLabel = new TreeMap<>();
        keys.forEach(k -> byLabel.computeIfAbsent(k.label(), l -> new ArrayList<>()).add(k.id()));
        List<Node> out = new ArrayList<>();
        for (Map.Entry<String, List<UUID>> e : byLabel.entrySet()) {
            for (GraphNode n : graph.findAll(tenant, e.getKey(), e.getValue()).values()) {
                out.add(new Node(n.canonicalId(), NODE_TYPES.get(e.getKey()), version(n), attributes(e.getKey(), n.properties())));
            }
        }
        out.sort(Comparator.comparing(Node::nodeType).thenComparing(n -> n.canonicalId().toString()));
        return List.copyOf(out);
    }

    private static long version(GraphNode n) {
        return n.properties().get(DependencyGraph.VERSION) instanceof Number v && v.longValue() >= 1 ? v.longValue() : 1L;
    }

    private static Map<String, String> attributes(String label, Map<String, Object> properties) {
        Map<String, String> out = new TreeMap<>();
        if (DependencyGraph.FIRMWARE_VERSION.equals(label)) {
            put(out, "firmwareVersion", properties.get("name"));
            put(out, "ecu", properties.get("ecu"));
            put(out, "calibrationId", properties.get("calibrationId"));
        } else {
            put(out, "name", properties.get("name"));
        }
        // Sorted by key, so a response lists the attributes in the same order on every read (Map.copyOf's order changes between JVMs).
        return java.util.Collections.unmodifiableMap(out);
    }

    private static void put(Map<String, String> out, String key, Object value) {
        if (value instanceof String s && !s.isEmpty()) {
            out.put(key, s);
        }
    }
}
