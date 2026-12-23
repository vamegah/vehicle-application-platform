package com.autoreliance.integrationintelligence.graph;

import com.autoreliance.tenancy.graph.TenantCypher;
import com.autoreliance.tenancy.graph.TenantGraph;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.neo4j.driver.Record;
import org.neo4j.driver.types.Node;
import org.neo4j.driver.types.Path;

/**
 * Tenant-scoped access to the Dependency_Graph (task 9.1, Req 4.3, 15.3, 21.1). Every method takes the tenant and builds its statement with
 * {@link TenantCypher}, so every read and write matches and writes {@code tenantId} and {@code Tenant_<id>}; a node or relationship of
 * another tenant is never matched, returned, or traversed. Nodes are identified by {@code canonicalId} within a tenant and label.
 * Per-entity versions and the retry buffer of the identity consumer belong to task 9.2.
 */
public final class DependencyGraphRepository {
    /** A node of one tenant: its entity label, its Canonical_ID, and its other properties (never tenantId). */
    public record GraphNode(String label, UUID canonicalId, Map<String, Object> properties) {
    }

    /** A node reached by a traversal and the fewest hops it took. */
    public record Reached(GraphNode node, int depth) {
    }

    private final TenantGraph graph;

    public DependencyGraphRepository(TenantGraph graph) {
        this.graph = graph;
    }

    private static TenantCypher cypher(UUID tenant) {
        return TenantCypher.forTenant(tenant, DependencyGraph.VOCABULARY);
    }

    private static Map<String, Object> key(UUID canonicalId) {
        if (canonicalId == null) {
            throw new IllegalArgumentException("a node needs its canonicalId");
        }
        return Map.of(DependencyGraph.CANONICAL_ID, canonicalId.toString());
    }

    public Optional<GraphNode> find(UUID tenant, String label, UUID canonicalId) {
        List<Record> rows = graph.read(cypher(tenant).matchNodes(label, key(canonicalId), 1));
        return rows.isEmpty() ? Optional.empty() : Optional.of(node(rows.get(0).get("n").asNode()));
    }

    /** Creates the node or updates its properties; {@code properties} may not name canonicalId or tenantId. */
    public GraphNode mergeNode(UUID tenant, String label, UUID canonicalId, Map<String, ?> properties) {
        if (properties != null && properties.containsKey(DependencyGraph.CANONICAL_ID)) {
            throw new IllegalArgumentException("canonicalId is the node's key, not one of its properties");
        }
        List<Record> rows = graph.write(cypher(tenant).mergeNode(label, key(canonicalId), properties == null ? Map.of() : properties));
        return node(rows.get(0).get("n").asNode());
    }

    /**
     * Creates the node or updates it only when {@code version} is higher than the stored {@code version} property (task 9.2, Req 4.4): an
     * equal or older version changes nothing, so redelivery and reordering leave the state of in-order delivery. Returns whether the node
     * was written. A single consumer thread owns an entity (partition key {tenantId}:{canonicalId}), so check-then-write is safe here.
     */
    public boolean mergeNodeIfNewer(UUID tenant, String label, UUID canonicalId, long version, Map<String, ?> properties) {
        Optional<GraphNode> stored = find(tenant, label, canonicalId);
        if (stored.isPresent() && stored.get().properties().get(DependencyGraph.VERSION) instanceof Number n && n.longValue() >= version) {
            return false;
        }
        Map<String, Object> all = new HashMap<>(properties == null ? Map.of() : properties);
        all.put(DependencyGraph.VERSION, version);
        mergeNode(tenant, label, canonicalId, all);
        return true;
    }

    /**
     * Removes the outgoing relationships of {@code type} from one node to nodes of {@code toLabel} that are not in {@code keep}; nodes stay.
     * Returns the number removed.
     */
    public long retainRelationships(UUID tenant, String fromLabel, UUID from, String type, String toLabel, Set<UUID> keep) {
        List<String> ids = keep.stream().map(UUID::toString).sorted().toList();
        return graph.write(cypher(tenant).deleteOutgoingExcept(fromLabel, key(from), type, toLabel, DependencyGraph.CANONICAL_ID, ids))
                .get(0).get("removed").asLong();
    }

    /**
     * Creates or updates a relationship between two nodes of this tenant. Returns false, and writes nothing, when either node does not
     * exist in this tenant (a node of another tenant with the same canonicalId does not count).
     */
    public boolean mergeRelationship(UUID tenant, String fromLabel, UUID from, String type, String toLabel, UUID to) {
        return !graph.write(cypher(tenant).mergeRelationship(fromLabel, key(from), type, toLabel, key(to), Map.of())).isEmpty();
    }

    /**
     * One relationship reached from a start node: its type, whether it starts at the start node, and the other end's entity label (null when
     * it has none of the vocabulary's labels) and Canonical_ID.
     */
    public record Hop(UUID from, String type, boolean outgoing, String toLabel, UUID to) {
    }

    /**
     * Every relationship of {@code types}, in either direction, from the nodes of {@code fromLabel} named in {@code from} to nodes of this
     * tenant (task 9.4, one level of the Impact_Analyzer's traversal). A read that reaches {@code limit} rows may be cut short, so it is
     * never used: the start nodes are split in half and each half read again (task 9.8), down to one node. Throws only when a single node
     * has {@code limit} relationships or more, so a level is never cut short silently.
     */
    public List<Hop> expand(UUID tenant, String fromLabel, List<UUID> from, Set<String> types, int limit) {
        List<Hop> out = new java.util.ArrayList<>();
        expandInto(tenant, fromLabel, from, types, limit, out);
        return out;
    }

    private void expandInto(UUID tenant, String fromLabel, List<UUID> from, Set<String> types, int limit, List<Hop> out) {
        List<String> ids = from.stream().map(UUID::toString).toList();
        List<Record> rows = graph.read(cypher(tenant).expand(fromLabel, DependencyGraph.CANONICAL_ID, ids, types, limit));
        if (rows.size() >= limit) {
            if (from.size() == 1) {
                throw new IllegalStateException("one " + fromLabel + " node has " + limit + " or more relationships, the read limit");
            }
            int half = from.size() / 2;
            expandInto(tenant, fromLabel, from.subList(0, half), types, limit, out);
            expandInto(tenant, fromLabel, from.subList(half, from.size()), types, limit, out);
            return;
        }
        for (Record row : rows) {
            String label = null;
            for (Object l : row.get("labels").asList()) {
                if (DependencyGraph.LABELS.contains(String.valueOf(l))) {
                    label = String.valueOf(l);
                }
            }
            out.add(new Hop(UUID.fromString(row.get("from").asString()), row.get("type").asString(), row.get("outgoing").asBoolean(), label,
                    UUID.fromString(row.get("key").asString())));
        }
    }

    /** The tenant's nodes of one label among {@code ids}, by Canonical_ID; ids that match no node are absent (task 9.11a). */
    public Map<UUID, GraphNode> findAll(UUID tenant, String label, List<UUID> ids) {
        Map<UUID, GraphNode> out = new LinkedHashMap<>();
        for (int i = 0; i < ids.size(); i += 2_000) {
            List<String> batch = ids.subList(i, Math.min(ids.size(), i + 2_000)).stream().map(UUID::toString).toList();
            for (Record row : graph.read(cypher(tenant).matchNodesIn(label, DependencyGraph.CANONICAL_ID, batch, TenantCypher.MAX_LIMIT))) {
                GraphNode n = node(row.get("n").asNode());
                out.put(n.canonicalId(), n);
            }
        }
        return out;
    }

    /** The nodes reached from one node over {@code types} within {@code maxDepth} hops, each with its fewest hops. */
    public List<Reached> neighborhood(UUID tenant, String label, UUID canonicalId, Set<String> types, int maxDepth, int limit) {
        Map<UUID, Reached> reached = new LinkedHashMap<>();
        for (Record row : graph.read(cypher(tenant).neighborhood(label, key(canonicalId), types, maxDepth, limit))) {
            Path path = row.get("p").asPath();
            GraphNode end = node(path.end());
            int depth = path.length();
            reached.merge(end.canonicalId(), new Reached(end, depth), (a, b) -> a.depth() <= b.depth() ? a : b);
        }
        reached.remove(canonicalId);
        return List.copyOf(reached.values());
    }

    private static GraphNode node(Node n) {
        String label = null;
        for (String l : n.labels()) {
            if (DependencyGraph.LABELS.contains(l)) {
                label = l;
            }
        }
        Map<String, Object> props = new HashMap<>(n.asMap());
        props.remove("tenantId");
        Object id = props.remove(DependencyGraph.CANONICAL_ID);
        return new GraphNode(label, UUID.fromString(String.valueOf(id)), Map.copyOf(props));
    }
}
