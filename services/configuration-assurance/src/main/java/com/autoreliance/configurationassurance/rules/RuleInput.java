package com.autoreliance.configurationassurance.rules;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphNode;
import com.autoreliance.contracts.integration.v1.GraphRelationship;
import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * What a rule sees (task 10.2): the snapshot as this context stores it, and either the snapshot's graph facts (read through
 * {@code GraphFactsClient}) or the reason they could not be obtained. Rules are pure functions of this value.
 */
public record RuleInput(Snapshot snapshot, Optional<Facts> facts, String unavailableReason) {

    /** A configuration snapshot: its software artifacts and its region. */
    public record Snapshot(UUID canonicalId, String region, List<UUID> artifactIds) {
        public Snapshot {
            artifactIds = artifactIds.stream().distinct().sorted(Comparator.comparing(UUID::toString)).toList();
        }
    }

    /** One node of the facts: its contract type and string attributes. */
    public record Node(UUID id, String type, Map<String, String> attributes) {
    }

    /** One relationship of the facts, as stored: from its start node to its end node. */
    public record Edge(UUID from, String type, UUID to, Map<String, String> attributes) {
    }

    /** The graph facts of the snapshot, indexed for the rules. */
    public record Facts(Map<UUID, Node> nodes, List<Edge> edges, boolean truncated) {

        public static Facts of(GetSnapshotGraphFactsResponse response) {
            Map<UUID, Node> nodes = new HashMap<>();
            for (GraphNode n : response.getNodesList()) {
                nodes.put(UUID.fromString(n.getCanonicalId()), new Node(UUID.fromString(n.getCanonicalId()), nodeType(n.getNodeType()),
                        Map.copyOf(n.getAttributesMap())));
            }
            List<Edge> edges = new ArrayList<>();
            for (GraphRelationship r : response.getRelationshipsList()) {
                edges.add(new Edge(UUID.fromString(r.getFromCanonicalId()), relationshipType(r.getRelationshipType()), UUID.fromString(r.getToCanonicalId()),
                        Map.copyOf(r.getAttributesMap())));
            }
            return new Facts(Map.copyOf(nodes), List.copyOf(edges), response.getTruncated());
        }

        public Optional<Node> node(UUID id, String type) {
            Node n = nodes.get(id);
            return n != null && n.type().equals(type) ? Optional.of(n) : Optional.empty();
        }

        /** The end nodes of {@code from}'s outgoing relationships of {@code type} that are of {@code toType}, in Canonical_ID order. */
        public List<Edge> outgoing(UUID from, String type, String toType) {
            return edges.stream().filter(e -> e.from().equals(from) && e.type().equals(type) && node(e.to(), toType).isPresent())
                    .sorted(Comparator.comparing((Edge e) -> e.to().toString())).toList();
        }

        static String nodeType(NodeType t) {
            return t.name().substring("NODE_TYPE_".length()).toLowerCase().replace('_', '-');
        }

        static String relationshipType(RelationshipType t) {
            return t.name().substring("RELATIONSHIP_TYPE_".length()).toLowerCase().replace('_', '-');
        }
    }

    public static RuleInput withFacts(Snapshot snapshot, Facts facts) {
        return new RuleInput(snapshot, Optional.of(facts), null);
    }

    public static RuleInput withoutFacts(Snapshot snapshot, String reason) {
        return new RuleInput(snapshot, Optional.empty(), reason);
    }
}
