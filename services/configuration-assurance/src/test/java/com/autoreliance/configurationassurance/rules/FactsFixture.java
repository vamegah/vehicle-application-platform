package com.autoreliance.configurationassurance.rules;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphNode;
import com.autoreliance.contracts.integration.v1.GraphRelationship;
import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Builds graph facts fixtures for the rule tests, as the graph facts contract returns them. All data is fictional. */
final class FactsFixture {

    final UUID snapshot = UUID.randomUUID();
    final String region;
    final List<UUID> artifacts = new ArrayList<>();
    private final GetSnapshotGraphFactsResponse.Builder response = GetSnapshotGraphFactsResponse.newBuilder().setGraphVersion(1);

    FactsFixture(String region) {
        this.region = region;
        response.setSnapshotCanonicalId(snapshot.toString());
    }

    UUID artifact(Map<String, String> attributes) {
        UUID id = node(NodeType.NODE_TYPE_SOFTWARE_ARTIFACT, attributes);
        artifacts.add(id);
        edge(snapshot, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, id, Map.of());
        return id;
    }

    UUID node(NodeType type, Map<String, String> attributes) {
        UUID id = UUID.randomUUID();
        response.addNodes(GraphNode.newBuilder().setCanonicalId(id.toString()).setNodeType(type).setEntityVersion(1).putAllAttributes(attributes));
        return id;
    }

    FactsFixture edge(UUID from, RelationshipType type, UUID to, Map<String, String> attributes) {
        response.addRelationships(GraphRelationship.newBuilder().setFromCanonicalId(from.toString()).setRelationshipType(type).setToCanonicalId(to.toString())
                .putAllAttributes(attributes));
        return this;
    }

    FactsFixture installedOn(UUID artifact, UUID ecu) {
        return edge(artifact, RelationshipType.RELATIONSHIP_TYPE_INSTALLED_ON, ecu, Map.of());
    }

    FactsFixture truncated() {
        response.setTruncated(true);
        return this;
    }

    RuleInput.Snapshot snapshotValue() {
        return new RuleInput.Snapshot(snapshot, region, artifacts);
    }

    RuleInput input() {
        return RuleInput.withFacts(snapshotValue(), RuleInput.Facts.of(response.build()));
    }

    /** The input with one extra artifact the snapshot lists but the facts do not contain. */
    RuleInput inputWithUnknownArtifact() {
        List<UUID> ids = new ArrayList<>(artifacts);
        ids.add(UUID.randomUUID());
        return RuleInput.withFacts(new RuleInput.Snapshot(snapshot, region, ids), RuleInput.Facts.of(response.build()));
    }

    GetSnapshotGraphFactsResponse response() {
        return response.build();
    }
}
