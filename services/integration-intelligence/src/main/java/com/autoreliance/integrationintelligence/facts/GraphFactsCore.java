package com.autoreliance.integrationintelligence.facts;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphNode;
import com.autoreliance.contracts.integration.v1.GraphRelationship;
import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import com.autoreliance.tenancy.TenantPrincipal;
import io.grpc.Status;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The graph facts operation behind both bindings of {@code GraphFactsClient} (task 9.11b): the gRPC service and the in-process adapter call
 * this with the verified tenant principal after their own principal and tenant checks, so they return identical facts. It reads
 * {@link GraphFactsReader}, the same reader as the REST route, and maps the facts to the contract's messages. {@code max_depth} 0 means the
 * server default; the reader caps the depth. Errors are gRPC statuses: {@code INVALID_ARGUMENT} for a malformed snapshot ID and
 * {@code NOT_FOUND}, with one message, for a snapshot that is missing or belongs to another tenant.
 */
public final class GraphFactsCore {

    public static final String METHOD = "autoreliance.integration.v1.GraphFactsService/GetSnapshotGraphFacts";
    public static final String NOT_FOUND = "the configuration snapshot does not exist";
    private static final Pattern UUID_FORM = Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");
    static final Map<String, NodeType> NODE_TYPES = Map.of("ecu", NodeType.NODE_TYPE_ECU, "software-artifact", NodeType.NODE_TYPE_SOFTWARE_ARTIFACT,
            "firmware-version", NodeType.NODE_TYPE_FIRMWARE_VERSION, "calibration-file", NodeType.NODE_TYPE_CALIBRATION_FILE, "sensor",
            NodeType.NODE_TYPE_SENSOR, "cloud-service", NodeType.NODE_TYPE_CLOUD_SERVICE);
    static final Map<String, RelationshipType> RELATIONSHIPS = Map.of("depends-on", RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, "communicates-with",
            RelationshipType.RELATIONSHIP_TYPE_COMMUNICATES_WITH, "calibrated-by", RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, "installed-on",
            RelationshipType.RELATIONSHIP_TYPE_INSTALLED_ON);

    private final GraphFactsReader reader;

    public GraphFactsCore(GraphFactsReader reader) {
        this.reader = reader;
    }

    /** The facts of the principal's snapshot. The caller has already checked that {@code tenant_id} is the principal's tenant. */
    public GetSnapshotGraphFactsResponse get(TenantPrincipal principal, GetSnapshotGraphFactsRequest request) {
        String id = request.getSnapshotCanonicalId();
        if (!UUID_FORM.matcher(id).matches()) {
            throw Status.INVALID_ARGUMENT.withDescription("snapshot_canonical_id is not a lowercase UUID").asRuntimeException();
        }
        Integer depth = request.getMaxDepth() == 0 ? null : (int) Math.min(request.getMaxDepth(), Integer.MAX_VALUE);
        GraphFactsReader.Facts facts = reader.read(principal.tenantId(), UUID.fromString(id), depth)
                .orElseThrow(() -> Status.NOT_FOUND.withDescription(NOT_FOUND).asRuntimeException());
        return response(facts);
    }

    /** The contract's response message of a facts read. */
    public static GetSnapshotGraphFactsResponse response(GraphFactsReader.Facts facts) {
        GetSnapshotGraphFactsResponse.Builder out = GetSnapshotGraphFactsResponse.newBuilder()
                .setSnapshotCanonicalId(facts.snapshotCanonicalId().toString()).setTruncated(facts.truncated()).setGraphVersion(facts.graphVersion());
        for (GraphFactsReader.Node n : facts.nodes()) {
            out.addNodes(GraphNode.newBuilder().setCanonicalId(n.canonicalId().toString()).setNodeType(NODE_TYPES.get(n.nodeType()))
                    .setEntityVersion(n.entityVersion()).putAllAttributes(n.attributes()));
        }
        for (GraphFactsReader.Relationship r : facts.relationships()) {
            out.addRelationships(GraphRelationship.newBuilder().setFromCanonicalId(r.from().toString())
                    .setRelationshipType(RELATIONSHIPS.get(r.relationshipType())).setToCanonicalId(r.to().toString()));
        }
        return out.build();
    }
}
