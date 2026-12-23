package com.autoreliance.integrationintelligence.web;

import com.autoreliance.api.ApiEnvelope;
import com.autoreliance.api.ApiException;
import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.integrationintelligence.facts.GraphFactsReader;
import com.autoreliance.integrationintelligence.facts.GraphFactsReader.Facts;
import com.autoreliance.tenancy.TenantPrincipal;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * {@code integrationGetSnapshotGraphFacts} of contracts/openapi/integration-intelligence.yaml (task 9.11a): the read-only graph facts of a
 * configuration snapshot, the same content as the gRPC GraphFactsService (task 9.11b reads the same {@link GraphFactsReader}). The tenant is
 * the principal's; a snapshot of another tenant is the same 404 as a missing one. {@code maxDepth} is validated as the contract defines it
 * (1 to 20) and capped at {@value GraphFactsReader#MAX_DEPTH} by the reader, which reports {@code truncated} when the cap cut the result short.
 */
@RestController
public class GraphFactsApi extends IntegrationApiSupport {

    static final String PATH = IntegrationApiConfig.BASE + "/configuration-snapshots/{snapshotCanonicalId}/graph-facts";
    static final Set<String> ROLES = Set.of("configuration-engineer", "firmware-engineer");

    private final ObjectProvider<GraphFactsReader> reader;

    public GraphFactsApi(RejectionAudit audit, ObjectProvider<GraphFactsReader> reader) {
        super(audit);
        this.reader = reader;
    }

    @GetMapping(PATH)
    public ResponseEntity<String> facts(HttpServletRequest request, @PathVariable("snapshotCanonicalId") String snapshotCanonicalId) {
        TenantPrincipal principal = principal(request, ROLES);
        Map<String, List<String>> query = query(request, Set.of("maxDepth"));
        UUID snapshot = pathId(snapshotCanonicalId, "snapshotCanonicalId");
        Integer depth = null;
        List<String> requested = query.get("maxDepth");
        if (requested != null) {
            if (requested.size() != 1 || !requested.get(0).matches("^[0-9]{1,2}$") || Integer.parseInt(requested.get(0)) < 1
                    || Integer.parseInt(requested.get(0)) > 20) {
                throw ApiException.badRequest("maxDepth must be an integer from 1 to 20.", new FieldError("/maxDepth", "must be an integer from 1 to 20"));
            }
            depth = Integer.parseInt(requested.get(0));
        }
        GraphFactsReader graph = reader.getIfAvailable();
        if (graph == null) {
            throw new IllegalStateException("the Dependency_Graph is not configured");
        }
        Facts facts = graph.read(principal.tenantId(), snapshot, depth).orElseThrow(ApiException::notFound);
        return ok(ApiEnvelope.of(json(facts), principal, principal.traceId()));
    }

    /** The contract's GraphFacts object. */
    static ObjectNode json(Facts facts) {
        ObjectNode o = ApiEnvelope.mapper().createObjectNode();
        o.put("snapshotCanonicalId", facts.snapshotCanonicalId().toString());
        ArrayNode nodes = o.putArray("nodes");
        for (GraphFactsReader.Node n : facts.nodes()) {
            ObjectNode node = nodes.addObject();
            node.put("canonicalId", n.canonicalId().toString());
            node.put("nodeType", n.nodeType());
            node.put("entityVersion", n.entityVersion());
            ObjectNode attributes = node.putObject("attributes");
            n.attributes().forEach(attributes::put);
        }
        ArrayNode relationships = o.putArray("relationships");
        for (GraphFactsReader.Relationship r : facts.relationships()) {
            relationships.addObject().put("fromCanonicalId", r.from().toString()).put("relationshipType", r.relationshipType())
                    .put("toCanonicalId", r.to().toString());
        }
        o.put("truncated", facts.truncated());
        o.put("graphVersion", facts.graphVersion());
        return o;
    }
}
