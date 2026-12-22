package com.autoreliance.integrationintelligence.web;

import com.autoreliance.api.ApiEnvelope;
import com.autoreliance.api.ApiException;
import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.api.ProblemType;
import com.autoreliance.api.Problems;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.impact.FirmwareChanges;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer;
import com.autoreliance.outbox.OutboxWriter;
import com.autoreliance.tenancy.PrincipalContext;
import com.autoreliance.tenancy.TenantJdbc;
import com.autoreliance.tenancy.TenantPrincipal;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Two operations of contracts/openapi/integration-intelligence.yaml (task 9.4; the other routes are task 9.11, decided by the user on
 * 2026-12-22): {@code integrationSubmitFirmwareChange} and {@code integrationGetImpact}. The tenant is the verified Internal_Principal's
 * ({@link PrincipalContext}), never a request value; every query runs in a tenant transaction, so row-level security applies and another
 * tenant's change is the same 404 as a missing one. The roles of each operation are the contract's; a principal without one gets 403 and
 * an audit event. Responses use the shared envelope and RFC 9457 problems.
 *
 * <p>Submission (Req 5.1, 5.7): the body is validated against {@code FirmwareChangeSubmission}; an artifact that is not in the tenant's
 * Dependency_Graph is a 404, and nothing is recorded or published. Otherwise the change and its {@code firmware.change.committed} event
 * commit in one transaction (the outbox); the impact is computed asynchronously, so the answer has {@code impactStatus: pending}.
 */
@RestController
public class FirmwareChangeApi {

    static final String CHANGES = IntegrationApiConfig.BASE + "/firmware-changes";
    static final Set<String> SUBMIT_ROLES = Set.of("firmware-engineer", "release-manager");
    static final Set<String> READ_ROLES = Set.of("firmware-engineer", "release-manager", "configuration-engineer", "auditor");
    /** The largest accepted submission body; a bigger one is a 413. */
    static final int MAX_BODY_BYTES = 16 * 1024;
    private static final Set<String> FIELDS = Set.of("artifactCanonicalId", "previousVersion", "newVersion", "commitId", "firmwareBuildId");
    private static final Pattern UUID_FORM = Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");

    private final TenantJdbc tx;
    private final OutboxWriter outbox = new OutboxWriter(IntegrationIntelligencePersistence.SCHEMA);
    private final RejectionAudit audit;
    private final ObjectProvider<ImpactAnalyzer> analyzer;

    public FirmwareChangeApi(@Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE) DataSource dataSource, RejectionAudit audit,
            ObjectProvider<ImpactAnalyzer> analyzer) {
        this.tx = new TenantJdbc(dataSource);
        this.audit = audit;
        this.analyzer = analyzer;
    }

    @PostMapping(CHANGES)
    public ResponseEntity<String> submit(HttpServletRequest request) throws SQLException, IOException {
        TenantPrincipal principal = principal(request, SUBMIT_ROLES);
        noQuery(request);
        JsonNode body = body(request);
        UUID artifact = UUID.fromString(body.get("artifactCanonicalId").asString());
        ImpactAnalyzer graph = analyzer.getIfAvailable();
        if (graph == null) {
            throw new IllegalStateException("the Dependency_Graph is not configured");
        }
        if (!graph.exists(principal.tenantId(), artifact)) {
            throw ApiException.notFound();
        }
        FirmwareChanges.Change change = new FirmwareChanges.Change(UUID.randomUUID(), artifact, body.get("previousVersion").asString(),
                body.get("newVersion").asString(), "gateway", FirmwareChanges.now(), text(body, "commitId"), text(body, "firmwareBuildId"), "pending");
        tx.inTransaction(principal, c -> {
            FirmwareChanges.insert(c, principal.tenantId(), change, false);
            outbox.write(c, FirmwareChanges.committedEvent(principal.tenantId(), change), RejectionAudit.trace(principal.traceId()));
            return null;
        });
        return ResponseEntity.created(URI.create(CHANGES + "/" + change.id())).contentType(MediaType.APPLICATION_JSON)
                .body(ApiEnvelope.write(ApiEnvelope.of(FirmwareChanges.changeJson(change), principal, principal.traceId())));
    }

    @GetMapping(CHANGES + "/{firmwareChangeId}/impact")
    public ResponseEntity<String> impact(HttpServletRequest request, @PathVariable("firmwareChangeId") String firmwareChangeId) throws SQLException {
        TenantPrincipal principal = principal(request, READ_ROLES);
        noQuery(request);
        UUID id = pathId(firmwareChangeId, "firmwareChangeId");
        Optional<ObjectNode> impact = tx.inTransaction(principal, c -> FirmwareChanges.findImpact(c, principal.tenantId(), id));
        if (impact.isEmpty()) {
            throw ApiException.notFound();
        }
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON)
                .body(ApiEnvelope.write(ApiEnvelope.of(impact.get(), principal, principal.traceId())));
    }

    // ------------------------------------------------------------------ validation

    /** The submission body, validated against FirmwareChangeSubmission; every violation is listed with its pointer. */
    private static JsonNode body(HttpServletRequest request) throws IOException {
        byte[] bytes;
        try (InputStream in = request.getInputStream()) {
            bytes = in.readNBytes(MAX_BODY_BYTES + 1);
        }
        if (bytes.length > MAX_BODY_BYTES) {
            throw new ApiException(ProblemType.PAYLOAD_TOO_LARGE, "The request body exceeds " + MAX_BODY_BYTES + " bytes.", null, List.of());
        }
        JsonNode body;
        try {
            body = ApiEnvelope.mapper().readTree(new String(bytes, StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            throw ApiException.badRequest("The request body is not valid JSON.", new FieldError("", "not valid JSON"));
        }
        if (body == null || !body.isObject()) {
            throw ApiException.badRequest("The request body must be a JSON object.", new FieldError("", "must be an object"));
        }
        List<FieldError> errors = new ArrayList<>();
        for (Map.Entry<String, JsonNode> e : body.properties()) {
            if (!FIELDS.contains(e.getKey())) {
                errors.add(new FieldError("/" + e.getKey(), "not a field of FirmwareChangeSubmission"));
            }
        }
        JsonNode artifact = body.get("artifactCanonicalId");
        if (artifact == null || !artifact.isString() || !UUID_FORM.matcher(artifact.asString()).matches()) {
            errors.add(new FieldError("/artifactCanonicalId", "required, a lowercase UUID"));
        }
        string(body, "previousVersion", 64, true, errors);
        string(body, "newVersion", 64, true, errors);
        string(body, "commitId", 128, false, errors);
        string(body, "firmwareBuildId", 128, false, errors);
        if (!errors.isEmpty()) {
            throw new ApiException(ProblemType.BAD_REQUEST, "The firmware change is not valid.", null, errors);
        }
        return body;
    }

    private static void string(JsonNode body, String field, int max, boolean required, List<FieldError> errors) {
        JsonNode v = body.get(field);
        if (v == null) {
            if (required) {
                errors.add(new FieldError("/" + field, "required"));
            }
            return;
        }
        if (!v.isString() || v.asString().isEmpty() || v.asString().length() > max) {
            errors.add(new FieldError("/" + field, "a string of 1 to " + max + " characters"));
        }
    }

    private static String text(JsonNode body, String field) {
        JsonNode v = body.get(field);
        return v == null ? null : v.asString();
    }

    private TenantPrincipal principal(HttpServletRequest request, Set<String> allowed) {
        TenantPrincipal principal = PrincipalContext.tenant().orElseThrow(() -> new ApiException(ProblemType.UNAUTHORIZED,
                "A verified principal is required.", null, List.of()));
        if (principal.roles().stream().noneMatch(allowed::contains)) {
            audit.roleDenied(principal.tenantId(), principal.subject(), request.getRequestURI(), principal.traceId());
            throw new ApiException(ProblemType.FORBIDDEN, "The principal's role does not allow this operation.", null, List.of());
        }
        return principal;
    }

    /** Neither operation takes a query parameter. Reads the query string only, so a form-encoded body is never parsed as parameters. */
    private static void noQuery(HttpServletRequest request) {
        String query = request.getQueryString();
        if (query != null && !query.isEmpty()) {
            String name = query.split("[=&]", 2)[0];
            throw ApiException.badRequest("Unknown query parameter: " + name + ".", new FieldError("/" + name, "not a parameter of this operation"));
        }
    }

    private static UUID pathId(String value, String name) {
        if (!UUID_FORM.matcher(value).matches()) {
            throw ApiException.badRequest("The " + name + " is not a lowercase UUID.", new FieldError("/" + name, "not a lowercase UUID"));
        }
        return UUID.fromString(value);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<String> problem(Exception error) {
        String traceId = PrincipalContext.tenant().map(TenantPrincipal::traceId).orElse(null);
        Problems.Response response = Problems.from(error, traceId);
        return ResponseEntity.status(response.status()).contentType(MediaType.valueOf(Problems.CONTENT_TYPE)).body(ApiEnvelope.write(response.body()));
    }
}
