package com.autoreliance.integrationintelligence.web;

import com.autoreliance.api.ApiEnvelope;
import com.autoreliance.api.ApiException;
import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.api.ProblemType;
import com.autoreliance.api.Problems;
import com.autoreliance.tenancy.PrincipalContext;
import com.autoreliance.tenancy.TenantPrincipal;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import tools.jackson.databind.node.ObjectNode;

/**
 * What every integration-intelligence REST controller shares (tasks 9.4 and 9.11a): the verified tenant principal and the contract's role
 * check (403 with an audit event), query and path validation, the envelope, and RFC 9457 problems for every error. The tenant is the
 * principal's, never a request value. Query parameters are read from the query string only, so a form-encoded body is never parsed as
 * parameters.
 */
abstract class IntegrationApiSupport {

    static final Pattern UUID_FORM = Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");

    private final RejectionAudit audit;

    IntegrationApiSupport(RejectionAudit audit) {
        this.audit = audit;
    }

    TenantPrincipal principal(HttpServletRequest request, Set<String> allowed) {
        TenantPrincipal principal = PrincipalContext.tenant().orElseThrow(() -> new ApiException(ProblemType.UNAUTHORIZED,
                "A verified principal is required.", null, List.of()));
        if (principal.roles().stream().noneMatch(allowed::contains)) {
            audit.roleDenied(principal.tenantId(), principal.subject(), request.getRequestURI(), principal.traceId());
            throw new ApiException(ProblemType.FORBIDDEN, "The principal's role does not allow this operation.", null, List.of());
        }
        return principal;
    }

    /** The query string's parameters (name to every value given); a name outside {@code allowed} is a 400. */
    static Map<String, List<String>> query(HttpServletRequest request, Set<String> allowed) {
        Map<String, List<String>> out = new LinkedHashMap<>();
        String raw = request.getQueryString();
        if (raw != null && !raw.isEmpty()) {
            for (String pair : raw.split("&")) {
                if (pair.isEmpty()) {
                    continue;
                }
                int eq = pair.indexOf('=');
                String name = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq), StandardCharsets.UTF_8);
                String value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                out.computeIfAbsent(name, n -> new ArrayList<>()).add(value);
            }
        }
        boolean paginated = allowed.contains("cursor");
        for (String name : out.keySet()) {
            // On a paginated route, offset and page reach PageRequest, which answers that pagination is cursor-based.
            if (!allowed.contains(name) && !(paginated && (name.equals("offset") || name.equals("page")))) {
                throw ApiException.badRequest("Unknown query parameter: " + name + ".", new FieldError("/" + name, "not a parameter of this operation"));
            }
        }
        return out;
    }

    static UUID pathId(String value, String name) {
        if (!UUID_FORM.matcher(value).matches()) {
            throw ApiException.badRequest("The " + name + " is not a lowercase UUID.", new FieldError("/" + name, "not a lowercase UUID"));
        }
        return UUID.fromString(value);
    }

    static ResponseEntity<String> ok(ObjectNode body) {
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(ApiEnvelope.write(body));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<String> problem(Exception error) {
        String traceId = PrincipalContext.tenant().map(TenantPrincipal::traceId).orElse(null);
        Problems.Response response = Problems.from(error, traceId);
        return ResponseEntity.status(response.status()).contentType(MediaType.valueOf(Problems.CONTENT_TYPE)).body(ApiEnvelope.write(response.body()));
    }
}
