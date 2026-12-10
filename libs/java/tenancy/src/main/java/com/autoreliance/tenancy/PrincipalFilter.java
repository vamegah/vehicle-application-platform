package com.autoreliance.tenancy;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * HTTP filter of every context (Req 15.10, 15.11, 15.12). The Internal_Principal arrives as
 * {@code Authorization: Bearer <jws>} (the {@code tenantPrincipal} and {@code platformOperator} security schemes of
 * contracts/openapi/common/components.yaml).
 * <ul>
 *   <li>No principal, more than one, or one that fails verification: 401. A bare {@code X-Tenant-Id} is never
 *       accepted in place of a principal.</li>
 *   <li>Tenant routes: the principal must be a tenant principal (a principal with no tenant is rejected, 403);
 *       {@code X-Tenant-Id}, if present, is informational and must equal the principal's tenant (403 otherwise).</li>
 *   <li>{@code /admin/*} routes: the principal must be a platform operator whose {@code targetTenantId} equals the
 *       tenant in the path {@code /admin/v<N>/<resource>/{tenantId}}; {@code X-Tenant-Id} must be absent (403).</li>
 * </ul>
 * Errors are {@code application/problem+json} (RFC 9457). Every rejection goes to the {@link Rejection.Listener}, which
 * the context wires to its audit outbox. The principal is bound to {@link PrincipalContext} for the request.
 */
public final class PrincipalFilter implements Filter {

    public static final String TENANT_HEADER = "X-Tenant-Id";
    /** The base of the platform problem type URIs (the api library's ProblemType.BASE). */
    static final String PROBLEM_BASE = "https://errors.autoreliance.example/";
    private static final Pattern ADMIN = Pattern.compile("^/admin/v[0-9]+/[a-z][a-z0-9-]*/([^/]+)(?:/.*)?$");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final PrincipalVerifier verifier;
    private final String audience;
    private final Set<String> openPaths;
    private final Rejection.Listener listener;

    /**
     * @param audience  the receiving context, for example {@code release-assurance}
     * @param openPaths exact paths served without a principal (the internal health probe)
     */
    public PrincipalFilter(PrincipalVerifier verifier, String audience, Set<String> openPaths, Rejection.Listener listener) {
        this.verifier = verifier;
        this.audience = audience;
        this.openPaths = Set.copyOf(openPaths);
        this.listener = listener;
    }

    @Override
    public void doFilter(ServletRequest req, ServletResponse res, FilterChain chain) throws IOException, ServletException {
        HttpServletRequest request = (HttpServletRequest) req;
        HttpServletResponse response = (HttpServletResponse) res;
        String path = request.getRequestURI().substring(request.getContextPath().length());
        if (openPaths.contains(path)) {
            chain.doFilter(req, res);
            return;
        }
        List<String> tenantHeaders = Collections.list(request.getHeaders(TENANT_HEADER));
        String claimed = tenantHeaders.isEmpty() ? null : tenantHeaders.get(0);
        List<String> auth = Collections.list(request.getHeaders("Authorization"));
        if (auth.size() != 1 || !auth.get(0).startsWith("Bearer ")) {
            String reason = auth.size() > 1 ? "more than one Authorization header"
                    : claimed != null ? "a bare X-Tenant-Id without a verified Internal_Principal is rejected"
                    : "no Internal_Principal";
            reject(response, 401, new Rejection(Rejection.Kind.UNAUTHENTICATED, reason, null, null, claimed, path));
            return;
        }
        RequestPrincipal principal;
        try {
            principal = verifier.verify(auth.get(0).substring("Bearer ".length()).strip(), audience);
        } catch (PrincipalVerificationException e) {
            reject(response, 401, new Rejection(Rejection.Kind.UNAUTHENTICATED, e.getMessage(), null, null, claimed, path));
            return;
        }
        Rejection denied = path.startsWith("/admin/") ? checkAdmin(principal, path, tenantHeaders) : checkTenant(principal, path, tenantHeaders);
        if (denied != null) {
            reject(response, 403, denied);
            return;
        }
        try (PrincipalContext.Scope ignored = PrincipalContext.bind(principal)) {
            chain.doFilter(req, res);
        }
    }

    private static Rejection checkTenant(RequestPrincipal principal, String path, List<String> tenantHeaders) {
        if (!(principal instanceof TenantPrincipal tenant)) {
            return new Rejection(Rejection.Kind.NO_TENANT, "a principal with no tenant may call only /admin/ routes",
                    principal.subject(), null, null, path);
        }
        String own = tenant.tenantId().toString();
        for (String h : tenantHeaders) {
            if (!own.equals(h)) {
                return new Rejection(Rejection.Kind.TENANT_MISMATCH, "X-Tenant-Id differs from the principal tenant",
                        principal.subject(), own, h, path);
            }
        }
        return null;
    }

    private static Rejection checkAdmin(RequestPrincipal principal, String path, List<String> tenantHeaders) {
        if (!(principal instanceof OperatorPrincipal operator)) {
            return new Rejection(Rejection.Kind.NOT_OPERATOR, "/admin/ routes need the platform-operator role",
                    principal.subject(), principal instanceof TenantPrincipal t ? t.tenantId().toString() : null, null, path);
        }
        Matcher m = ADMIN.matcher(path);
        String pathTenant = m.matches() ? m.group(1) : null;
        if (pathTenant == null || operator.targetTenantId().isEmpty() || !operator.targetTenantId().get().toString().equals(pathTenant)) {
            return new Rejection(Rejection.Kind.NOT_OPERATOR, "the principal targetTenantId does not match the path tenant",
                    operator.subject(), null, pathTenant, path);
        }
        if (!tenantHeaders.isEmpty()) {
            return new Rejection(Rejection.Kind.TENANT_MISMATCH, "an operator call carries no X-Tenant-Id", operator.subject(), null,
                    tenantHeaders.get(0), path);
        }
        return null;
    }

    private void reject(HttpServletResponse response, int status, Rejection rejection) throws IOException {
        listener.rejected(rejection);
        // The Problem schema of contracts/openapi/common/components.yaml: a platform type URI and a correlationId are required (task 7.6,
        // as the Python middleware does since task 6.11).
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", PROBLEM_BASE + (status == 401 ? "unauthorized" : "forbidden"));
        body.put("title", status == 401 ? "Unauthorized" : "Forbidden");
        body.put("status", status);
        body.put("detail", rejection.reason());
        body.put("correlationId", UUID.randomUUID().toString());
        response.setStatus(status);
        if (status == 401) {
            response.setHeader("WWW-Authenticate", "Bearer");
        }
        response.setContentType("application/problem+json");
        response.getOutputStream().write(MAPPER.writeValueAsString(body).getBytes(StandardCharsets.UTF_8));
    }
}
