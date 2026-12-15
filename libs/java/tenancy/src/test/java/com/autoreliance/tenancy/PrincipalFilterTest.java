package com.autoreliance.tenancy;

import static com.autoreliance.tenancy.Tokens.TENANT_A;
import static com.autoreliance.tenancy.Tokens.TENANT_B;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.JsonNode;

/** Unit tests of the HTTP filter (task 4.4): bare header, header-versus-principal mismatch, operator routes. */
class PrincipalFilterTest {

    static final String AUD = "release-assurance";
    static final String HEALTH = "/api/v1/release-assurance/health";
    final Tokens tokens = Tokens.generate("internal-principal:1");
    final List<Rejection> rejections = new ArrayList<>();
    final PrincipalFilter filter = new PrincipalFilter(tokens.verifier(), AUD, Set.of(HEALTH), rejections::add);

    record Result(MockHttpServletResponse response, RequestPrincipal seen, boolean reached) {
        JsonNode problem() {
            return Tokens.MAPPER.readTree(response.getContentAsByteArray());
        }
    }

    Result call(String path, String bearer, String... tenantHeaders) throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", path);
        if (bearer != null) {
            req.addHeader("Authorization", "Bearer " + bearer);
        }
        for (String h : tenantHeaders) {
            req.addHeader(PrincipalFilter.TENANT_HEADER, h);
        }
        MockHttpServletResponse res = new MockHttpServletResponse();
        AtomicReference<RequestPrincipal> seen = new AtomicReference<>();
        boolean[] reached = {false};
        MockFilterChain chain = new MockFilterChain(new jakarta.servlet.http.HttpServlet() {
            @Override
            protected void service(jakarta.servlet.http.HttpServletRequest r, jakarta.servlet.http.HttpServletResponse s) {
                reached[0] = true;
                seen.set(PrincipalContext.current().orElse(null));
            }
        });
        filter.doFilter(req, res, chain);
        assertThat(PrincipalContext.current()).as("cleared after the request").isEmpty();
        return new Result(res, seen.get(), reached[0]);
    }

    static void problem(Result r, int status) {
        assertThat(r.reached()).isFalse();
        assertThat(r.response().getStatus()).isEqualTo(status);
        assertThat(r.response().getContentType()).isEqualTo("application/problem+json");
        assertThat(r.problem().get("status").asInt()).isEqualTo(status);
        // The contract's Problem schema: the platform type URI and a correlationId (task 7.6).
        assertThat(r.problem().get("type").asString()).isEqualTo("https://errors.autoreliance.example/" + (status == 401 ? "unauthorized" : "forbidden"));
        assertThat(java.util.UUID.fromString(r.problem().get("correlationId").asString()).toString()).isEqualTo(r.problem().get("correlationId").asString());
    }

    @Test
    void theHealthProbeNeedsNoPrincipal() throws Exception {
        assertThat(call(HEALTH, null).reached()).isTrue();
    }

    @Test
    void aValidPrincipalIsBoundForTheRequest() throws Exception {
        Result r = call("/api/v1/release-assurance/verdicts", tokens.tenantToken(TENANT_A, AUD), TENANT_A);
        assertThat(r.reached()).isTrue();
        assertThat(r.seen()).isInstanceOfSatisfying(TenantPrincipal.class, t -> assertThat(t.tenantId()).isEqualTo(UUID.fromString(TENANT_A)));
        assertThat(rejections).isEmpty();
    }

    @Test
    void aBareTenantHeaderWithoutAPrincipalIsRejected() throws Exception {
        Result r = call("/api/v1/release-assurance/verdicts", null, TENANT_A);
        problem(r, 401);
        assertThat(r.problem().get("detail").asString()).contains("bare X-Tenant-Id");
        assertThat(r.response().getHeader("WWW-Authenticate")).isEqualTo("Bearer");
        assertThat(rejections).singleElement().satisfies(x -> {
            assertThat(x.kind()).isEqualTo(Rejection.Kind.UNAUTHENTICATED);
            assertThat(x.claimedTenant()).isEqualTo(TENANT_A);
        });
    }

    @Test
    void noPrincipalOrAnInvalidOneIsRejected() throws Exception {
        problem(call("/api/v1/release-assurance/verdicts", null), 401);
        problem(call("/api/v1/release-assurance/verdicts", "garbage"), 401);
        problem(call("/api/v1/release-assurance/verdicts", tokens.tenantToken(TENANT_A, "data-readiness")), 401);
        problem(call("/api/v1/release-assurance/verdicts", Tokens.generate("internal-principal:1").tenantToken(TENANT_A, AUD)), 401);
        assertThat(rejections).hasSize(4).allSatisfy(x -> assertThat(x.kind()).isEqualTo(Rejection.Kind.UNAUTHENTICATED));
    }

    @Test
    void twoAuthorizationHeadersAreRejected() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/api/v1/release-assurance/verdicts");
        req.addHeader("Authorization", "Bearer " + tokens.tenantToken(TENANT_A, AUD));
        req.addHeader("Authorization", "Bearer " + tokens.tenantToken(TENANT_B, AUD));
        MockHttpServletResponse res = new MockHttpServletResponse();
        filter.doFilter(req, res, new MockFilterChain());
        assertThat(res.getStatus()).isEqualTo(401);
    }

    @Test
    void aTenantHeaderThatDiffersFromThePrincipalIsRejected() throws Exception {
        Result r = call("/api/v1/release-assurance/verdicts", tokens.tenantToken(TENANT_A, AUD), TENANT_B);
        problem(r, 403);
        assertThat(rejections).singleElement().satisfies(x -> {
            assertThat(x.kind()).isEqualTo(Rejection.Kind.TENANT_MISMATCH);
            assertThat(x.principalTenant()).isEqualTo(TENANT_A);
            assertThat(x.claimedTenant()).isEqualTo(TENANT_B);
        });
        problem(call("/api/v1/release-assurance/verdicts", tokens.tenantToken(TENANT_A, AUD), TENANT_A, TENANT_B), 403);
    }

    @Test
    void aPrincipalWithNoTenantCannotCallATenantRoute() throws Exception {
        Result r = call("/api/v1/release-assurance/verdicts", tokens.operatorToken(TENANT_A, AUD));
        problem(r, 403);
        assertThat(rejections).singleElement().satisfies(x -> assertThat(x.kind()).isEqualTo(Rejection.Kind.NO_TENANT));
    }

    // ------------------------------------------------------------------ /admin/*

    @Test
    void anOperatorReachesAnAdminRouteAndTheTargetIsNeverTheCallerTenant() throws Exception {
        AtomicReference<Throwable> tenantRead = new AtomicReference<>();
        AtomicReference<UUID> target = new AtomicReference<>();
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/admin/v1/layout-cache/" + TENANT_B);
        req.addHeader("Authorization", "Bearer " + tokens.operatorToken(TENANT_B, AUD));
        filter.doFilter(req, new MockHttpServletResponse(), new MockFilterChain(new jakarta.servlet.http.HttpServlet() {
            @Override
            protected void service(jakarta.servlet.http.HttpServletRequest r, jakarta.servlet.http.HttpServletResponse s) {
                assertThat(PrincipalContext.tenant()).isEmpty();
                try {
                    PrincipalContext.requireTenantId();
                } catch (MissingTenantException e) {
                    tenantRead.set(e);
                }
                target.set(PrincipalContext.operator().orElseThrow().targetTenantId().orElseThrow());
            }
        }));
        assertThat(tenantRead.get()).as("the caller-tenant accessor refuses an operator").isInstanceOf(MissingTenantException.class);
        assertThat(target.get()).isEqualTo(UUID.fromString(TENANT_B));
        assertThat(rejections).isEmpty();
    }

    @Test
    void anAdminRejectionCarriesTheInstanceAndTheTraceId() throws Exception {
        // Task 7.17: the admin contract requires detail, instance, and traceId on every problem.
        String path = "/admin/v1/layout-cache/" + TENANT_A;
        MockHttpServletRequest req = new MockHttpServletRequest("GET", path);
        req.addHeader("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
        MockHttpServletResponse res = new MockHttpServletResponse();
        filter.doFilter(req, res, new MockFilterChain());
        JsonNode body = Tokens.MAPPER.readTree(res.getContentAsByteArray());
        assertThat(res.getStatus()).isEqualTo(401);
        assertThat(body.get("instance").asString()).isEqualTo(path);
        assertThat(body.get("traceId").asString()).isEqualTo("0af7651916cd43dd8448eb211c80319c");
        Result forbidden = call(path, tokens.tenantToken(TENANT_A, AUD));
        problem(forbidden, 403);
        assertThat(forbidden.problem().get("traceId").asString()).matches("[0-9a-f]{32}");
        // A tenant route keeps the body it had.
        Result tenant = call("/api/v1/release-assurance/verdicts", null);
        assertThat(tenant.problem().has("instance")).isFalse();
        assertThat(tenant.problem().has("traceId")).isFalse();
    }

    @Test
    void anAdminCallWhoseRejectionCannotBeAuditedIs503AndATenantRouteFailure() throws Exception {
        PrincipalFilter failing = new PrincipalFilter(tokens.verifier(), AUD, Set.of(HEALTH), r -> {
            throw new IllegalStateException("the outbox is down (fictional)");
        });
        MockHttpServletResponse res = new MockHttpServletResponse();
        failing.doFilter(new MockHttpServletRequest("GET", "/admin/v1/layout-cache/" + TENANT_A), res, new MockFilterChain());
        assertThat(res.getStatus()).isEqualTo(503);
        JsonNode body = Tokens.MAPPER.readTree(res.getContentAsByteArray());
        assertThat(body.get("type").asString()).isEqualTo("https://errors.autoreliance.example/service-unavailable");
        assertThat(body.get("detail").asString()).isEqualTo("the audit record could not be written");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> failing.doFilter(new MockHttpServletRequest("GET",
                "/api/v1/release-assurance/verdicts"), new MockHttpServletResponse(), new MockFilterChain()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aTenantPrincipalCannotCallAnAdminRoute() throws Exception {
        problem(call("/admin/v1/layout/" + TENANT_A, tokens.tenantToken(TENANT_A, AUD)), 403);
        assertThat(rejections).singleElement().satisfies(x -> assertThat(x.kind()).isEqualTo(Rejection.Kind.NOT_OPERATOR));
    }

    @Test
    void anOperatorTargetThatDiffersFromThePathIsRejected() throws Exception {
        problem(call("/admin/v1/layout/" + TENANT_A, tokens.operatorToken(TENANT_B, AUD)), 403);
        problem(call("/admin/v1/layout/" + TENANT_A, tokens.operatorToken(null, AUD)), 403);
        problem(call("/admin/v1/layout/" + TENANT_A, tokens.operatorToken(TENANT_A, AUD), TENANT_A), 403);
        assertThat(rejections).hasSize(3);
    }

    // ------------------------------------------------------------------ in-process calls

    @Test
    void anInProcessCrossContextCallWithAMismatchedTenantIsRejected() throws Exception {
        RequestPrincipal principal = tokens.verifier().verify(tokens.tenantToken(TENANT_A, AUD), AUD);
        assertThat(TenantGuard.receiveInProcess(principal, TENANT_A, "integration-intelligence").tenantId())
                .isEqualTo(UUID.fromString(TENANT_A));
        assertThatThrownBy(() -> TenantGuard.receiveInProcess(principal, TENANT_B, "integration-intelligence"))
                .isInstanceOf(TenantMismatchException.class).hasMessageContaining(TENANT_B);
        RequestPrincipal operator = tokens.verifier().verify(tokens.operatorToken(TENANT_A, AUD), AUD);
        assertThatThrownBy(() -> TenantGuard.receiveInProcess(operator, TENANT_A, "integration-intelligence"))
                .isInstanceOf(MissingTenantException.class);
        assertThatThrownBy(() -> TenantGuard.requireAuthorized(Set.of(UUID.fromString(TENANT_A)), UUID.fromString(TENANT_B)))
                .isInstanceOf(TenantMismatchException.class);
        assertThatThrownBy(() -> TenantGuard.requireSameTenant((TenantPrincipal) principal, TENANT_B, "event tenantId"))
                .isInstanceOf(TenantMismatchException.class);
    }
}
