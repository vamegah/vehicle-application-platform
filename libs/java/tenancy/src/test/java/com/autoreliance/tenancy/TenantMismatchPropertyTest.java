package com.autoreliance.tenancy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.DynamicMessage;
import io.grpc.CallOptions;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.ServerCalls;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.GenerationMode;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

/**
 * Task 4.10 property tests (jqwik, 100 tries each) of Property 31 for the HTTP filter, the gRPC interceptor, and the
 * in-process re-check: for a verified principal of any tenant and any tenant identifier that differs from it, the call
 * is rejected and the handler, the only writer of the probe state, never runs. Events are covered by the inbox
 * library's property (libs/java/inbox TenantMismatchEventPropertyTest). All data is fictional.
 */
class TenantMismatchPropertyTest {

    // Feature: autoreliance-phase1-foundation-release-wedge, Property 31: Tenant mismatch is rejected

    static final String AUD = "configuration-assurance";
    static final Tokens TOKENS = Tokens.generate("internal-principal:1");
    static final List<String> STATE = new CopyOnWriteArrayList<>();
    static Server server;
    static ManagedChannel channel;

    /** A principal tenant and a tenant identifier that differs from it. */
    record Mismatch(String principalTenant, String claimed) {
    }

    @Provide
    Arbitrary<Mismatch> mismatches() {
        Arbitrary<String> tenants = Arbitraries.create(() -> UUID.randomUUID().toString());
        return Combinators.combine(tenants, tenants, Arbitraries.integers().between(0, 2)).as((own, other, variant) -> switch (variant) {
            case 0 -> new Mismatch(own, other);
            case 1 -> new Mismatch(own, own.toUpperCase());
            default -> new Mismatch(own, own.substring(0, 35));
        }).filter(m -> !m.claimed().equals(m.principalTenant()));
    }

    @BeforeContainer
    static void startGrpc() throws Exception {
        String name = "tenant-mismatch-" + UUID.randomUUID();
        ServerServiceDefinition service = ServerServiceDefinition.builder("autoreliance.test.v1.Validation")
                .addMethod(PrincipalServerInterceptorTest.VALIDATE, ServerCalls.asyncUnaryCall((req, out) -> {
                    STATE.add("grpc " + PrincipalContext.requireTenantId());
                    out.onNext(req);
                    out.onCompleted();
                })).build();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(ServerInterceptors.intercept(service, new PrincipalServerInterceptor(TOKENS.verifier(), AUD, Rejection.Listener.NONE)))
                .build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterContainer
    static void stopGrpc() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    @Property(tries = 100, generation = GenerationMode.RANDOMIZED)
    void anHttpTenantHeaderThatDiffersFromThePrincipalIsRejected(@ForAll("mismatches") Mismatch m) throws Exception {
        STATE.clear();
        List<Rejection> rejections = new CopyOnWriteArrayList<>();
        PrincipalFilter filter = new PrincipalFilter(TOKENS.verifier(), AUD, Set.of(), rejections::add);
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/v1/configuration-assurance/validations");
        req.addHeader("Authorization", "Bearer " + TOKENS.tenantToken(m.principalTenant(), AUD));
        req.addHeader(PrincipalFilter.TENANT_HEADER, m.claimed());
        MockHttpServletResponse res = new MockHttpServletResponse();
        filter.doFilter(req, res, new MockFilterChain(new jakarta.servlet.http.HttpServlet() {
            @Override
            protected void service(jakarta.servlet.http.HttpServletRequest r, jakarta.servlet.http.HttpServletResponse s) {
                STATE.add("http " + PrincipalContext.requireTenantId());
            }
        }));
        assertThat(res.getStatus()).isEqualTo(403);
        assertThat(res.getContentType()).isEqualTo("application/problem+json");
        assertThat(STATE).as("no state change").isEmpty();
        assertThat(rejections).singleElement().satisfies(r -> {
            assertThat(r.kind()).isEqualTo(Rejection.Kind.TENANT_MISMATCH);
            assertThat(r.claimedTenant()).isEqualTo(m.claimed());
        });
    }

    @Property(tries = 100, generation = GenerationMode.RANDOMIZED)
    void aGrpcTenantIdThatDiffersFromThePrincipalIsPermissionDenied(@ForAll("mismatches") Mismatch m) {
        STATE.clear();
        Metadata md = new Metadata();
        md.put(PrincipalServerInterceptor.AUTHORIZATION, "Bearer " + TOKENS.tenantToken(m.principalTenant(), AUD));
        var ch = ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(md));
        DynamicMessage request = PrincipalServerInterceptorTest.request(PrincipalServerInterceptorTest.REQUEST, m.claimed());
        assertThatThrownBy(() -> ClientCalls.blockingUnaryCall(ch, PrincipalServerInterceptorTest.VALIDATE, CallOptions.DEFAULT, request))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
        assertThat(STATE).as("no state change").isEmpty();
    }

    @Property(tries = 100, generation = GenerationMode.RANDOMIZED)
    void anInProcessCallOrEventTenantThatDiffersFromThePrincipalIsRejected(@ForAll("mismatches") Mismatch m) throws Exception {
        RequestPrincipal principal = TOKENS.verifier().verify(TOKENS.tenantToken(m.principalTenant(), AUD), AUD);
        assertThatThrownBy(() -> TenantGuard.receiveInProcess(principal, m.claimed(), "integration-intelligence"))
                .isInstanceOf(TenantMismatchException.class);
        assertThatThrownBy(() -> TenantGuard.requireSameTenant((TenantPrincipal) principal, m.claimed(), "event tenantId"))
                .isInstanceOf(TenantMismatchException.class);
    }
}
