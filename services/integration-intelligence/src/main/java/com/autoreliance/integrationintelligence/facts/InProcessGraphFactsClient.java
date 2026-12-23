package com.autoreliance.integrationintelligence.facts;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.graphfacts.GraphFactsClient;
import com.autoreliance.tenancy.MissingTenantException;
import com.autoreliance.tenancy.PrincipalContext;
import com.autoreliance.tenancy.Rejection;
import com.autoreliance.tenancy.RequestPrincipal;
import com.autoreliance.tenancy.TenantGuard;
import com.autoreliance.tenancy.TenantMismatchException;
import com.autoreliance.tenancy.TenantPrincipal;
import io.grpc.Status;

/**
 * The in-process binding of {@link GraphFactsClient} for the integration-config deployable (task 9.11b; design "Contract calls inside a
 * deployable"). An in-process call carries the caller's verified principal object, bound to the request thread by the caller's principal
 * filter, instead of a token: a token minted for configuration-assurance has that audience and would not verify here. integration-intelligence
 * re-checks it on entry ({@link TenantGuard#receiveInProcess}), with the same outcomes and audit events as the gRPC interceptor: no tenant
 * principal is {@code UNAUTHENTICATED}, a {@code tenant_id} that differs from the principal's tenant is {@code PERMISSION_DENIED} and audited.
 * It then calls the same {@link GraphFactsCore} as the gRPC service, so both bindings return identical facts.
 */
public final class InProcessGraphFactsClient implements GraphFactsClient {

    static final String CONTEXT = "integration-intelligence";
    private final GraphFactsCore core;
    private final Rejection.Listener audit;

    public InProcessGraphFactsClient(GraphFactsCore core, Rejection.Listener audit) {
        this.core = core;
        this.audit = audit;
    }

    @Override
    public GetSnapshotGraphFactsResponse getSnapshotGraphFacts(GetSnapshotGraphFactsRequest request) {
        RequestPrincipal principal = PrincipalContext.current().orElse(null);
        TenantPrincipal tenant;
        try {
            tenant = TenantGuard.receiveInProcess(principal, request.getTenantId(), CONTEXT);
        } catch (MissingTenantException e) {
            audit.rejected(new Rejection(principal == null ? Rejection.Kind.UNAUTHENTICATED : Rejection.Kind.NO_TENANT, e.getMessage(),
                    principal == null ? null : principal.subject(), null, request.getTenantId(), GraphFactsCore.METHOD));
            throw Status.UNAUTHENTICATED.withDescription("a verified tenant principal is required").asRuntimeException();
        } catch (TenantMismatchException e) {
            TenantPrincipal p = (TenantPrincipal) principal;
            audit.rejected(new Rejection(Rejection.Kind.TENANT_MISMATCH, "tenant_id differs from the principal tenant", p.subject(),
                    p.tenantId().toString(), request.getTenantId(), GraphFactsCore.METHOD));
            throw Status.PERMISSION_DENIED.withDescription("tenant_id differs from the principal tenant").asRuntimeException();
        }
        return core.get(tenant, request);
    }
}
