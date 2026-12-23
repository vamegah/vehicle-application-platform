package com.autoreliance.integrationintelligence.facts;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphFactsServiceGrpc;
import com.autoreliance.tenancy.PrincipalServerInterceptor;
import com.autoreliance.tenancy.RequestPrincipal;
import com.autoreliance.tenancy.TenantPrincipal;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The network binding of the graph facts contract (task 9.11b): {@code autoreliance.integration.v1.GraphFactsService}. It runs behind the
 * shared {@link PrincipalServerInterceptor}, which has verified the Internal_Principal (audience {@code integration-intelligence}) and
 * rejected a {@code tenant_id} that differs from the principal's tenant with {@code PERMISSION_DENIED} and an audit event before this method
 * runs; it then reads the facts through {@link GraphFactsCore}. An unexpected error is {@code INTERNAL} with a generic description.
 */
public final class GraphFactsGrpcService extends GraphFactsServiceGrpc.GraphFactsServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(GraphFactsGrpcService.class);
    private final GraphFactsCore core;

    public GraphFactsGrpcService(GraphFactsCore core) {
        this.core = core;
    }

    @Override
    public void getSnapshotGraphFacts(GetSnapshotGraphFactsRequest request, StreamObserver<GetSnapshotGraphFactsResponse> responses) {
        RequestPrincipal principal = PrincipalServerInterceptor.PRINCIPAL.get();
        if (!(principal instanceof TenantPrincipal tenant)) {
            responses.onError(Status.UNAUTHENTICATED.withDescription("a verified tenant principal is required").asRuntimeException());
            return;
        }
        try {
            responses.onNext(core.get(tenant, request));
            responses.onCompleted();
        } catch (StatusRuntimeException e) {
            responses.onError(e);
        } catch (RuntimeException e) {
            LOG.error("graph facts read failed ({})", e.getClass().getSimpleName(), e);
            responses.onError(Status.INTERNAL.withDescription("an unexpected error occurred").asRuntimeException());
        }
    }
}
