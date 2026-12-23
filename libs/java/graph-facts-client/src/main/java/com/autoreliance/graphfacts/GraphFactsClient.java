package com.autoreliance.graphfacts;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;

/**
 * The graph facts contract as a caller sees it (task 9.11b; design "Contract calls inside a deployable"): configuration-assurance depends on
 * this interface only. Inside the integration-config deployable it is bound to integration-intelligence's in-process adapter, which takes
 * the caller's verified principal from the request thread; in a split deployment it is bound to {@link GrpcGraphFactsClient}, which sends
 * the caller's Internal_Principal over gRPC. Both reach the same service code, so they return identical facts for the same snapshot.
 *
 * <p>Errors are {@link io.grpc.StatusRuntimeException}s with the contract's codes on both bindings: {@code UNAUTHENTICATED} without a
 * verified principal, {@code PERMISSION_DENIED} when {@code tenant_id} differs from the principal's tenant, {@code INVALID_ARGUMENT} for a
 * malformed snapshot ID, and {@code NOT_FOUND} for a snapshot that is missing or belongs to another tenant (the same message for both).
 */
public interface GraphFactsClient {

    GetSnapshotGraphFactsResponse getSnapshotGraphFacts(GetSnapshotGraphFactsRequest request);
}
