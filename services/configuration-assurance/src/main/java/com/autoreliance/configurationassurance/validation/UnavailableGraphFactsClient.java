package com.autoreliance.configurationassurance.validation;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.graphfacts.GraphFactsClient;
import io.grpc.Status;

/**
 * The binding of {@link GraphFactsClient} until task 10.6 wires the real one (decided by the user on 2026-12-24): every call is
 * {@code UNAVAILABLE}, so the rules that need graph facts come out not-evaluable with the reason, instead of being guessed.
 */
public final class UnavailableGraphFactsClient implements GraphFactsClient {

    @Override
    public GetSnapshotGraphFactsResponse getSnapshotGraphFacts(GetSnapshotGraphFactsRequest request) {
        throw Status.UNAVAILABLE.withDescription("the graph facts binding is wired in task 10.6").asRuntimeException();
    }
}
