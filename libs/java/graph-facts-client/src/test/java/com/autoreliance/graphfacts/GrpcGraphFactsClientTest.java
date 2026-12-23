package com.autoreliance.graphfacts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphFactsServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Task 9.11b unit tests of the network binding (no container; an in-process gRPC server stands in for integration-intelligence): the
 * principal travels as {@code authorization: Bearer} metadata, the server's status reaches the caller unchanged, and a call that does not
 * answer in time ends at the deadline. All data is fictional.
 */
class GrpcGraphFactsClientTest {

    final AtomicReference<String> authorization = new AtomicReference<>();
    Server server;
    ManagedChannel channel;

    void start(GraphFactsServiceGrpc.GraphFactsServiceImplBase service) throws Exception {
        String name = InProcessServerBuilder.generateName();
        ServerInterceptor capture = new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                authorization.set(headers.get(GrpcGraphFactsClient.AUTHORIZATION));
                return next.startCall(call, headers);
            }
        };
        server = InProcessServerBuilder.forName(name).directExecutor().addService(ServerInterceptors.intercept(service, capture)).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void stop() {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    static GetSnapshotGraphFactsRequest request() {
        return GetSnapshotGraphFactsRequest.newBuilder().setTenantId("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d")
                .setSnapshotCanonicalId("7c9e6679-7425-40de-944b-e07fc1f90ae7").build();
    }

    @Test
    void thePrincipalTravelsAsBearerMetadata() throws Exception {
        start(new GraphFactsServiceGrpc.GraphFactsServiceImplBase() {
            @Override
            public void getSnapshotGraphFacts(GetSnapshotGraphFactsRequest r, StreamObserver<GetSnapshotGraphFactsResponse> out) {
                out.onNext(GetSnapshotGraphFactsResponse.newBuilder().setSnapshotCanonicalId(r.getSnapshotCanonicalId()).setGraphVersion(3).build());
                out.onCompleted();
            }
        });
        GetSnapshotGraphFactsResponse response = new GrpcGraphFactsClient(channel, () -> "fictional.jws.token").getSnapshotGraphFacts(request());
        assertThat(response.getGraphVersion()).isEqualTo(3);
        assertThat(authorization.get()).isEqualTo("Bearer fictional.jws.token");
    }

    @Test
    void theServersStatusReachesTheCallerAndNoTokenMeansNoHeader() throws Exception {
        start(new GraphFactsServiceGrpc.GraphFactsServiceImplBase() {
            @Override
            public void getSnapshotGraphFacts(GetSnapshotGraphFactsRequest r, StreamObserver<GetSnapshotGraphFactsResponse> out) {
                out.onError(Status.PERMISSION_DENIED.withDescription("tenant_id differs").asRuntimeException());
            }
        });
        assertThatThrownBy(() -> new GrpcGraphFactsClient(channel, () -> null).getSnapshotGraphFacts(request()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
        assertThat(authorization.get()).isNull();
    }

    @Test
    void aCallThatDoesNotAnswerEndsAtTheDeadline() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).addService(new GraphFactsServiceGrpc.GraphFactsServiceImplBase() {
            @Override
            public void getSnapshotGraphFacts(GetSnapshotGraphFactsRequest r, StreamObserver<GetSnapshotGraphFactsResponse> out) {
                // never answers
            }
        }).build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        GrpcGraphFactsClient client = new GrpcGraphFactsClient(channel, () -> "t", Duration.ofMillis(200), List.of());
        assertThatThrownBy(() -> client.getSnapshotGraphFacts(request()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED));
        never.countDown();
        assertThatThrownBy(() -> new GrpcGraphFactsClient(channel, () -> "t", Duration.ZERO, List.of())).isInstanceOf(IllegalArgumentException.class);
    }
}
