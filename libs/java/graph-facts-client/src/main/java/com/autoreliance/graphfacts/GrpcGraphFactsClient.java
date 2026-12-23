package com.autoreliance.graphfacts;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphFactsServiceGrpc;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The network binding of {@link GraphFactsClient} (task 9.11b): a blocking call to {@code autoreliance.integration.v1.GraphFactsService} over
 * a gRPC channel, with the caller's Internal_Principal as {@code authorization: Bearer <jws>} metadata (the transport of task 4.4; the
 * token must be minted for the audience {@code integration-intelligence}) and a deadline, so a caller never blocks indefinitely
 * (Req 21.5). Extra client interceptors, for example the trace interceptor of the observability library, run before the call.
 */
public final class GrpcGraphFactsClient implements GraphFactsClient {

    public static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    public static final Duration DEFAULT_DEADLINE = Duration.ofSeconds(5);

    private final GraphFactsServiceGrpc.GraphFactsServiceBlockingStub stub;
    private final Duration deadline;

    /**
     * @param channel   a channel to the integration-intelligence gRPC server; this class does not close it
     * @param principal the caller's current Internal_Principal token for each call (never cached here, never logged)
     */
    public GrpcGraphFactsClient(Channel channel, Supplier<String> principal, Duration deadline, List<ClientInterceptor> interceptors) {
        if (deadline == null || deadline.isNegative() || deadline.isZero()) {
            throw new IllegalArgumentException("a call needs a positive deadline");
        }
        ClientInterceptor auth = new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method, CallOptions options, Channel next) {
                return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, options)) {
                    @Override
                    public void start(Listener<RespT> listener, Metadata headers) {
                        String token = principal.get();
                        if (token != null && !token.isBlank()) {
                            headers.put(AUTHORIZATION, "Bearer " + token);
                        }
                        super.start(listener, headers);
                    }
                };
            }
        };
        Channel intercepted = ClientInterceptors.intercept(channel, auth);
        for (ClientInterceptor extra : interceptors) {
            intercepted = ClientInterceptors.intercept(intercepted, extra);
        }
        this.stub = GraphFactsServiceGrpc.newBlockingStub(intercepted);
        this.deadline = deadline;
    }

    public GrpcGraphFactsClient(Channel channel, Supplier<String> principal) {
        this(channel, principal, DEFAULT_DEADLINE, List.of());
    }

    @Override
    public GetSnapshotGraphFactsResponse getSnapshotGraphFacts(GetSnapshotGraphFactsRequest request) {
        return stub.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS).getSnapshotGraphFacts(request);
    }
}
