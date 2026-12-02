package com.autoreliance.observability;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapSetter;

/**
 * gRPC tracing (task 4.5): the client interceptor starts a CLIENT span and injects W3C trace context into call
 * metadata; the server interceptor extracts it, starts a SERVER span, and makes it current in every listener callback.
 * Put the server interceptor outside the tenancy interceptor so rejected calls are traced too.
 */
public final class GrpcTracing {

    private static final TextMapSetter<Metadata> SETTER = (md, k, v) -> md.put(Metadata.Key.of(k, Metadata.ASCII_STRING_MARSHALLER), v);
    private static final TextMapGetter<Metadata> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Metadata carrier) {
            return carrier.keys();
        }

        @Override
        public String get(Metadata carrier, String key) {
            return carrier == null ? null : carrier.get(Metadata.Key.of(key, Metadata.ASCII_STRING_MARSHALLER));
        }
    };

    private final Telemetry telemetry;

    public GrpcTracing(Telemetry telemetry) {
        this.telemetry = telemetry;
    }

    public ClientInterceptor clientInterceptor() {
        return new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method, CallOptions options, Channel next) {
                Span span = telemetry.tracer().spanBuilder(method.getFullMethodName()).setSpanKind(SpanKind.CLIENT)
                        .setAttribute("rpc.system", "grpc").setAttribute("rpc.method", method.getFullMethodName()).startSpan();
                Context ctx = Context.current().with(span);
                return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, options)) {
                    @Override
                    public void start(Listener<RespT> listener, Metadata headers) {
                        telemetry.openTelemetry().getPropagators().getTextMapPropagator().inject(ctx, headers, SETTER);
                        super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(listener) {
                            @Override
                            public void onClose(Status status, Metadata trailers) {
                                end(span, status);
                                super.onClose(status, trailers);
                            }
                        }, headers);
                    }
                };
            }
        };
    }

    public ServerInterceptor serverInterceptor() {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call, Metadata headers,
                    ServerCallHandler<ReqT, RespT> next) {
                String method = call.getMethodDescriptor().getFullMethodName();
                Context parent = telemetry.openTelemetry().getPropagators().getTextMapPropagator().extract(Context.root(), headers, GETTER);
                Span span = telemetry.tracer().spanBuilder(method).setParent(parent).setSpanKind(SpanKind.SERVER)
                        .setAttribute("rpc.system", "grpc").setAttribute("rpc.method", method).startSpan();
                Context ctx = parent.with(span);
                ServerCall<ReqT, RespT> traced = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
                    @Override
                    public void close(Status status, Metadata trailers) {
                        end(span, status);
                        super.close(status, trailers);
                    }
                };
                ServerCall.Listener<ReqT> delegate;
                try (Scope ignored = ctx.makeCurrent()) {
                    delegate = next.startCall(traced, headers);
                }
                return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
                    @Override
                    public void onMessage(ReqT message) {
                        try (Scope ignored = ctx.makeCurrent()) {
                            super.onMessage(message);
                        }
                    }

                    @Override
                    public void onHalfClose() {
                        try (Scope ignored = ctx.makeCurrent()) {
                            super.onHalfClose();
                        }
                    }

                    @Override
                    public void onCancel() {
                        try (Scope ignored = ctx.makeCurrent()) {
                            super.onCancel();
                        }
                    }

                    @Override
                    public void onComplete() {
                        try (Scope ignored = ctx.makeCurrent()) {
                            super.onComplete();
                        }
                    }

                    @Override
                    public void onReady() {
                        try (Scope ignored = ctx.makeCurrent()) {
                            super.onReady();
                        }
                    }
                };
            }
        };
    }

    private static void end(Span span, Status status) {
        span.setAttribute("rpc.grpc.status_code", status.getCode().value());
        if (!status.isOk()) {
            span.setStatus(StatusCode.ERROR, status.getCode().name());
        }
        span.end();
    }
}
