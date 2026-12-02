package com.autoreliance.observability;

import com.autoreliance.events.TraceHeaders;
import com.autoreliance.events.TraceHeaders.TraceContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.util.Map;

/**
 * The process's OpenTelemetry setup (task 4.5, Req 19.1): W3C trace context propagation only, a tracer named for the
 * context, and spans exported over OTLP gRPC to the collector ({@code OTEL_EXPORTER_OTLP_ENDPOINT}, default
 * {@code http://otel-collector:4317} in compose). Every transport helper of this library takes a {@code Telemetry}.
 */
public final class Telemetry implements AutoCloseable {

    public static final String ZERO_TRACE_ID = "0".repeat(32);
    public static final String ZERO_SPAN_ID = "0".repeat(16);
    static final AttributeKey<String> SERVICE_NAME = AttributeKey.stringKey("service.name");

    private final OpenTelemetrySdk sdk;
    private final Tracer tracer;
    private final String context;

    private Telemetry(OpenTelemetrySdk sdk, String context) {
        this.sdk = sdk;
        this.context = context;
        this.tracer = sdk.getTracer("com.autoreliance." + context);
    }

    /** Production setup: batch export over OTLP gRPC to {@code otlpEndpoint}. */
    public static Telemetry otlp(String context, String otlpEndpoint) {
        return create(context, OtlpGrpcSpanExporter.builder().setEndpoint(otlpEndpoint).build(), true);
    }

    /** Any exporter; {@code batch=false} exports each span when it ends (tests use the in-memory exporter). */
    public static Telemetry create(String context, SpanExporter exporter, boolean batch) {
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .setResource(Resource.getDefault().merge(Resource.create(Attributes.of(SERVICE_NAME, context))))
                .addSpanProcessor(batch ? BatchSpanProcessor.builder(exporter).build() : SimpleSpanProcessor.create(exporter))
                .build();
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder().setTracerProvider(provider)
                .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance())).build();
        return new Telemetry(sdk, context);
    }

    public OpenTelemetry openTelemetry() {
        return sdk;
    }

    public Tracer tracer() {
        return tracer;
    }

    /** The bounded context this process serves (the {@code service.name} resource and the metrics label). */
    public String context() {
        return context;
    }

    /** The current span as the W3C context the event libraries store ({@code OutboxWriter.write}); null without a span. */
    public static TraceContext currentTraceContext() {
        SpanContext sc = Span.current().getSpanContext();
        if (!sc.isValid()) {
            return null;
        }
        return new TraceContext("00-" + sc.getTraceId() + "-" + sc.getSpanId() + "-" + sc.getTraceFlags().asHex(),
                sc.getTraceState().isEmpty() ? null : w3cTraceState(sc));
    }

    /** A remote parent context from a stored W3C trace context. */
    public Context contextOf(TraceContext trace) {
        if (trace == null || !TraceHeaders.validTraceparent(trace.traceparent())) {
            return Context.root();
        }
        Map<String, String> carrier = trace.tracestate() == null ? Map.of("traceparent", trace.traceparent())
                : Map.of("traceparent", trace.traceparent(), "tracestate", trace.tracestate());
        return sdk.getPropagators().getTextMapPropagator().extract(Context.root(), carrier, MAP_GETTER);
    }

    /** Flushes and shuts down the exporter. */
    @Override
    public void close() {
        sdk.close();
    }

    private static String w3cTraceState(SpanContext sc) {
        StringBuilder out = new StringBuilder();
        sc.getTraceState().forEach((k, v) -> out.append(out.isEmpty() ? "" : ",").append(k).append('=').append(v));
        return out.toString();
    }

    static final TextMapGetter<Map<String, String>> MAP_GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }

        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    };
}
