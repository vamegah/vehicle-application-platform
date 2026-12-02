package com.autoreliance.observability;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.LoggingEvent;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.DeadLetterRecords.FailureKind;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.inbox.InboxConsumer.Kind;
import com.autoreliance.inbox.InboxConsumer.Outcome;
import com.autoreliance.inbox.InboxObserver;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Task 4.5 unit tests: the log format, the metrics endpoint (every required series), and the inbox observer. */
class LogsMetricsAndInboxTest {

    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    // ------------------------------------------------------------------ log format

    static JsonNode encode(JsonLogEncoder encoder, String message, Throwable error) {
        LoggerContext lc = new LoggerContext();
        LoggingEvent event = new LoggingEvent("fqcn", lc.getLogger("com.autoreliance.test"), Level.INFO, message, error, null);
        String line = new String(encoder.encode(event), StandardCharsets.UTF_8);
        assertThat(line).endsWith("\n").doesNotContain("\n\n");
        assertThat(line.strip()).doesNotContain("\n");
        return MAPPER.readTree(line);
    }

    @Test
    void everyLogLineCarriesATraceId() {
        Telemetry telemetry = Telemetry.create("data-readiness", InMemorySpanExporter.create(), false);
        JsonLogEncoder encoder = new JsonLogEncoder();
        encoder.setContext("data-readiness");
        JsonNode outside = encode(encoder, "no span here", null);
        assertThat(outside.get("traceId").asString()).isEqualTo(Telemetry.ZERO_TRACE_ID);
        assertThat(outside.get("spanId").asString()).isEqualTo(Telemetry.ZERO_SPAN_ID);
        Span span = telemetry.tracer().spanBuilder("work").startSpan();
        try (Scope ignored = span.makeCurrent()) {
            JsonNode inside = encode(encoder, "inside a span", new IllegalStateException("fictional failure"));
            assertThat(inside.get("traceId").asString()).isEqualTo(span.getSpanContext().getTraceId()).matches("[0-9a-f]{32}");
            assertThat(inside.get("spanId").asString()).isEqualTo(span.getSpanContext().getSpanId());
            assertThat(inside.get("level").asString()).isEqualTo("INFO");
            assertThat(inside.get("logger").asString()).isEqualTo("com.autoreliance.test");
            assertThat(inside.get("context").asString()).isEqualTo("data-readiness");
            assertThat(inside.get("message").asString()).isEqualTo("inside a span");
            assertThat(inside.get("error").asString()).contains("IllegalStateException: fictional failure");
            assertThat(inside.has("ts")).isTrue();
        } finally {
            span.end();
        }
    }

    // ------------------------------------------------------------------ metrics endpoint

    @Test
    void theMetricsEndpointExposesEveryRequiredSeries() throws Exception {
        PlatformMetrics metrics = new PlatformMetrics("legacy-integration");
        metrics.httpRequest("/api/v1/legacy-integration/connectors", "GET", 200, Duration.ofMillis(12));
        metrics.httpRequest("/api/v1/legacy-integration/connectors", "GET", 503, Duration.ofMillis(40));
        metrics.deadLettered("legacy-integration.erp", "schema-invalid");
        metrics.cacheError("layout", "load");
        int[] hookRuns = {0};
        try (MetricsEndpoint endpoint = MetricsEndpoint.start("127.0.0.1", 0, metrics, List.of(
                () -> metrics.consumerLag("legacy-integration.erp", "erp.masterdata.changed", 0, 7 + hookRuns[0]++),
                () -> {
                    throw new IllegalStateException("a failing hook does not break the scrape");
                }))) {
            HttpClient client = HttpClient.newHttpClient();
            URI base = URI.create("http://127.0.0.1:" + endpoint.port());
            HttpResponse<String> r = client.send(HttpRequest.newBuilder(base.resolve("/metrics")).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(r.statusCode()).isEqualTo(200);
            assertThat(r.headers().firstValue("Content-Type")).contains(MetricsEndpoint.CONTENT_TYPE);
            String body = r.body();
            for (String name : List.of(PlatformMetrics.REQUESTS, PlatformMetrics.ERRORS, PlatformMetrics.DURATION + "_bucket",
                    PlatformMetrics.DURATION + "_count", PlatformMetrics.DURATION + "_sum", PlatformMetrics.LAG, PlatformMetrics.DLT,
                    PlatformMetrics.CACHE_ERRORS)) {
                assertThat(body).as(name).containsPattern("(?m)^" + name + "\\{");
            }
            assertThat(body).contains("status_class=\"5xx\"").contains("failure_kind=\"schema-invalid\"")
                    .contains("autoreliance_kafka_consumer_lag{consumer_group=\"legacy-integration.erp\",context=\"legacy-integration\","
                            + "partition=\"0\",topic=\"erp.masterdata.changed\"} 7.0");
            assertThat(body).doesNotContain("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/other")).build(), HttpResponse.BodyHandlers.discarding()).statusCode())
                    .isEqualTo(404);
            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/metrics")).POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(405);
        }
    }

    // ------------------------------------------------------------------ inbox observer

    static InboundEvent event(TraceContext trace, Map<String, String> attributes) {
        return new InboundEvent(MAPPER.createObjectNode(), UUID.randomUUID(), UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"),
                "release.risk.scored", 1, "release.risk.scored", 0, 42L, "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d:x", trace, attributes);
    }

    @Test
    void theInboxObserverContinuesTheRecordTraceAndCountsDeadLetters() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        Telemetry telemetry = Telemetry.create("release-assurance", exporter, false);
        PlatformMetrics metrics = new PlatformMetrics("release-assurance");
        InboxObserver observer = new KafkaTracing(telemetry, metrics).inboxObserver();
        InboundEvent e = event(new TraceContext(TRACEPARENT, null), Map.of());
        TraceContext handlerTrace;
        try (InboxObserver.Processing p = observer.start(e, "release-assurance.risk")) {
            handlerTrace = p.trace();
            p.outcome(new Outcome(Kind.PROCESSED, e.eventId(), null, 1));
        }
        SpanData span = exporter.getFinishedSpanItems().get(0);
        assertThat(span.getKind()).isEqualTo(SpanKind.CONSUMER);
        assertThat(span.getTraceId()).isEqualTo("0af7651916cd43dd8448eb211c80319c");
        assertThat(span.getParentSpanId()).isEqualTo("b7ad6b7169203331");
        assertThat(handlerTrace.traceparent()).isEqualTo("00-" + span.getTraceId() + "-" + span.getSpanId() + "-01");
        assertThat(span.getAttributes().get(AttributeKey.stringKey("autoreliance.inbox.outcome"))).isEqualTo("PROCESSED");
        assertThat(Span.current().getSpanContext().isValid()).as("the scope is closed").isFalse();

        observer.deadLettered("release-assurance.risk", "release.risk.scored", FailureKind.TENANT_MISMATCH);
        assertThat(metrics.scrape()).contains("autoreliance_dlt_records_total{consumer_group=\"release-assurance.risk\",context=\"release-assurance\","
                + "failure_kind=\"tenant-mismatch\"} 1.0");
    }

    @Test
    void aRecordWithoutTraceContextGetsANewRootSpanWithTheMissingContextAttributes() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        Telemetry telemetry = Telemetry.create("release-assurance", exporter, false);
        InboxObserver observer = new KafkaTracing(telemetry, new PlatformMetrics("release-assurance")).inboxObserver();
        InboundEvent e = event(new TraceContext("00-11111111111111111111111111111111-2222222222222222-01", null),
                Map.of(InboundEvent.TRACE_ORIGIN, InboundEvent.TRACE_ORIGIN_MISSING, InboundEvent.TRACE_EVENT_ID, "fictional-event"));
        try (InboxObserver.Processing p = observer.start(e, "release-assurance.risk")) {
            p.outcome(new Outcome(Kind.DEAD_LETTERED, e.eventId(), FailureKind.PROCESSING_FAILED, 3));
        }
        SpanData span = exporter.getFinishedSpanItems().get(0);
        assertThat(span.getParentSpanContext().isValid()).as("a new root span").isFalse();
        assertThat(span.getAttributes().get(AttributeKey.stringKey(InboundEvent.TRACE_ORIGIN))).isEqualTo("missing-context");
        assertThat(span.getAttributes().get(AttributeKey.stringKey(InboundEvent.TRACE_EVENT_ID))).isEqualTo("fictional-event");
        assertThat(span.getStatus().getStatusCode()).isEqualTo(io.opentelemetry.api.trace.StatusCode.ERROR);
    }
}
