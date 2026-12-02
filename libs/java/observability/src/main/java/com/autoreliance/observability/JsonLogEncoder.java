package com.autoreliance.observability;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.encoder.EncoderBase;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Logback encoder (task 4.5, Req 19.5): one JSON object per line with {@code ts}, {@code level}, {@code logger},
 * {@code context}, {@code traceId}, {@code spanId}, {@code message}, and {@code error} (stack trace) when an exception
 * was logged. Every line carries a trace ID: the current span's, or the all-zero ID outside any span, so the field is
 * always present and parseable. Configure in logback.xml:
 * {@code <encoder class="com.autoreliance.observability.JsonLogEncoder"><context>release-assurance</context></encoder>}.
 */
public final class JsonLogEncoder extends EncoderBase<ILoggingEvent> {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final byte[] NEWLINE = "\n".getBytes(StandardCharsets.UTF_8);
    private String context = "unknown";

    public void setContext(String context) {
        this.context = context;
    }

    @Override
    public byte[] headerBytes() {
        return null;
    }

    @Override
    public byte[] encode(ILoggingEvent event) {
        SpanContext span = Span.current().getSpanContext();
        ObjectNode line = MAPPER.createObjectNode();
        line.put("ts", Instant.ofEpochMilli(event.getTimeStamp()).toString());
        line.put("level", event.getLevel().toString());
        line.put("logger", event.getLoggerName());
        line.put("context", context);
        line.put("traceId", span.isValid() ? span.getTraceId() : Telemetry.ZERO_TRACE_ID);
        line.put("spanId", span.isValid() ? span.getSpanId() : Telemetry.ZERO_SPAN_ID);
        line.put("message", event.getFormattedMessage());
        IThrowableProxy error = event.getThrowableProxy();
        if (error != null) {
            line.put("error", ThrowableProxyUtil.asString(error));
        }
        byte[] json = MAPPER.writeValueAsBytes(line);
        byte[] out = new byte[json.length + NEWLINE.length];
        System.arraycopy(json, 0, out, 0, json.length);
        System.arraycopy(NEWLINE, 0, out, json.length, NEWLINE.length);
        return out;
    }

    @Override
    public byte[] footerBytes() {
        return null;
    }
}
