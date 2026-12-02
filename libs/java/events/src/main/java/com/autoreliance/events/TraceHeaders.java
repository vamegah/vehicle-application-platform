package com.autoreliance.events;

import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/** W3C trace context ({@code traceparent}, {@code tracestate}) on Kafka record headers only, never in the body. */
public final class TraceHeaders {

    public static final String TRACEPARENT = "traceparent";
    public static final String TRACESTATE = "tracestate";
    static final int MAX_TRACESTATE = 512;
    private static final Pattern TRACEPARENT_FORMAT = Pattern.compile("^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$");

    public record TraceContext(String traceparent, String tracestate) {
    }

    private TraceHeaders() {
    }

    public static boolean validTraceparent(String value) {
        if (value == null) {
            return false;
        }
        Matcher m = TRACEPARENT_FORMAT.matcher(value);
        return m.matches() && !m.group(1).equals("ff") && !m.group(2).equals("0".repeat(32)) && !m.group(3).equals("0".repeat(16));
    }

    /** Replaces any previous trace headers with {@code context}. */
    public static void inject(Headers headers, TraceContext context) {
        if (!validTraceparent(context.traceparent())) {
            throw new IllegalArgumentException("invalid traceparent");
        }
        if (context.tracestate() != null && context.tracestate().length() > MAX_TRACESTATE) {
            throw new IllegalArgumentException("tracestate is longer than 512 characters");
        }
        headers.remove(TRACEPARENT);
        headers.remove(TRACESTATE);
        headers.add(TRACEPARENT, context.traceparent().getBytes(StandardCharsets.US_ASCII));
        if (context.tracestate() != null && !context.tracestate().isEmpty()) {
            headers.add(TRACESTATE, context.tracestate().getBytes(StandardCharsets.US_ASCII));
        }
    }

    /** The trace context of a record; empty when traceparent is missing or invalid (W3C: ignore it). */
    public static Optional<TraceContext> extract(Headers headers) {
        String parent = last(headers, TRACEPARENT);
        if (!validTraceparent(parent)) {
            return Optional.empty();
        }
        String state = last(headers, TRACESTATE);
        return Optional.of(new TraceContext(parent, state != null && !state.isEmpty() && state.length() <= MAX_TRACESTATE ? state : null));
    }

    private static String last(Headers headers, String name) {
        Header h = headers.lastHeader(name);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.US_ASCII);
    }
}
