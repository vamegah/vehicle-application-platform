package com.autoreliance.inbox;

import com.autoreliance.events.TraceHeaders.TraceContext;
import java.util.Map;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * A validated, tenant-checked inbound event handed to an {@link EventHandler}.
 *
 * @param envelope        the whole envelope (payload as a JSON tree)
 * @param trace           the record's trace context, or a new one when the record carried none
 * @param traceAttributes empty when the trace context came from the record; otherwise
 *                        {@code autoreliance.trace.origin=missing-context} and {@code autoreliance.event.id}, to put on
 *                        the consumer span (spans come with task 4.5)
 */
public record InboundEvent(
        JsonNode envelope,
        UUID eventId,
        UUID tenantId,
        String eventType,
        int version,
        String topic,
        int partition,
        long offset,
        String key,
        TraceContext trace,
        Map<String, String> traceAttributes) {

    public static final String TRACE_ORIGIN = "autoreliance.trace.origin";
    public static final String TRACE_ORIGIN_MISSING = "missing-context";
    public static final String TRACE_EVENT_ID = "autoreliance.event.id";

    public InboundEvent {
        traceAttributes = Map.copyOf(traceAttributes);
    }

    /** True when the record had no valid traceparent and a new trace was started. */
    public boolean traceGenerated() {
        return !traceAttributes.isEmpty();
    }
}
