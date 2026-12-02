package com.autoreliance.events;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import tools.jackson.databind.JsonNode;

/**
 * Typed event envelope: the base fields plus the source-ingestion fields of the five legacy-integration topics
 * (null for every other topic and omitted when null). The payload stays a JSON tree validated against the contract
 * schema. Serialized with the Jackson 3 {@code JsonMapper} (ADR-006); trace context is never a field (it travels in
 * record headers, {@link TraceHeaders}).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"eventId", "eventType", "version", "tenantId", "occurredAt", "sourceSystem", "naturalKey", "contentHash",
        "extractedAt", "sourceRecordVersion", "payload"})
public record EventEnvelope(
        String eventId,
        String eventType,
        int version,
        String tenantId,
        String occurredAt,
        String sourceSystem,
        String naturalKey,
        String contentHash,
        String extractedAt,
        Long sourceRecordVersion,
        JsonNode payload) {

    /** A base-envelope event (every topic except the five legacy-integration source topics). */
    public static EventEnvelope base(String eventId, String eventType, int version, String tenantId, String occurredAt, JsonNode payload) {
        return new EventEnvelope(eventId, eventType, version, tenantId, occurredAt, null, null, null, null, null, payload);
    }
}
