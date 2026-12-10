package com.autoreliance.outbox;

import com.autoreliance.events.EventValidator;
import com.autoreliance.events.Keys;
import com.autoreliance.events.TraceHeaders;
import com.autoreliance.events.TraceHeaders.TraceContext;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.UUID;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Writes an event into the context's outbox on the caller's connection, inside the caller's transaction, so the
 * state change and its event commit together or not at all (Req 17.7). The event is validated first
 * ({@link EventValidator#validateOutbound}); an invalid event is never stored. The row keeps the topic, the
 * partition key from the contract's key field, and the trace headers, which the relay publishes unchanged. The
 * caller's transaction must carry {@code app.tenant_id} equal to the event's tenant: the tenant policy rejects
 * any other row.
 */
public final class OutboxWriter {

    private static final Pattern SCHEMA = Pattern.compile("^[a-z][a-z_]*$");
    private static final Pattern DEAD_LETTER_TOPIC = Pattern.compile("^dlt\\.[a-z][a-z0-9-]*$");
    private static final Pattern AGGREGATE = Pattern.compile("^[^\\s:]{1,512}$");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final String schema;

    public OutboxWriter(String schema) {
        if (!SCHEMA.matcher(schema).matches()) {
            throw new IllegalArgumentException("not a context schema name: " + schema);
        }
        this.schema = schema;
    }

    /** Validates the event and inserts its outbox row; returns the eventId (the row id). */
    public UUID write(Connection connection, JsonNode event, TraceContext trace) throws SQLException {
        EventValidator.validateOutbound(event);
        String key = Keys.partitionKeyFor(event);
        ObjectNode headers = headers(trace);
        UUID id = UUID.fromString(event.get("eventId").asString());
        String sql = "INSERT INTO " + schema + ".outbox (id, tenant_id, aggregate_id, event_type, topic, partition_key, headers, payload) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb)";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setObject(1, id);
            ps.setObject(2, UUID.fromString(event.get("tenantId").asString()));
            ps.setString(3, key.substring(key.indexOf(':') + 1));
            ps.setString(4, event.get("eventType").asString());
            ps.setString(5, event.get("eventType").asString()); // topic name = eventType (api-standards.md)
            ps.setString(6, key);
            ps.setString(7, MAPPER.writeValueAsString(headers));
            ps.setString(8, MAPPER.writeValueAsString(event));
            ps.executeUpdate();
        }
        return id;
    }

    /**
     * Writes an operational record that is not a domain event, in the caller's transaction: a dead-letter record on a
     * {@code dlt.<name>} topic (Req 17.5; task 7.5b, the poison-PDF topic {@code dlt.legacy-integration-extraction}), so the
     * failure it reports and the record commit together. Only {@code dlt.*} topics are accepted, so no domain event can bypass
     * {@link #write}'s validation; the caller validates the record against its own contract schema. The record must carry
     * {@code tenantId} equal to {@code tenantId} (every Kafka message carries tenantId); the partition key is
     * {@code {tenantId}:{aggregateId}}. The relay publishes the row like an event row. Returns {@code recordId} (the row id).
     */
    public UUID writeRecord(Connection connection, UUID recordId, String topic, UUID tenantId, String aggregateId, JsonNode record,
            TraceContext trace) throws SQLException {
        if (topic == null || !DEAD_LETTER_TOPIC.matcher(topic).matches()) {
            throw new IllegalArgumentException("writeRecord accepts dlt.<name> topics only");
        }
        if (aggregateId == null || !AGGREGATE.matcher(aggregateId).matches()) {
            throw new IllegalArgumentException("the aggregate id is 1 to 512 characters without whitespace or ':'");
        }
        if (record == null || !record.isObject() || record.get("tenantId") == null || !record.get("tenantId").isString()
                || !record.get("tenantId").asString().equals(tenantId.toString())) {
            throw new IllegalArgumentException("the record carries tenantId equal to the row's tenant");
        }
        ObjectNode headers = headers(trace);
        String sql = "INSERT INTO " + schema + ".outbox (id, tenant_id, aggregate_id, event_type, topic, partition_key, headers, payload) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb)";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setObject(1, recordId);
            ps.setObject(2, tenantId);
            ps.setString(3, aggregateId);
            ps.setString(4, topic); // no eventType: the record type is the topic
            ps.setString(5, topic);
            ps.setString(6, tenantId + ":" + aggregateId);
            ps.setString(7, MAPPER.writeValueAsString(headers));
            ps.setString(8, MAPPER.writeValueAsString(record));
            ps.executeUpdate();
        }
        return recordId;
    }

    private static ObjectNode headers(TraceContext trace) {
        ObjectNode headers = MAPPER.createObjectNode();
        if (trace != null) {
            if (!TraceHeaders.validTraceparent(trace.traceparent())) {
                throw new IllegalArgumentException("invalid traceparent");
            }
            headers.put(TraceHeaders.TRACEPARENT, trace.traceparent());
            if (trace.tracestate() != null && !trace.tracestate().isEmpty()) {
                headers.put(TraceHeaders.TRACESTATE, trace.tracestate());
            }
        }
        return headers;
    }
}
