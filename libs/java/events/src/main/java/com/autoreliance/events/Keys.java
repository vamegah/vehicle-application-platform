package com.autoreliance.events;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/** naturalKey and Kafka partition-key builders (api-standards.md, design "Source key strategy"). */
public final class Keys {

    private Keys() {
    }

    /** Joins source-column segments: trimmed, case preserved, | and % percent-encoded; empty segments are rejected. */
    public static String naturalKey(String... segments) {
        if (segments == null || segments.length < 2) {
            throw new IllegalArgumentException("a naturalKey has the source system and at least one more segment");
        }
        List<String> out = new ArrayList<>(segments.length);
        for (int i = 0; i < segments.length; i++) {
            String trimmed = segments[i] == null ? "" : segments[i].strip();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException("segment " + (i + 1) + " is empty");
            }
            out.add(trimmed.replace("%", "%25").replace("|", "%7C"));
        }
        return String.join("|", out);
    }

    public static List<String> decodeNaturalKey(String key) {
        List<String> out = new ArrayList<>();
        for (String s : key.split("\\|", -1)) {
            out.add(s.replace("%7C", "|").replace("%25", "%"));
        }
        return out;
    }

    /** {@code {tenantId}:{id}} with id the canonicalId, naturalKey, or canonicalDocumentId of the topic. */
    public static String partitionKey(String tenantId, String identifier) {
        if (tenantId == null || !UUID.fromString(tenantId).toString().equals(tenantId)) {
            throw new IllegalArgumentException("tenantId must be a lowercase canonical UUID");
        }
        if (identifier == null || identifier.isBlank()) {
            throw new IllegalArgumentException("the partition-key identifier is empty");
        }
        return tenantId + ":" + identifier;
    }

    /** The partition key of an envelope, from the key field the contract names for its event type. */
    public static String partitionKeyFor(JsonNode event) {
        String type = event.path("eventType").asString(null);
        int version = event.path("version").asInt(-1);
        EventCatalog.EventDefinition d = EventCatalog.find(type, version)
                .orElseThrow(() -> new IllegalArgumentException("unknown event " + type + " version " + version));
        JsonNode source = d.keyLocation() == EventCatalog.KeyLocation.ENVELOPE ? event : event.path("payload");
        for (String field : d.keyFields()) {
            JsonNode value = source.get(field);
            if (value != null && value.isString() && !value.stringValue().isEmpty()) {
                return partitionKey(event.path("tenantId").asString(null), value.stringValue());
            }
        }
        throw new IllegalArgumentException(d.eventType() + ": none of " + d.keyFields() + " is set");
    }
}
