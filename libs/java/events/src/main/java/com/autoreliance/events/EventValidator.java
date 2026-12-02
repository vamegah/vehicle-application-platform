package com.autoreliance.events;

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Outbound and inbound validation of event envelopes against the contract schemas bundled from contracts/asyncapi
 * (task 4.1). {@link #validateOutbound} throws unless the event is valid, so a producer cannot emit an event that
 * fails its schema; {@link #validateInbound} classifies a received record as VALID, INVALID (with reasons), or
 * UNSUPPORTED_VERSION. Beyond the JSON Schema (Draft 7, format assertions on), a valid event has no trace-context
 * field in the body, an eventId equal to its contract's x-event-id UUIDv5 rule where one exists, and the contentHash
 * the contract defines (RFC 8785 hash of the payload for ERP and MES; payload.contentSha256 for documents).
 */
public final class EventValidator {

    public enum Status { VALID, INVALID, UNSUPPORTED_VERSION }

    public record InboundResult(Status status, JsonNode event, List<String> errors) {
    }

    public static final class EventValidationException extends IllegalArgumentException {
        private final transient InboundResult result;

        EventValidationException(InboundResult result) {
            super(result.status() + ": " + String.join("; ", result.errors()));
            this.result = result;
        }

        public InboundResult result() {
            return result;
        }
    }

    static final List<String> TRACE_FIELDS = List.of("traceparent", "tracestate", "traceId", "spanId");
    private static final Pattern PLACEHOLDER = Pattern.compile("\\{(\\w+)}");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final SchemaRegistry REGISTRY = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_7);
    private static final Map<String, Schema> SCHEMAS = new ConcurrentHashMap<>();

    private EventValidator() {
    }

    public static InboundResult validateInbound(byte[] value) {
        try {
            String text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(value)).toString();
            return validateInbound(text);
        } catch (CharacterCodingException e) {
            return invalid(null, "record value is not UTF-8");
        }
    }

    public static InboundResult validateInbound(String value) {
        try {
            return validateInbound(MAPPER.readTree(value));
        } catch (JacksonException e) {
            return invalid(null, "record value is not JSON: " + e.getOriginalMessage());
        }
    }

    public static InboundResult validateInbound(JsonNode event) {
        if (event == null || !event.isObject()) {
            return invalid(event, "the envelope is not a JSON object");
        }
        JsonNode type = event.get("eventType");
        if (type == null || !type.isString() || !EventCatalog.isKnownType(type.stringValue())) {
            return invalid(event, "$.eventType: unknown event type " + type);
        }
        JsonNode version = event.get("version");
        if (version == null || !version.isIntegralNumber()) {
            return invalid(event, "$.version: not an integer: " + version);
        }
        var definition = EventCatalog.find(type.stringValue(), version.intValue());
        if (definition.isEmpty()) {
            return new InboundResult(Status.UNSUPPORTED_VERSION, event,
                    List.of("$.version: " + type.stringValue() + " version " + version.intValue() + " is not supported"));
        }
        List<String> errors = new ArrayList<>();
        for (Error e : schema(definition.get().schemaResource()).validate(event, ctx -> ctx.executionConfig(c -> c.formatAssertionsEnabled(true)))) {
            errors.add(path(e.getInstanceLocation()) + ": " + e.getMessage());
        }
        if (errors.isEmpty()) {
            errors.addAll(semanticErrors(event, definition.get()));
        }
        errors.sort(String::compareTo);
        return new InboundResult(errors.isEmpty() ? Status.VALID : Status.INVALID, event, List.copyOf(errors));
    }

    /** Returns the event when it is valid; otherwise throws (never emit an invalid event). */
    public static JsonNode validateOutbound(JsonNode event) {
        InboundResult result = validateInbound(event);
        if (result.status() != Status.VALID) {
            throw new EventValidationException(result);
        }
        return event;
    }

    private static InboundResult invalid(JsonNode event, String reason) {
        return new InboundResult(Status.INVALID, event, List.of(reason));
    }

    private static Schema schema(String resource) {
        return SCHEMAS.computeIfAbsent(resource, r -> {
            try (InputStream in = EventValidator.class.getResourceAsStream("schemas/" + r)) {
                if (in == null) {
                    throw new IllegalStateException("bundled schema missing: " + r);
                }
                return REGISTRY.getSchema(MAPPER.readTree(in));
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        });
    }

    private static List<String> semanticErrors(JsonNode event, EventCatalog.EventDefinition d) {
        List<String> errors = new ArrayList<>();
        for (String field : TRACE_FIELDS) {
            if (event.has(field)) {
                errors.add("$." + field + ": trace context belongs in record headers, not in the body");
            }
        }
        JsonNode payload = event.path("payload");
        if (d.eventIdRule() != null) {
            try {
                String name = fill(d.eventIdRule().nameTemplate(), event, payload);
                String expected = EventIds.uuid5(UUID.fromString(d.eventIdRule().namespace()), name).toString();
                if (!expected.equals(event.path("eventId").asString(""))) {
                    errors.add("$.eventId: not the UUIDv5 of " + d.eventIdRule().nameTemplate() + " (" + expected + ")");
                }
            } catch (IllegalArgumentException missing) {
                errors.add("$.eventId: cannot derive it, " + missing.getMessage());
            }
        }
        if (d.envelope() == EventCatalog.Envelope.SOURCE_INGESTION) {
            String hash = event.path("contentHash").asString("");
            if (payload.has("contentSha256")) {
                if (!hash.equals(payload.path("contentSha256").asString(""))) {
                    errors.add("$.contentHash: must equal payload.contentSha256 (SHA-256 of the PDF bytes)");
                }
            } else {
                try {
                    if (!hash.equals(CanonicalJson.contentHash(payload))) {
                        errors.add("$.contentHash: not the SHA-256 of the RFC 8785 canonical payload");
                    }
                } catch (IllegalArgumentException e) {
                    errors.add("$.payload: " + e.getMessage());
                }
            }
        }
        return errors;
    }

    private static String fill(String template, JsonNode event, JsonNode payload) {
        Matcher m = PLACEHOLDER.matcher(template);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            String field = m.group(1);
            JsonNode value = scalar(event.get(field)) != null ? event.get(field) : scalar(payload.get(field));
            if (value == null) {
                throw new IllegalArgumentException(field + " is missing");
            }
            m.appendReplacement(out, Matcher.quoteReplacement(value.isString() ? value.stringValue() : value.toString()));
        }
        m.appendTail(out);
        return out.toString();
    }

    /** The same "$.a.b[0]" form the Python library reports. */
    static String path(com.networknt.schema.path.NodePath location) {
        StringBuilder out = new StringBuilder("$");
        for (int i = 0; i < location.getNameCount(); i++) {
            Object element = location.getElement(i);
            if (element instanceof Number n) {
                out.append('[').append(n.intValue()).append(']');
            } else {
                out.append('.').append(location.getName(i));
            }
        }
        return out.toString();
    }

    private static JsonNode scalar(JsonNode node) {
        return node == null || node.isContainer() || node.isNull() ? null : node;
    }
}
