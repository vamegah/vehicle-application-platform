package com.autoreliance.inbox;

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The {@code DeadLetterRecord} of contracts/asyncapi/common/dead-letter.yaml, bundled into the events library by
 * libs/tools/generate_event_types.py. Every record the inbox consumer sends to {@code dlt.<consumer-group-id>} is
 * validated against it first.
 */
public final class DeadLetterRecords {

    /** The contract's failureKind values. */
    public enum FailureKind {
        SCHEMA_INVALID("schema-invalid"),
        UNSUPPORTED_VERSION("unsupported-version"),
        TENANT_MISMATCH("tenant-mismatch"),
        UNKNOWN_REFERENCE("unknown-reference"),
        PROCESSING_FAILED("processing-failed");

        private final String wire;

        FailureKind(String wire) {
            this.wire = wire;
        }

        public String wire() {
            return wire;
        }
    }

    static final String RESOURCE = "/com/autoreliance/events/schemas/dead-letter-record.json";
    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final Schema SCHEMA = load();

    private DeadLetterRecords() {
    }

    /** The topic of a consumer group's dead letters. */
    public static String topicFor(String consumerGroup) {
        return "dlt." + consumerGroup;
    }

    /** Schema errors of a dead-letter record; empty when it is valid. */
    public static List<String> errors(JsonNode record) {
        List<String> out = new ArrayList<>();
        for (Error e : SCHEMA.validate(record, ctx -> ctx.executionConfig(c -> c.formatAssertionsEnabled(true)))) {
            out.add(e.getInstanceLocation() + ": " + e.getMessage());
        }
        return out;
    }

    /** Throws unless the record is a valid DeadLetterRecord. */
    public static JsonNode validate(JsonNode record) {
        List<String> errors = errors(record);
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("invalid dead-letter record: " + String.join("; ", errors));
        }
        return record;
    }

    private static Schema load() {
        try (InputStream in = DeadLetterRecords.class.getResourceAsStream(RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("bundled schema missing: " + RESOURCE);
            }
            return SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_7).getSchema(MAPPER.readTree(in));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
