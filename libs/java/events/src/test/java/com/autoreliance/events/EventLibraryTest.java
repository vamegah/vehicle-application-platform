package com.autoreliance.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.events.EventValidator.Status;
import com.autoreliance.events.SourceRecordOrdering.SourceRecordState;
import com.autoreliance.events.TraceHeaders.TraceContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 4.1 tests of the Java event library. The shared vectors (libs/test-vectors/events.json) are also run by the
 * Python library's tests, so equal results in both languages follow from both passing.
 */
class EventLibraryTest {

    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final JsonNode VECTORS = load();
    static final List<String> SOURCE_FIELDS = List.of("sourceSystem", "naturalKey", "contentHash", "extractedAt");
    static final List<String> SOURCE_TOPICS = List.of("erp.masterdata.changed", "erp.purchaseorder.updated",
            "mes.workorder.reported", "mes.quality.inspection.recorded", "document.text.extracted");
    static final String TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    static JsonNode load() {
        try {
            return MAPPER.readTree(Files.readString(Path.of("..", "..", "test-vectors", "events.json"), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    static Stream<Arguments> cases(String name) {
        List<Arguments> out = new ArrayList<>();
        VECTORS.get(name).forEach(c -> out.add(Arguments.of(Named.of(c.has("name") ? c.get("name").asString() : c.toString(), c))));
        return out.stream();
    }

    static Stream<Arguments> validEvents() { return cases("validEvents"); }
    static Stream<Arguments> schemaInvalidEvents() { return cases("schemaInvalidEvents"); }
    static Stream<Arguments> contentHash() { return cases("contentHash"); }
    static Stream<Arguments> contentHashRejects() { return cases("contentHashRejects"); }
    static Stream<Arguments> naturalKey() { return cases("naturalKey"); }
    static Stream<Arguments> naturalKeyRejects() { return cases("naturalKeyRejects"); }
    static Stream<Arguments> documentEventId() { return cases("documentEventId"); }
    static Stream<Arguments> sourceRecordEventId() { return cases("sourceRecordEventId"); }
    static Stream<Arguments> canonicalDocumentId() { return cases("canonicalDocumentId"); }
    static Stream<Arguments> comparator() { return cases("comparator"); }

    static ObjectNode firstEvent(String eventType) {
        for (JsonNode v : VECTORS.get("validEvents")) {
            if (v.get("event").get("eventType").asString().equals(eventType)) {
                return (ObjectNode) v.get("event").deepCopy();
            }
        }
        throw new IllegalArgumentException(eventType);
    }

    // ------------------------------------------------------------------ validation

    @ParameterizedTest
    @MethodSource("validEvents")
    void validEventsAreValidInboundAndOutbound(JsonNode c) {
        JsonNode event = c.get("event");
        var result = EventValidator.validateInbound(MAPPER.writeValueAsBytes(event));
        assertThat(result.status()).as(String.join("; ", result.errors())).isEqualTo(Status.VALID);
        assertThat(EventValidator.validateOutbound(event)).isSameAs(event);
    }

    @ParameterizedTest
    @MethodSource("schemaInvalidEvents")
    void schemaInvalidEventsAreRejectedWithAReason(JsonNode c) {
        JsonNode event = c.get("event");
        var result = EventValidator.validateInbound(event);
        String type = event.path("eventType").asString("");
        boolean knownVersion = EventCatalog.find(type, event.path("version").asInt(-1)).isPresent();
        Status expected = knownVersion || !EventCatalog.isKnownType(type) || !event.path("version").isIntegralNumber()
                ? Status.INVALID : Status.UNSUPPORTED_VERSION;
        assertThat(result.status()).isEqualTo(expected);
        assertThat(result.errors()).isNotEmpty().allSatisfy(e -> assertThat(e).startsWith("$"));
        assertThatThrownBy(() -> EventValidator.validateOutbound(event)).isInstanceOf(EventValidator.EventValidationException.class);
    }

    @Test
    void unsupportedVersionIsClassified() {
        ObjectNode event = firstEvent("release.risk.scored");
        event.put("version", 2);
        assertThat(EventValidator.validateInbound(event).status()).isEqualTo(Status.UNSUPPORTED_VERSION);
        assertThatThrownBy(() -> EventValidator.validateOutbound(event)).isInstanceOf(EventValidator.EventValidationException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json", "[1, 2]", "{\"eventType\": \"no.such.event\", \"version\": 1}"})
    void garbageAndUnknownTypesAreInvalid(String raw) {
        assertThat(EventValidator.validateInbound(raw).status()).isEqualTo(Status.INVALID);
        assertThat(EventValidator.validateInbound(new byte[] {(byte) 0xff, (byte) 0xfe}).status()).isEqualTo(Status.INVALID);
    }

    @Test
    void sourceIngestionEventMissingAnySourceFieldIsInvalid() {
        for (String topic : SOURCE_TOPICS) {
            for (String field : SOURCE_FIELDS) {
                ObjectNode event = firstEvent(topic);
                event.remove(field);
                assertThat(EventValidator.validateInbound(event).status()).as("%s without %s", topic, field).isEqualTo(Status.INVALID);
            }
        }
    }

    @Test
    void baseEnvelopeEventWithASourceIngestionFieldIsInvalid() {
        for (String field : SOURCE_FIELDS) {
            ObjectNode event = firstEvent("release.risk.scored");
            event.put(field, "x");
            var result = EventValidator.validateInbound(event);
            assertThat(result.status()).as(field).isEqualTo(Status.INVALID);
        }
    }

    @Test
    void traceContextInTheBodyIsInvalid() {
        for (String field : List.of("traceparent", "tracestate")) {
            ObjectNode event = firstEvent("release.risk.scored");
            event.put(field, TRACEPARENT);
            assertThat(EventValidator.validateInbound(event).status()).as(field).isEqualTo(Status.INVALID);
        }
    }

    @Test
    void wrongEventIdAndStaleContentHashAreInvalid() {
        ObjectNode erp = firstEvent("erp.masterdata.changed");
        erp.put("eventId", "00000000-0000-5000-8000-000000000000");
        assertThat(EventValidator.validateInbound(erp).errors()).anySatisfy(e -> assertThat(e).startsWith("$.eventId"));
        ObjectNode changed = firstEvent("erp.masterdata.changed");
        ((ObjectNode) changed.get("payload")).put("description", "changed without a new contentHash");
        assertThat(EventValidator.validateInbound(changed).status()).isEqualTo(Status.INVALID);
    }

    // ------------------------------------------------------------------ canonical JSON and contentHash

    @ParameterizedTest
    @MethodSource("contentHash")
    void contentHashVectors(JsonNode c) {
        assertThat(CanonicalJson.canonical(c.get("payload"))).isEqualTo(c.get("canonical").asString());
        assertThat(CanonicalJson.contentHash(c.get("payload"))).isEqualTo(c.get("sha256").asString());
    }

    @ParameterizedTest
    @MethodSource("contentHashRejects")
    void contentHashRejects(JsonNode c) {
        JsonNode payload = MAPPER.readTree(c.get("json").asString());
        assertThatThrownBy(() -> CanonicalJson.contentHash(payload)).isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------------ keys and ids

    @ParameterizedTest
    @MethodSource("naturalKey")
    void naturalKeyVectors(JsonNode c) {
        String[] segments = MAPPER.convertValue(c.get("segments"), String[].class);
        assertThat(Keys.naturalKey(segments)).isEqualTo(c.get("key").asString());
        assertThat(Keys.decodeNaturalKey(c.get("key").asString())).containsExactly(Stream.of(segments).map(String::strip).toArray(String[]::new));
    }

    @ParameterizedTest
    @MethodSource("naturalKeyRejects")
    void naturalKeyRejects(JsonNode c) {
        String[] segments = MAPPER.convertValue(c.get("segments"), String[].class);
        assertThatThrownBy(() -> Keys.naturalKey(segments)).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @MethodSource("documentEventId")
    void documentEventIdVectors(JsonNode c) {
        assertThat(EventIds.documentEventId(UUID.fromString(c.get("tenantId").asString()),
                UUID.fromString(c.get("canonicalDocumentId").asString()), c.get("contentSha256").asString()))
                .hasToString(c.get("eventId").asString());
    }

    @ParameterizedTest
    @MethodSource("sourceRecordEventId")
    void sourceRecordEventIdVectors(JsonNode c) {
        assertThat(EventIds.sourceRecordEventId(UUID.fromString(c.get("tenantId").asString()), c.get("eventType").asString(),
                c.get("naturalKey").asString(), c.get("contentHash").asString(), c.get("extractedAt").asString()))
                .hasToString(c.get("eventId").asString());
    }

    @ParameterizedTest
    @MethodSource("canonicalDocumentId")
    void canonicalDocumentIdVectors(JsonNode c) {
        assertThat(EventIds.canonicalDocumentId(UUID.fromString(c.get("tenantId").asString()), c.get("sourceSystem").asString(),
                c.get("sourceDocKey").asString())).hasToString(c.get("canonicalDocumentId").asString());
    }

    @Test
    void eventIdsAreDistinctForDifferentKeysAndStableForEqualKeys() {
        for (String name : List.of("documentEventId", "sourceRecordEventId", "canonicalDocumentId")) {
            var seen = new HashSet<String>();
            VECTORS.get(name).forEach(c -> seen.add(c.has("eventId") ? c.get("eventId").asString() : c.get("canonicalDocumentId").asString()));
            assertThat(seen).as(name).hasSize(VECTORS.get(name).size());
        }
        UUID a = UUID.fromString(TENANT_A);
        UUID doc = UUID.fromString("607cdc4a-fadb-5321-8722-39301687815b");
        assertThat(EventIds.documentEventId(a, doc, "0".repeat(64))).isEqualTo(EventIds.documentEventId(a, doc, "0".repeat(64)));
    }

    @Test
    void partitionKeyIsTenantAndCanonicalIdAndDiffersAcrossTenants() {
        String cid = "2a3b4c5d-6e7f-4a8b-9c0d-1e2f3a4b5c6d";
        assertThat(Keys.partitionKey(TENANT_A, cid)).isEqualTo(TENANT_A + ":" + cid).isEqualTo(Keys.partitionKey(TENANT_A, cid));
        assertThat(Keys.partitionKey(TENANT_A, cid)).isNotEqualTo(Keys.partitionKey(TENANT_B, cid));
        assertThatThrownBy(() -> Keys.partitionKey(TENANT_A.toUpperCase(), cid)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Keys.partitionKey(TENANT_A, " ")).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @MethodSource("validEvents")
    void partitionKeyForEveryValidEventUsesTheContractKeyField(JsonNode c) {
        JsonNode event = c.get("event");
        var d = EventCatalog.find(event.get("eventType").asString(), event.get("version").asInt()).orElseThrow();
        JsonNode source = d.keyLocation() == EventCatalog.KeyLocation.ENVELOPE ? event : event.get("payload");
        String expected = d.keyFields().stream().map(source::get).filter(v -> v != null && v.isString() && !v.asString().isEmpty())
                .findFirst().orElseThrow().asString();
        assertThat(Keys.partitionKeyFor(event)).isEqualTo(event.get("tenantId").asString() + ":" + expected);
    }

    // ------------------------------------------------------------------ comparator

    static SourceRecordState state(JsonNode s) {
        if (s == null || s.isNull()) {
            return null;
        }
        JsonNode v = s.get("sourceRecordVersion");
        return new SourceRecordState(v == null || v.isNull() ? null : v.asLong(), s.get("extractedAt").asString(), s.get("contentHash").asString());
    }

    @ParameterizedTest
    @MethodSource("comparator")
    void comparatorVectors(JsonNode c) {
        var decision = SourceRecordOrdering.compare(state(c.get("incoming")), state(c.get("stored")));
        assertThat(decision.outcome().name()).isEqualTo(c.get("outcome").asString());
        assertThat(decision.metrics()).containsExactlyElementsOf(MAPPER.convertValue(c.get("metrics"), List.class));
    }

    // ------------------------------------------------------------------ trace headers

    @Test
    void traceContextRoundTripsThroughRecordHeadersOnly() {
        var headers = new RecordHeaders();
        headers.add("other", new byte[] {1});
        headers.add("traceparent", "stale".getBytes(StandardCharsets.US_ASCII));
        TraceContext ctx = new TraceContext(TRACEPARENT, "vendor=fictional");
        TraceHeaders.inject(headers, ctx);
        assertThat(headers.headers("traceparent")).hasSize(1);
        assertThat(headers.headers("other")).hasSize(1);
        assertThat(TraceHeaders.extract(headers)).contains(ctx);
        assertThat(firstEvent("release.risk.scored").toString()).doesNotContain("traceparent").doesNotContain("tracestate");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331", "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "00-00000000000000000000000000000000-b7ad6b7169203331-01", "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01"})
    void invalidTraceparentIsIgnoredOnExtractAndRefusedOnInject(String bad) {
        var headers = new RecordHeaders();
        headers.add("traceparent", bad.getBytes(StandardCharsets.US_ASCII));
        assertThat(TraceHeaders.extract(headers)).isEmpty();
        assertThatThrownBy(() -> TraceHeaders.inject(new RecordHeaders(), new TraceContext(bad, null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------------ Jackson 3 (ADR-006)

    @ParameterizedTest
    @MethodSource("validEvents")
    void envelopeIsWrittenAndReadWithTheJackson3JsonMapper(JsonNode c) {
        JsonNode event = c.get("event");
        EventEnvelope envelope = MAPPER.treeToValue(event, EventEnvelope.class);
        JsonNode written = MAPPER.readTree(MAPPER.writeValueAsString(envelope));
        assertThat(written).isEqualTo(event);
        assertThat(MAPPER).isInstanceOf(tools.jackson.databind.json.JsonMapper.class);
    }

    @Test
    void noLibraryClassImportsJackson2Databind() throws IOException {
        try (Stream<Path> files = Files.walk(Path.of("src", "main", "java"))) {
            List<Path> offenders = files.filter(p -> p.toString().endsWith(".java"))
                    .filter(p -> {
                        try {
                            return Files.readString(p).matches("(?s).*\\bimport\\s+(static\\s+)?com\\.fasterxml\\.jackson\\.databind\\b.*");
                        } catch (IOException e) {
                            throw new IllegalStateException(e);
                        }
                    }).toList();
            assertThat(offenders).isEmpty();
        }
    }
}
