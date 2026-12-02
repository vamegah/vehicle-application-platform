package com.autoreliance.inbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.events.EventIds;
import com.autoreliance.events.TraceHeaders;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.DeadLetterRecords.FailureKind;
import com.autoreliance.inbox.InboxConsumer.Kind;
import com.autoreliance.inbox.InboxConsumer.Outcome;
import com.autoreliance.inbox.InboxConsumer.Settings;
import com.autoreliance.outbox.OutboxRelay;
import com.autoreliance.outbox.OutboxWriter;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 4.3 Testcontainers tests (PostgreSQL and Kafka, the images pinned in platform/docker-compose.yml) of the inbox
 * consumer against the real `release` schema migrations (V1 to V3 of release-assurance). Every test uses its own
 * topic and consumer group. All data is fictional.
 */
class InboxConsumerTest {

    static final String SCHEMA = "release";
    static final String EVENT_TYPE = "release.risk.scored";
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();
    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    static final UUID DERIVED_NS = UUID.fromString("0d9c3b1e-6f2a-4c8d-9b7e-1a2f3c4d5e6f");
    static final List<String> SEED_TENANTS = List.of("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final AtomicInteger SEQ = new AtomicInteger();

    static BootstrappedPostgres pg;
    static KafkaContainer kafka;
    static HikariDataSource contextDataSource;
    static KafkaProducer<String, byte[]> producer;
    static Admin admin;
    static String tenant;
    static String otherTenant;

    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+profiles:.*\\R)?\\s+image:\\s*(\\S+)").matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image in docker-compose.yml");
        }
        return m.group(1);
    }

    static Connection as(String role) throws SQLException {
        return DriverManager.getConnection(pg.jdbcUrl(), role, pg.credentialFor(role));
    }

    static Properties bootstrap() {
        Properties p = new Properties();
        p.put("bootstrap.servers", kafka.getBootstrapServers());
        return p;
    }

    @BeforeAll
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        try (Connection c = as(SCHEMA); Statement s = c.createStatement()) {
            for (String file : List.of("V1__baseline.sql", "V2__outbox_relay.sql", "V3__inbox_key.sql")) {
                s.execute(Files.readString(REPO.resolve("services/release-assurance/src/main/resources/db/migration/release/" + file)));
            }
            s.execute("CREATE TABLE release.inbox_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL, event_id uuid NOT NULL)");
            s.execute("SELECT platform.enable_tenant_rls('release.inbox_probe')");
        }
        kafka = new KafkaContainer(DockerImageName.parse(composeImage("kafka")).asCompatibleSubstituteFor("apache/kafka"));
        kafka.start();
        admin = Admin.create(bootstrap());
        contextDataSource = new HikariDataSource();
        contextDataSource.setJdbcUrl(pg.jdbcUrl());
        contextDataSource.setUsername(SCHEMA);
        contextDataSource.setPassword(pg.credentialFor(SCHEMA));
        producer = new KafkaProducer<>(OutboxRelay.producerProperties(kafka.getBootstrapServers(), "inbox-test"));
        tenant = vector().get("tenantId").asString();
        otherTenant = SEED_TENANTS.stream().filter(t -> !t.equals(tenant)).findFirst().orElseThrow();
    }

    @AfterAll
    static void stop() {
        if (producer != null) {
            producer.close();
        }
        if (admin != null) {
            admin.close();
        }
        if (contextDataSource != null) {
            contextDataSource.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    // ------------------------------------------------------------------ fixtures

    static JsonNode vector() throws Exception {
        JsonNode vectors = MAPPER.readTree(Files.readString(REPO.resolve("libs/test-vectors/events.json")));
        for (JsonNode v : vectors.get("validEvents")) {
            if (v.get("event").get("eventType").asString().equals(EVENT_TYPE)) {
                return v.get("event");
            }
        }
        throw new IllegalStateException("no " + EVENT_TYPE + " vector");
    }

    static ObjectNode event() throws Exception {
        ObjectNode e = (ObjectNode) vector().deepCopy();
        e.put("eventId", UUID.randomUUID().toString());
        return e;
    }

    static String keyOf(JsonNode e) {
        return e.get("tenantId").asString() + ":" + e.get("payload").get("softwareArtifactCanonicalId").asString();
    }

    /** A fresh topic and consumer group: release-assurance.test-N reading test-N. */
    record Lane(String topic, String group) {
    }

    static Lane lane() throws Exception {
        int n = SEQ.incrementAndGet();
        Lane l = new Lane("inbox-test-" + n + "-" + UUID.randomUUID(), "release-assurance.test-" + n);
        admin.createTopics(List.of(new NewTopic(l.topic(), 1, (short) 1), new NewTopic(DeadLetterRecords.topicFor(l.group()), 1, (short) 1)))
                .all().get();
        return l;
    }

    static void send(String topic, String key, byte[] value, TraceContext trace) throws Exception {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(topic, key, value);
        if (trace != null) {
            TraceHeaders.inject(r.headers(), trace);
        }
        producer.send(r).get();
    }

    static void send(String topic, JsonNode e, TraceContext trace) throws Exception {
        send(topic, keyOf(e), MAPPER.writeValueAsBytes(e), trace);
    }

    static KafkaConsumer<String, byte[]> kafkaConsumer(Lane l) {
        return new KafkaConsumer<>(InboxConsumer.consumerProperties(kafka.getBootstrapServers(), l.group(), l.group() + "-client"));
    }

    /** Handler: one probe row per event and one derived event in the outbox, both in the inbox transaction. */
    static final class ProbeHandler implements EventHandler {
        final List<InboundEvent> seen = new CopyOnWriteArrayList<>();
        final AtomicInteger calls = new AtomicInteger();
        int failFirst;

        ProbeHandler failing(int times) {
            failFirst = times;
            return this;
        }

        @Override
        public void handle(Connection c, InboundEvent e) throws Exception {
            int call = calls.incrementAndGet();
            seen.add(e);
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO release.inbox_probe (id, tenant_id, event_id) VALUES (?, ?, ?)")) {
                ps.setObject(1, UUID.randomUUID());
                ps.setObject(2, e.tenantId());
                ps.setObject(3, e.eventId());
                ps.executeUpdate();
            }
            ObjectNode derived = (ObjectNode) e.envelope().deepCopy();
            derived.put("eventId", EventIds.uuid5(DERIVED_NS, e.eventId().toString()).toString());
            new OutboxWriter(SCHEMA).write(c, derived, e.trace());
            if (call <= failFirst) {
                throw new IllegalStateException("simulated failure after the state change, call " + call);
            }
        }
    }

    static InboxConsumer inbox(Lane l, KafkaConsumer<String, byte[]> consumer, EventHandler handler, Set<String> authorized) {
        Settings s = new Settings(SCHEMA, l.group(), "release-assurance", Set.of(l.topic()), 3, Duration.ofMillis(10), Duration.ofSeconds(30));
        Set<UUID> tenants = authorized.stream().map(UUID::fromString).collect(java.util.stream.Collectors.toUnmodifiableSet());
        InboxConsumer ic = new InboxConsumer(contextDataSource, s, () -> tenants, consumer, producer, handler);
        ic.subscribe();
        return ic;
    }

    static List<Outcome> drain(InboxConsumer ic, int atLeast) {
        List<Outcome> out = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline && out.size() < atLeast) {
            out.addAll(ic.pollOnce(Duration.ofMillis(500)));
        }
        out.addAll(ic.pollOnce(Duration.ofMillis(500)));
        return out;
    }

    static long tenantCount(String tenantId, String sql, Object param) throws SQLException {
        try (Connection c = as(SCHEMA)) {
            c.setAutoCommit(false);
            try (PreparedStatement set = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                set.setString(1, tenantId);
                set.execute();
            }
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, param);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    long n = rs.getLong(1);
                    c.commit();
                    return n;
                }
            }
        }
    }

    static long probes(String tenantId, String eventId) throws SQLException {
        return tenantCount(tenantId, "SELECT count(*) FROM release.inbox_probe WHERE event_id = ?", UUID.fromString(eventId));
    }

    static long inboxRows(String tenantId, String eventId) throws SQLException {
        return tenantCount(tenantId, "SELECT count(*) FROM release.inbox_event WHERE event_id = ?", UUID.fromString(eventId));
    }

    static long derivedEvents(String tenantId, String eventId) throws SQLException {
        return tenantCount(tenantId, "SELECT count(*) FROM release.outbox WHERE id = ?", EventIds.uuid5(DERIVED_NS, eventId));
    }

    static long auditEvents(String tenantId, String eventId) throws SQLException {
        return tenantCount(tenantId, "SELECT count(*) FROM release.outbox WHERE event_type = 'audit.event.recorded' "
                + "AND payload->'payload'->>'resourceId' = ? AND payload->'payload'->>'action' = 'event.tenant-mismatch' "
                + "AND payload->'payload'->>'result' = 'denied'", eventId);
    }

    static List<ConsumerRecord<String, byte[]>> deadLetters(Lane l, int atLeast) {
        Properties p = bootstrap();
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-reader-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<ConsumerRecord<String, byte[]>> out = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> c = new KafkaConsumer<>(p)) {
            c.subscribe(Set.of(DeadLetterRecords.topicFor(l.group())));
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && out.size() < atLeast) {
                c.poll(Duration.ofMillis(500)).forEach(out::add);
            }
            c.poll(Duration.ofSeconds(1)).forEach(out::add);
        }
        return out;
    }

    static JsonNode onlyDeadLetter(Lane l) throws Exception {
        List<ConsumerRecord<String, byte[]>> records = deadLetters(l, 1);
        assertThat(records).hasSize(1);
        JsonNode record = MAPPER.readTree(records.get(0).value());
        assertThat(DeadLetterRecords.errors(record)).as("valid against dead-letter.yaml").isEmpty();
        assertThat(record.get("consumerGroup").asString()).isEqualTo(l.group());
        assertThat(record.get("originalTopic").asString()).isEqualTo(l.topic());
        assertThat(records.get(0).key()).isEqualTo(record.get("originalKey").isNull() ? null : record.get("originalKey").asString());
        return record;
    }

    static long committed(Lane l) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(l.group()).partitionsToOffsetAndMetadata().get();
        OffsetAndMetadata o = offsets.get(new TopicPartition(l.topic(), 0));
        return o == null ? 0 : o.offset();
    }

    // ------------------------------------------------------------------ idempotency and atomicity

    @Test
    void aRedeliveredEventChangesNoStateAndPublishesNothing() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        String id = e.get("eventId").asString();
        send(l.topic(), e, new TraceContext(TRACEPARENT, null));
        send(l.topic(), e, new TraceContext(TRACEPARENT, null));
        ProbeHandler handler = new ProbeHandler();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            List<Outcome> outcomes = drain(inbox(l, kc, handler, Set.of(tenant)), 2);
            assertThat(outcomes).extracting(Outcome::kind).containsExactly(Kind.PROCESSED, Kind.DUPLICATE);
        }
        assertThat(handler.calls).hasValue(1);
        assertThat(probes(tenant, id)).isEqualTo(1);
        assertThat(derivedEvents(tenant, id)).as("one published event").isEqualTo(1);
        assertThat(inboxRows(tenant, id)).isEqualTo(1);
        assertThat(committed(l)).isEqualTo(2);
        // The group's offsets are rewound (a crash before the offset commit): a restarted consumer changes nothing.
        admin.alterConsumerGroupOffsets(l.group(), Map.of(new TopicPartition(l.topic(), 0), new OffsetAndMetadata(0))).all().get();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, handler, Set.of(tenant)), 2)).extracting(Outcome::kind)
                    .containsExactly(Kind.DUPLICATE, Kind.DUPLICATE);
        }
        assertThat(handler.calls).hasValue(1);
        assertThat(probes(tenant, id)).isEqualTo(1);
        assertThat(derivedEvents(tenant, id)).isEqualTo(1);
    }

    @Test
    void aFailedAttemptLeavesNoPartialStateAndTheRetrySucceeds() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        String id = e.get("eventId").asString();
        send(l.topic(), e, new TraceContext(TRACEPARENT, null));
        ProbeHandler handler = new ProbeHandler().failing(1);
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            List<Outcome> outcomes = drain(inbox(l, kc, handler, Set.of(tenant)), 1);
            assertThat(outcomes).singleElement().satisfies(o -> {
                assertThat(o.kind()).isEqualTo(Kind.PROCESSED);
                assertThat(o.attempts()).isEqualTo(2);
            });
        }
        assertThat(handler.calls).hasValue(2);
        assertThat(probes(tenant, id)).as("the failed attempt's row was rolled back").isEqualTo(1);
        assertThat(derivedEvents(tenant, id)).isEqualTo(1);
        assertThat(inboxRows(tenant, id)).isEqualTo(1);
    }

    @Test
    void retriesUpToTheLimitThenDeadLettersWithTheReasonAndNoState() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        String id = e.get("eventId").asString();
        send(l.topic(), e, new TraceContext(TRACEPARENT, null));
        ProbeHandler handler = new ProbeHandler().failing(Integer.MAX_VALUE);
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            List<Outcome> outcomes = drain(inbox(l, kc, handler, Set.of(tenant)), 1);
            assertThat(outcomes).singleElement().satisfies(o -> {
                assertThat(o.kind()).isEqualTo(Kind.DEAD_LETTERED);
                assertThat(o.failureKind()).isEqualTo(FailureKind.PROCESSING_FAILED);
                assertThat(o.attempts()).isEqualTo(3);
            });
        }
        assertThat(handler.calls).hasValue(3);
        assertThat(probes(tenant, id)).isZero();
        assertThat(derivedEvents(tenant, id)).isZero();
        assertThat(inboxRows(tenant, id)).isZero();
        assertThat(committed(l)).isEqualTo(1);
        JsonNode dl = onlyDeadLetter(l);
        assertThat(dl.get("failureKind").asString()).isEqualTo("processing-failed");
        assertThat(dl.get("failureReason").asString()).contains("simulated failure after the state change");
        assertThat(dl.get("attempts").asInt()).isEqualTo(3);
        assertThat(dl.get("originalEventId").asString()).isEqualTo(id);
        assertThat(dl.get("tenantId").asString()).isEqualTo(tenant);
        assertThat(dl.get("originalHeaders").get("traceparent").asString()).isEqualTo(TRACEPARENT);
        assertThat(MAPPER.readTree(dl.get("originalValue").asString())).isEqualTo(e);
    }

    // ------------------------------------------------------------------ routing to the dead-letter topic

    @Test
    void anInvalidEventGoesToTheDeadLetterTopicAtOnceWithTheValidationErrors() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        ((ObjectNode) e.get("payload")).put("score", 101);
        send(l.topic(), e, null);
        ProbeHandler handler = new ProbeHandler();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, handler, Set.of(tenant)), 1)).singleElement()
                    .satisfies(o -> assertThat(o.failureKind()).isEqualTo(FailureKind.SCHEMA_INVALID));
        }
        assertThat(handler.calls).hasValue(0);
        JsonNode dl = onlyDeadLetter(l);
        assertThat(dl.get("failureKind").asString()).isEqualTo("schema-invalid");
        assertThat(dl.get("attempts").asInt()).isEqualTo(1);
        assertThat(dl.get("validationErrors").toString()).contains("$.payload.score");
    }

    @Test
    void anUnsupportedVersionGoesToTheDeadLetterTopic() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        e.put("version", 2);
        send(l.topic(), e, null);
        ProbeHandler handler = new ProbeHandler();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, handler, Set.of(tenant)), 1)).singleElement()
                    .satisfies(o -> assertThat(o.failureKind()).isEqualTo(FailureKind.UNSUPPORTED_VERSION));
        }
        assertThat(handler.calls).hasValue(0);
        JsonNode dl = onlyDeadLetter(l);
        assertThat(dl.get("failureKind").asString()).isEqualTo("unsupported-version");
        assertThat(dl.get("originalVersion").asInt()).isEqualTo(2);
        assertThat(dl.get("failureReason").asString()).contains("version 2 is not supported");
    }

    @Test
    void aValueThatIsNotUtf8IsDeadLetteredBase64WithTheKeyTenant() throws Exception {
        Lane l = lane();
        byte[] value = {(byte) 0xff, (byte) 0xfe, 0x00, 0x41};
        send(l.topic(), tenant + ":fictional-artifact", value, null);
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, new ProbeHandler(), Set.of(tenant)), 1)).singleElement()
                    .satisfies(o -> assertThat(o.failureKind()).isEqualTo(FailureKind.SCHEMA_INVALID));
        }
        JsonNode dl = onlyDeadLetter(l);
        assertThat(dl.get("tenantId").asString()).isEqualTo(tenant);
        assertThat(dl.get("originalEventId").isNull()).isTrue();
        assertThat(dl.get("originalValueEncoding").asString()).isEqualTo("base64");
        assertThat(java.util.Base64.getDecoder().decode(dl.get("originalValue").asString())).isEqualTo(value);
    }

    @Test
    void aRecordWithNoDeterminableTenantIsCountedAndNotDeadLettered() throws Exception {
        Lane l = lane();
        send(l.topic(), null, "not json".getBytes(StandardCharsets.UTF_8), null);
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            InboxConsumer ic = inbox(l, kc, new ProbeHandler(), Set.of(tenant));
            assertThat(drain(ic, 1)).singleElement().satisfies(o -> assertThat(o.kind()).isEqualTo(Kind.UNDELIVERABLE));
            assertThat(ic.undeliverableCount()).isEqualTo(1);
        }
        assertThat(committed(l)).isEqualTo(1);
        assertThat(deadLetters(l, 0)).isEmpty();
    }

    // ------------------------------------------------------------------ tenant mismatch

    @Test
    void anUnauthorizedTenantIsDeadLetteredAndAudited() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        String id = e.get("eventId").asString();
        send(l.topic(), e, new TraceContext(TRACEPARENT, null));
        ProbeHandler handler = new ProbeHandler();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, handler, Set.of(otherTenant)), 1)).singleElement()
                    .satisfies(o -> assertThat(o.failureKind()).isEqualTo(FailureKind.TENANT_MISMATCH));
        }
        assertThat(handler.calls).hasValue(0);
        assertThat(probes(tenant, id)).isZero();
        assertThat(inboxRows(tenant, id)).as("no inbox row, so a forged record cannot pre-empt the eventId").isZero();
        assertThat(auditEvents(tenant, id)).as("audit under the claimed tenant").isEqualTo(1);
        JsonNode dl = onlyDeadLetter(l);
        assertThat(dl.get("failureKind").asString()).isEqualTo("tenant-mismatch");
        assertThat(dl.get("failureReason").asString()).contains("is not authorized");
        assertThat(dl.get("tenantId").asString()).isEqualTo(tenant);
        JsonNode audit = auditPayload(tenant, id);
        assertThat(audit.get("actor").get("type").asString()).isEqualTo("service");
        assertThat(audit.get("actor").get("id").asString()).isEqualTo(l.group());
        assertThat(audit.get("resourceType").asString()).isEqualTo("event");
        assertThat(audit.get("traceId").asString()).isEqualTo(TRACEPARENT.substring(3, 35));
    }

    @Test
    void aKeyTenantPrefixThatDiffersFromTheEnvelopeIsATenantMismatch() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        String id = e.get("eventId").asString();
        send(l.topic(), otherTenant + ":" + e.get("payload").get("softwareArtifactCanonicalId").asString(), MAPPER.writeValueAsBytes(e), null);
        ProbeHandler handler = new ProbeHandler();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, handler, Set.of(tenant, otherTenant)), 1)).singleElement()
                    .satisfies(o -> assertThat(o.failureKind()).isEqualTo(FailureKind.TENANT_MISMATCH));
        }
        assertThat(handler.calls).hasValue(0);
        assertThat(auditEvents(tenant, id)).isEqualTo(1);
        assertThat(auditEvents(otherTenant, id)).isZero();
        assertThat(onlyDeadLetter(l).get("failureReason").asString()).contains("differs from the envelope tenantId");
    }

    static JsonNode auditPayload(String tenantId, String eventId) throws Exception {
        try (Connection c = as(SCHEMA)) {
            c.setAutoCommit(false);
            try (PreparedStatement set = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                set.setString(1, tenantId);
                set.execute();
            }
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM release.outbox WHERE event_type = 'audit.event.recorded' "
                    + "AND payload->'payload'->>'resourceId' = ?")) {
                ps.setString(1, eventId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    JsonNode n = MAPPER.readTree(rs.getString(1));
                    c.commit();
                    return n.get("payload");
                }
            }
        }
    }

    // ------------------------------------------------------------------ trace context, reserved types, offsets

    @Test
    void aMissingTraceContextStartsANewTraceWithTheLinkAttributes() throws Exception {
        Lane l = lane();
        ObjectNode without = event();
        ObjectNode with = event();
        send(l.topic(), without, null);
        send(l.topic(), with, new TraceContext(TRACEPARENT, "vendor=fictional"));
        ProbeHandler handler = new ProbeHandler();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, handler, Set.of(tenant)), 2)).extracting(Outcome::kind).containsOnly(Kind.PROCESSED);
        }
        InboundEvent first = handler.seen.get(0);
        assertThat(first.traceGenerated()).isTrue();
        assertThat(TraceHeaders.validTraceparent(first.trace().traceparent())).isTrue();
        assertThat(first.traceAttributes()).containsEntry(InboundEvent.TRACE_ORIGIN, "missing-context")
                .containsEntry(InboundEvent.TRACE_EVENT_ID, without.get("eventId").asString());
        InboundEvent second = handler.seen.get(1);
        assertThat(second.traceGenerated()).isFalse();
        assertThat(second.trace()).isEqualTo(new TraceContext(TRACEPARENT, "vendor=fictional"));
        assertThat(second.traceAttributes()).isEmpty();
    }

    @Test
    void aReservedEventTypeIsAcknowledgedWithoutFailing() throws Exception {
        Lane l = lane();
        ObjectNode reserved = MAPPER.createObjectNode();
        reserved.put("eventId", UUID.randomUUID().toString());
        reserved.put("eventType", "warranty.claim.ingested");
        reserved.put("version", 1);
        reserved.put("tenantId", tenant);
        reserved.put("occurredAt", "2026-12-02T10:00:00Z");
        reserved.putObject("payload").put("note", "fictional reserved Phase 2 event");
        send(l.topic(), tenant + ":fictional-claim", MAPPER.writeValueAsBytes(reserved), null);
        ProbeHandler handler = new ProbeHandler();
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            assertThat(drain(inbox(l, kc, handler, Set.of(tenant)), 1)).singleElement()
                    .satisfies(o -> assertThat(o.kind()).isEqualTo(Kind.RESERVED_IGNORED));
        }
        assertThat(handler.calls).hasValue(0);
        assertThat(committed(l)).isEqualTo(1);
        assertThat(deadLetters(l, 0)).isEmpty();
    }

    @Test
    void anOffsetIsNotCommittedWhenTheDeadLetterSendFailsAndTheRecordIsRedelivered() throws Exception {
        Lane l = lane();
        ObjectNode e = event();
        e.put("version", 2);
        send(l.topic(), e, null);
        KafkaProducer<String, byte[]> closed = new KafkaProducer<>(OutboxRelay.producerProperties(kafka.getBootstrapServers(), "closed"));
        closed.close();
        Settings s = new Settings(SCHEMA, l.group(), "release-assurance", Set.of(l.topic()), 3, Duration.ofMillis(10), Duration.ofSeconds(5));
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            InboxConsumer broken = new InboxConsumer(contextDataSource, s, () -> Set.of(UUID.fromString(tenant)), kc, closed, new ProbeHandler());
            broken.subscribe();
            long deadline = System.currentTimeMillis() + 30_000;
            boolean threw = false;
            while (!threw && System.currentTimeMillis() < deadline) {
                try {
                    broken.pollOnce(Duration.ofMillis(500));
                } catch (InboxConsumer.DeliveryException expected) {
                    threw = true;
                }
            }
            assertThat(threw).isTrue();
            assertThat(committed(l)).isZero();
            InboxConsumer working = new InboxConsumer(contextDataSource, s, () -> Set.of(UUID.fromString(tenant)), kc, producer, new ProbeHandler());
            assertThat(drain(working, 1)).as("the same consumer sees the record again after the seek").singleElement()
                    .satisfies(o -> assertThat(o.failureKind()).isEqualTo(FailureKind.UNSUPPORTED_VERSION));
        }
        assertThat(committed(l)).isEqualTo(1);
        assertThat(onlyDeadLetter(l).get("originalOffset").asLong()).isZero();
    }

    // ------------------------------------------------------------------ observer (task 4.5)

    @Test
    void theObserverSeesEveryRecordAndItsTraceReachesTheHandler() throws Exception {
        Lane l = lane();
        ObjectNode ok = event();
        ObjectNode bad = event();
        bad.put("version", 2);
        send(l.topic(), ok, new TraceContext(TRACEPARENT, null));
        send(l.topic(), bad, null);
        TraceContext consumerSpan = new TraceContext("00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01", null);
        List<String> calls = new CopyOnWriteArrayList<>();
        InboxObserver observer = new InboxObserver() {
            @Override
            public Processing start(InboundEvent event, String consumerGroup) {
                calls.add("start " + event.eventId() + " " + consumerGroup + " " + event.trace().traceparent());
                return new Processing() {
                    @Override
                    public TraceContext trace() {
                        return consumerSpan;
                    }

                    @Override
                    public void outcome(Outcome outcome) {
                        calls.add("outcome " + outcome.kind());
                    }

                    @Override
                    public void close() {
                        calls.add("close");
                    }
                };
            }

            @Override
            public void deadLettered(String consumerGroup, String topic, FailureKind kind) {
                calls.add("dlt " + consumerGroup + " " + topic + " " + kind.wire());
            }
        };
        ProbeHandler handler = new ProbeHandler();
        Settings s = new Settings(SCHEMA, l.group(), "release-assurance", Set.of(l.topic()), 3, Duration.ofMillis(10), Duration.ofSeconds(30));
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            InboxConsumer ic = new InboxConsumer(contextDataSource, s, () -> Set.of(UUID.fromString(tenant)), kc, producer, handler, observer);
            ic.subscribe();
            assertThat(drain(ic, 2)).extracting(Outcome::kind).containsExactly(Kind.PROCESSED, Kind.DEAD_LETTERED);
        }
        assertThat(handler.seen).singleElement().satisfies(e -> assertThat(e.trace()).isEqualTo(consumerSpan));
        assertThat(calls).containsExactly("start " + ok.get("eventId").asString() + " " + l.group() + " " + TRACEPARENT,
                "outcome PROCESSED", "close", "dlt " + l.group() + " " + l.topic() + " unsupported-version");
    }

    // ------------------------------------------------------------------ subscription helper

    @Test
    void theSubscriptionHelperReturnsTheTopicsTheGroupActuallyConsumes() throws Exception {
        Lane l = lane();
        String second = "inbox-test-second-" + UUID.randomUUID();
        admin.createTopics(List.of(new NewTopic(second, 2, (short) 1))).all().get();
        Settings s = new Settings(SCHEMA, l.group(), "release-assurance", Set.of(l.topic(), second), 3, Duration.ofMillis(10), Duration.ofSeconds(30));
        try (KafkaConsumer<String, byte[]> kc = kafkaConsumer(l)) {
            InboxConsumer ic = new InboxConsumer(contextDataSource, s, () -> Set.of(UUID.fromString(tenant)), kc, producer, new ProbeHandler());
            ic.subscribe();
            long deadline = System.currentTimeMillis() + 30_000;
            while (!kc.assignment().stream().map(TopicPartition::topic).collect(java.util.stream.Collectors.toSet())
                    .equals(Set.of(l.topic(), second)) && System.currentTimeMillis() < deadline) {
                ic.pollOnce(Duration.ofMillis(200));
            }
            Set<String> topics = ConsumerGroupSubscriptions.subscribedTopics(admin, l.group(), Duration.ofSeconds(30));
            assertThat(topics).containsExactlyInAnyOrder(l.topic(), second);
            assertThat(topics).doesNotContain(DeadLetterRecords.topicFor(l.group()), EVENT_TYPE);
        }
        assertThatThrownBy(() -> ConsumerGroupSubscriptions.subscribedTopics(admin, l.group(), Duration.ofSeconds(1)))
                .as("a group with no live member has no subscription").isInstanceOf(java.util.concurrent.TimeoutException.class);
    }
}
