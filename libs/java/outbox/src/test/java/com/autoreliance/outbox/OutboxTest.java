package com.autoreliance.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 4.2 Testcontainers tests (PostgreSQL and Kafka, both the images pinned in platform/docker-compose.yml) of the
 * outbox writer and relay against the real `release` schema migrations (V1 and V2 of release-assurance). All data
 * is fictional.
 */
class OutboxTest {

    static final String SCHEMA = "release";
    static final String TOPIC = "release.risk.scored";
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();
    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    static BootstrappedPostgres pg;
    static KafkaContainer kafka;
    static HikariDataSource relayDataSource;
    static KafkaProducer<String, byte[]> producer;
    static final OutboxWriter WRITER = new OutboxWriter(SCHEMA);
    static final String DLT_TOPIC = "dlt.outbox-test";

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

    @BeforeAll
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        try (Connection c = as(SCHEMA); Statement s = c.createStatement()) {
            for (String file : List.of("V1__baseline.sql", "V2__outbox_relay.sql")) {
                s.execute(Files.readString(REPO.resolve("services/release-assurance/src/main/resources/db/migration/release/" + file)));
            }
            s.execute("CREATE TABLE release.state_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL)");
            s.execute("SELECT platform.enable_tenant_rls('release.state_probe')");
        }
        kafka = new KafkaContainer(org.testcontainers.utility.DockerImageName.parse(composeImage("kafka")).asCompatibleSubstituteFor("apache/kafka"));
        kafka.start();
        try (Admin admin = Admin.create(Properties_of(kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 3, (short) 1), new NewTopic(DLT_TOPIC, 1, (short) 1))).all().get();
        }
        relayDataSource = new HikariDataSource();
        relayDataSource.setJdbcUrl(pg.jdbcUrl());
        relayDataSource.setUsername(SCHEMA + "_relay");
        relayDataSource.setPassword(pg.credentialFor(SCHEMA + "_relay"));
        producer = new KafkaProducer<>(OutboxRelay.producerProperties(kafka.getBootstrapServers(), "outbox-test"));
    }

    static Properties Properties_of(String bootstrap) {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap);
        return p;
    }

    @AfterAll
    static void stop() {
        if (producer != null) {
            producer.close();
        }
        if (relayDataSource != null) {
            relayDataSource.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    @BeforeEach
    void drainPending() throws Exception {
        new OutboxRelay(relayDataSource, SCHEMA, producer, 100, Duration.ofSeconds(30)).publishPending();
    }

    static ObjectNode event() throws Exception {
        JsonNode vectors = MAPPER.readTree(Files.readString(REPO.resolve("libs/test-vectors/events.json")));
        for (JsonNode v : vectors.get("validEvents")) {
            if (v.get("event").get("eventType").asString().equals(TOPIC)) {
                ObjectNode e = (ObjectNode) v.get("event").deepCopy();
                e.put("eventId", UUID.randomUUID().toString());
                return e;
            }
        }
        throw new IllegalStateException("no " + TOPIC + " vector");
    }

    static void inTenantTransaction(String tenant, SqlWork work) throws Exception {
        try (Connection c = as(SCHEMA)) {
            c.setAutoCommit(false);
            try (Statement s = c.createStatement()) {
                s.execute("SET LOCAL app.tenant_id = '" + tenant + "'");
            }
            try {
                work.run(c);
                c.commit();
            } catch (Exception e) {
                c.rollback();
                throw e;
            }
        }
    }

    interface SqlWork {
        void run(Connection c) throws Exception;
    }

    static void stateChange(Connection c, String tenant) throws SQLException {
        try (var ps = c.prepareStatement("INSERT INTO release.state_probe (id, tenant_id) VALUES (?, ?)")) {
            ps.setObject(1, UUID.randomUUID());
            ps.setObject(2, UUID.fromString(tenant));
            ps.executeUpdate();
        }
    }

    static long count(String sql, String eventId) throws SQLException {
        try (Connection c = as(SCHEMA + "_relay"); var ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(eventId));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    static List<ConsumerRecord<String, byte[]>> consume(String eventId, int atLeast) {
        Properties p = Properties_of(kafka.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "outbox-test-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<ConsumerRecord<String, byte[]>> out = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(Set.of(TOPIC));
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && out.size() < atLeast) {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(500))) {
                    if (MAPPER.readTree(r.value()).get("eventId").asString().equals(eventId)) {
                        out.add(r);
                    }
                }
            }
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofSeconds(2))) {
                if (MAPPER.readTree(r.value()).get("eventId").asString().equals(eventId)) {
                    out.add(r);
                }
            }
        }
        return out;
    }

    // ------------------------------------------------------------------ atomicity

    @Test
    void stateChangeAndEventCommitTogether() throws Exception {
        ObjectNode e = event();
        String tenant = e.get("tenantId").asString();
        inTenantTransaction(tenant, c -> {
            stateChange(c, tenant);
            WRITER.write(c, e, new TraceContext(TRACEPARENT, null));
        });
        assertThat(count("SELECT count(*) FROM release.outbox WHERE id = ?", e.get("eventId").asString())).isEqualTo(1);
    }

    @Test
    void rollbackRemovesBothTheStateChangeAndTheEvent() throws Exception {
        ObjectNode e = event();
        String tenant = e.get("tenantId").asString();
        long before;
        try (Connection c = as(SCHEMA); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.execute("SET LOCAL app.tenant_id = '" + tenant + "'");
            try (ResultSet rs = s.executeQuery("SELECT count(*) FROM release.state_probe")) {
                rs.next();
                before = rs.getLong(1);
            }
            c.commit();
        }
        assertThatThrownBy(() -> inTenantTransaction(tenant, c -> {
            stateChange(c, tenant);
            WRITER.write(c, e, null);
            throw new IllegalStateException("simulated failure after both writes");
        })).hasMessageContaining("simulated failure");
        assertThat(count("SELECT count(*) FROM release.outbox WHERE id = ?", e.get("eventId").asString())).isZero();
        try (Connection c = as(SCHEMA); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.execute("SET LOCAL app.tenant_id = '" + tenant + "'");
            try (ResultSet rs = s.executeQuery("SELECT count(*) FROM release.state_probe")) {
                rs.next();
                assertThat(rs.getLong(1)).isEqualTo(before);
            }
            c.commit();
        }
    }

    @Test
    void anInvalidEventIsNeverStored() throws Exception {
        ObjectNode e = event();
        ((ObjectNode) e.get("payload")).put("score", 101);
        assertThatThrownBy(() -> inTenantTransaction(e.get("tenantId").asString(), c -> WRITER.write(c, e, null)))
                .isInstanceOf(EventValidator.EventValidationException.class);
        assertThat(count("SELECT count(*) FROM release.outbox WHERE id = ?", e.get("eventId").asString())).isZero();
    }

    @Test
    void anEventOfAnotherTenantIsRejectedByTheTenantPolicy() throws Exception {
        ObjectNode e = event();
        assertThatThrownBy(() -> inTenantTransaction("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910", c -> WRITER.write(c, e, null)))
                .isInstanceOfSatisfying(SQLException.class, ex -> assertThat(ex.getSQLState()).isEqualTo("42501"));
    }

    // ------------------------------------------------------------------ dead-letter records (task 7.5b)

    @Test
    void aDeadLetterRecordCommitsWithTheStateChangeAndIsRelayedToItsTopicWithItsKey() throws Exception {
        String tenant = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
        UUID id = UUID.randomUUID();
        UUID aggregate = UUID.randomUUID();
        ObjectNode record = MAPPER.createObjectNode().put("tenantId", tenant).put("reason", "FICTIONAL poison record " + id);
        inTenantTransaction(tenant, c -> {
            stateChange(c, tenant);
            WRITER.writeRecord(c, id, DLT_TOPIC, UUID.fromString(tenant), aggregate.toString(), record, new TraceContext(TRACEPARENT, null));
        });
        assertThat(count("SELECT count(*) FROM release.outbox WHERE id = ? AND topic = 'dlt.outbox-test'", id.toString())).isEqualTo(1);
        new OutboxRelay(relayDataSource, SCHEMA, producer, 100, Duration.ofSeconds(30)).publishPending();
        Properties p = Properties_of(kafka.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "outbox-test-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<ConsumerRecord<String, byte[]>> mine = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(Set.of(DLT_TOPIC));
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && mine.isEmpty()) {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(500))) {
                    if (MAPPER.readTree(r.value()).equals(record)) {
                        mine.add(r);
                    }
                }
            }
        }
        assertThat(mine).hasSize(1);
        assertThat(mine.get(0).key()).isEqualTo(tenant + ":" + aggregate);
        assertThat(new String(mine.get(0).headers().lastHeader(TraceHeaders.TRACEPARENT).value(), StandardCharsets.US_ASCII)).isEqualTo(TRACEPARENT);
    }

    @Test
    void writeRecordRefusesADomainTopicAMismatchedTenantAndAnInvalidAggregate() throws Exception {
        String tenant = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
        ObjectNode record = MAPPER.createObjectNode().put("tenantId", tenant);
        for (String topic : List.of(TOPIC, "dlt", "dlt.", "DLT.x", "dlt.x y")) {
            assertThatThrownBy(() -> inTenantTransaction(tenant, c -> WRITER.writeRecord(c, UUID.randomUUID(), topic, UUID.fromString(tenant), "a", record, null)))
                    .as(topic).isInstanceOf(IllegalArgumentException.class);
        }
        ObjectNode other = MAPPER.createObjectNode().put("tenantId", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
        assertThatThrownBy(() -> inTenantTransaction(tenant, c -> WRITER.writeRecord(c, UUID.randomUUID(), DLT_TOPIC, UUID.fromString(tenant), "a", other, null)))
                .isInstanceOf(IllegalArgumentException.class);
        for (String aggregate : List.of("", "a:b", "a b")) {
            assertThatThrownBy(() -> inTenantTransaction(tenant, c -> WRITER.writeRecord(c, UUID.randomUUID(), DLT_TOPIC, UUID.fromString(tenant), aggregate, record, null)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    // ------------------------------------------------------------------ relay

    @Test
    void relayPublishesWithTheStoredKeyHeadersAndEnvelopeAndMarksThePublished() throws Exception {
        ObjectNode e = event();
        String id = e.get("eventId").asString();
        inTenantTransaction(e.get("tenantId").asString(), c -> WRITER.write(c, e, new TraceContext(TRACEPARENT, "vendor=fictional")));
        var result = new OutboxRelay(relayDataSource, SCHEMA, producer, 10, Duration.ofSeconds(30)).publishPending();
        assertThat(result.published()).isPositive();
        assertThat(count("SELECT count(*) FROM release.outbox WHERE id = ? AND published_at IS NOT NULL", id)).isEqualTo(1);
        List<ConsumerRecord<String, byte[]>> records = consume(id, 1);
        assertThat(records).hasSize(1);
        ConsumerRecord<String, byte[]> r = records.get(0);
        assertThat(r.key()).isEqualTo(e.get("tenantId").asString() + ":" + e.get("payload").get("softwareArtifactCanonicalId").asString());
        assertThat(new String(r.headers().lastHeader(TraceHeaders.TRACEPARENT).value(), StandardCharsets.US_ASCII)).isEqualTo(TRACEPARENT);
        assertThat(TraceHeaders.extract(r.headers())).contains(new TraceContext(TRACEPARENT, "vendor=fictional"));
        assertThat(MAPPER.readTree(r.value())).isEqualTo(e);
        assertThat(new OutboxRelay(relayDataSource, SCHEMA, producer, 10, Duration.ofSeconds(30)).publishPending().published()).isZero();
    }

    @Test
    void aRelayCrashBeforeCommitRedeliversOnRestartAndLosesNothing() throws Exception {
        ObjectNode e = event();
        String id = e.get("eventId").asString();
        inTenantTransaction(e.get("tenantId").asString(), c -> WRITER.write(c, e, new TraceContext(TRACEPARENT, null)));
        OutboxRelay crashing = new OutboxRelay(relayDataSource, SCHEMA, producer, 10, Duration.ofSeconds(30), ids -> {
            throw new IllegalStateException("simulated relay crash after send, before commit");
        });
        assertThatThrownBy(crashing::publishPending).hasMessageContaining("simulated relay crash");
        assertThat(count("SELECT count(*) FROM release.outbox WHERE id = ? AND published_at IS NULL", id)).isEqualTo(1);
        var restarted = new OutboxRelay(relayDataSource, SCHEMA, producer, 10, Duration.ofSeconds(30)).publishPending();
        assertThat(restarted.published()).isPositive();
        assertThat(count("SELECT count(*) FROM release.outbox WHERE id = ? AND published_at IS NOT NULL", id)).isEqualTo(1);
        List<ConsumerRecord<String, byte[]>> records = consume(id, 2);
        assertThat(records).as("at least once: sent before the crash and again after the restart").hasSize(2);
        assertThat(records).allSatisfy(r -> assertThat(TraceHeaders.extract(r.headers())).isPresent());
    }

    // ------------------------------------------------------------------ relay role

    @Test
    void theRelayRoleReadsOnlyTheOutboxAndUpdatesOnlyPublishTracking() throws Exception {
        ObjectNode e = event();
        inTenantTransaction(e.get("tenantId").asString(), c -> WRITER.write(c, e, null));
        try (Connection c = as(SCHEMA + "_relay"); Statement s = c.createStatement()) {
            try (ResultSet rs = s.executeQuery("SELECT count(*) FROM release.outbox WHERE published_at IS NULL")) {
                rs.next();
                assertThat(rs.getLong(1)).as("every tenant's pending rows").isPositive();
            }
            for (String sql : List.of("SELECT count(*) FROM release.state_probe", "SELECT count(*) FROM release.inbox_event",
                    "UPDATE release.outbox SET payload = '{}'::jsonb", "DELETE FROM release.outbox",
                    "INSERT INTO release.outbox (id, tenant_id, aggregate_id, event_type, topic, partition_key, payload) "
                            + "VALUES (gen_random_uuid(), gen_random_uuid(), 'x', 'x', 'x', 'x', '{}'::jsonb)",
                    "SELECT count(*) FROM integration.outbox")) {
                assertThatThrownBy(() -> s.execute(sql)).as(sql)
                        .isInstanceOfSatisfying(SQLException.class, ex -> assertThat(ex.getSQLState()).isEqualTo("42501"));
            }
        }
        try (Connection c = as(SCHEMA); Statement s = c.createStatement(); ResultSet rs = s.executeQuery("SELECT count(*) FROM release.outbox")) {
            rs.next();
            assertThat(rs.getLong(1)).as("the context role without a tenant still sees zero rows").isZero();
        }
    }
}
