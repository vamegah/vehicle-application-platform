package com.autoreliance.legacyintegration.identity;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.events.EventIds;
import com.autoreliance.inbox.InboxConsumer;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.outbox.OutboxRelay;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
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
 * Task 7.3b tests of the vehicle.identity.resolved consumer of legacy-integration with the real inbox consumer, on the bootstrapped PostgreSQL
 * Testcontainer and Kafka from the compose image: a software-artifact event enters the projection and its triple looks up its Canonical_ID;
 * other entity types change nothing; a redelivered event is a duplicate; an older or equal entityVersion changes nothing while a higher one
 * updates; tenants are separate; and a wrong-tenant or schema-invalid event goes to dlt.legacy-integration-identity. All data is fictional.
 */
class SoftwareArtifactProjectionTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final UUID TENANT_A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID TENANT_B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final UUID IDENTITY_NAMESPACE = UUID.fromString("b7e2d9c4-1a5f-4e83-a6d0-2f9c8b7e6d51");
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    static final String DLT = "dlt." + SoftwareArtifactProjection.GROUP;
    static KafkaContainer kafka;
    static HikariDataSource dataSource;
    static KafkaProducer<String, byte[]> producer;
    static KafkaConsumer<String, byte[]> kafkaConsumer;
    static InboxConsumer inbox;
    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+(?:profiles:|#).*\\R)*\\s+image:\\s*(\\S+)").matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image");
        }
        return m.group(1);
    }
    @BeforeAll
    static void start() throws Exception {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(dataSource).migrate();
        kafka = new KafkaContainer(DockerImageName.parse(composeImage("kafka")).asCompatibleSubstituteFor("apache/kafka"));
        kafka.start();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(SoftwareArtifactProjection.TOPIC, 3, (short) 1), new NewTopic(DLT, 1, (short) 1))).all().get();
        }
        producer = new KafkaProducer<>(OutboxRelay.producerProperties(kafka.getBootstrapServers(), "projection-test"));
        kafkaConsumer = new KafkaConsumer<>(InboxConsumer.consumerProperties(kafka.getBootstrapServers(), SoftwareArtifactProjection.GROUP, "projection-test"),
                new StringDeserializer(), new ByteArrayDeserializer());
        InboxConsumer.Settings defaults = InboxConsumer.Settings.of(SCHEMA, SoftwareArtifactProjection.GROUP, "legacy-integration",
                Set.of(SoftwareArtifactProjection.TOPIC));
        InboxConsumer.Settings settings = new InboxConsumer.Settings(defaults.schema(), defaults.consumerGroup(), defaults.sourceContext(), defaults.topics(),
                defaults.maxAttempts(), Duration.ofMillis(10), defaults.deadLetterTimeout());
        inbox = new InboxConsumer(dataSource, settings, () -> Set.of(TENANT_A, TENANT_B), kafkaConsumer, producer, new SoftwareArtifactProjection());
        inbox.subscribe();
    }
    @AfterAll
    static void stop() {
        if (kafkaConsumer != null) {
            kafkaConsumer.close();
        }
        if (producer != null) {
            producer.close();
        }
        if (dataSource != null) {
            dataSource.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }
    static ObjectNode event(UUID tenant, UUID canonicalId, String entityType, int version, Map<String, Object> attributes) {
        ObjectNode e = JSON.createObjectNode();
        e.put("eventId", EventIds.uuid5(IDENTITY_NAMESPACE, tenant + "|" + canonicalId + "|" + version).toString());
        e.put("eventType", SoftwareArtifactProjection.TOPIC).put("version", 1).put("tenantId", tenant.toString()).put("occurredAt", "2026-11-02T09:00:00.000Z");
        ObjectNode p = e.putObject("payload");
        p.put("canonicalId", canonicalId.toString()).put("entityType", entityType).put("entityVersion", version)
                .put("change", version == 1 ? "created" : "updated").put("resolvedAt", "2026-11-02T09:00:00.000Z");
        p.set("attributes", JSON.valueToTree(attributes));
        return e;
    }
    static Map<String, Object> software(String ecu, String fw, String cal) {
        return Map.of("ecu", ecu, "firmwareVersion", fw, "calibrationId", cal);
    }
    static List<InboxConsumer.Outcome> deliver(ObjectNode... events) throws Exception {
        return deliver(null, events);
    }
    static List<InboxConsumer.Outcome> deliver(String keyTenant, ObjectNode... events) throws Exception {
        for (ObjectNode e : events) {
            String key = (keyTenant == null ? e.get("tenantId").asString() : keyTenant) + ":" + e.get("payload").get("canonicalId").asString();
            producer.send(new ProducerRecord<>(SoftwareArtifactProjection.TOPIC, key, e.toString().getBytes(StandardCharsets.UTF_8))).get();
        }
        List<InboxConsumer.Outcome> out = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 30_000;
        while (out.size() < events.length && System.currentTimeMillis() < deadline) {
            out.addAll(inbox.pollOnce(Duration.ofMillis(500)));
        }
        assertThat(out).hasSize(events.length);
        return out;
    }
    static Optional<UUID> lookup(UUID tenant, String ecu, String fw, String cal) throws Exception {
        return new TenantTransactions(dataSource).inTenant(tenant.toString(), c -> SoftwareArtifactProjection.lookup(c, ecu, fw, cal));
    }
    static Integer storedVersion(UUID tenant, UUID canonicalId) throws Exception {
        return new TenantTransactions(dataSource).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT entity_version FROM " + SCHEMA + ".identity_software_artifact WHERE canonical_id = ?")) {
                ps.setObject(1, canonicalId);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? rs.getInt(1) : null;
                }
            }
        });
    }
    static String tag() {
        return UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }
    @Test
    void aSoftwareArtifactEventEntersTheProjectionAndItsTripleLooksUpItsCanonicalId() throws Exception {
        String t = tag();
        UUID id = UUID.randomUUID();
        assertThat(deliver(event(TENANT_A, id, "software-artifact", 1, software("FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t))))
                .extracting(InboxConsumer.Outcome::kind).containsExactly(InboxConsumer.Kind.PROCESSED);
        assertThat(lookup(TENANT_A, "FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t)).contains(id);
        assertThat(lookup(TENANT_A, "FICT-ECU-" + t, "1.0.1", "FICT-CAL-" + t)).isEmpty();
        assertThat(lookup(TENANT_B, "FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t)).as("another tenant does not see it").isEmpty();
    }
    @Test
    void otherEntityTypesChangeNothing() throws Exception {
        UUID vehicle = UUID.randomUUID();
        assertThat(deliver(event(TENANT_A, vehicle, "vehicle", 1, Map.of("modelYear", 2027, "trim", "FICT", "plant", "FICT", "buildDate", "2026-11-02")),
                event(TENANT_A, UUID.randomUUID(), "component-instance", 1, Map.of("partNumber", "FICT-PN", "supplierBatch", "FICT-B"))))
                .extracting(InboxConsumer.Outcome::kind).containsOnly(InboxConsumer.Kind.PROCESSED);
        assertThat(storedVersion(TENANT_A, vehicle)).isNull();
    }
    @Test
    void aRedeliveryIsADuplicateAndOnlyAHigherVersionUpdates() throws Exception {
        String t = tag();
        UUID id = UUID.randomUUID();
        ObjectNode v2 = event(TENANT_A, id, "software-artifact", 2, software("FICT-ECU-" + t, "2.0.0", "FICT-CAL-" + t));
        deliver(v2);
        assertThat(deliver(v2)).extracting(InboxConsumer.Outcome::kind).containsExactly(InboxConsumer.Kind.DUPLICATE);
        deliver(event(TENANT_A, id, "software-artifact", 1, software("FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t)));
        assertThat(storedVersion(TENANT_A, id)).as("an older version changes nothing").isEqualTo(2);
        assertThat(lookup(TENANT_A, "FICT-ECU-" + t, "2.0.0", "FICT-CAL-" + t)).contains(id);
        assertThat(lookup(TENANT_A, "FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t)).isEmpty();
        deliver(event(TENANT_A, id, "software-artifact", 3, software("FICT-ECU-" + t, "3.0.0", "FICT-CAL-" + t)));
        assertThat(storedVersion(TENANT_A, id)).isEqualTo(3);
        assertThat(lookup(TENANT_A, "FICT-ECU-" + t, "3.0.0", "FICT-CAL-" + t)).contains(id);
    }
    @Test
    void aTripleWithTwoArtifactsLooksUpNothing() throws Exception {
        String t = tag();
        deliver(event(TENANT_B, UUID.randomUUID(), "software-artifact", 1, software("FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t)),
                event(TENANT_B, UUID.randomUUID(), "software-artifact", 1, software("FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t)));
        assertThat(lookup(TENANT_B, "FICT-ECU-" + t, "1.0.0", "FICT-CAL-" + t)).as("ambiguous").isEmpty();
    }
    @Test
    void aWrongTenantOrInvalidEventGoesToTheGroupsDeadLetterTopic() throws Exception {
        UUID outsider = UUID.randomUUID();
        ObjectNode foreign = event(outsider, UUID.randomUUID(), "software-artifact", 1, software("FICT-ECU-X", "1.0.0", "FICT-CAL-X"));
        ObjectNode mismatched = event(TENANT_A, UUID.randomUUID(), "software-artifact", 1, software("FICT-ECU-Y", "1.0.0", "FICT-CAL-Y"));
        ObjectNode invalid = event(TENANT_A, UUID.randomUUID(), "software-artifact", 1, software("FICT-ECU-Z", "1.0.0", "FICT-CAL-Z"));
        ((ObjectNode) invalid.get("payload")).remove("entityVersion");
        List<InboxConsumer.Outcome> out = new ArrayList<>(deliver(foreign));
        out.addAll(deliver(TENANT_B.toString(), mismatched));
        out.addAll(deliver(invalid));
        assertThat(out).extracting(InboxConsumer.Outcome::kind).containsOnly(InboxConsumer.Kind.DEAD_LETTERED);
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-reader-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        List<String> kinds = new ArrayList<>();
        try (KafkaConsumer<String, String> reader = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            reader.subscribe(List.of(DLT));
            long deadline = System.currentTimeMillis() + 20_000;
            while (kinds.size() < 3 && System.currentTimeMillis() < deadline) {
                reader.poll(Duration.ofMillis(500)).forEach(r -> {
                    JsonNode record = JSON.readTree(r.value());
                    kinds.add(record.get("failureKind").asString());
                });
            }
        }
        assertThat(kinds).contains("tenant-mismatch", "schema-invalid");
        assertThat(lookup(TENANT_A, "FICT-ECU-Y", "1.0.0", "FICT-CAL-Y")).isEmpty();
    }
}
