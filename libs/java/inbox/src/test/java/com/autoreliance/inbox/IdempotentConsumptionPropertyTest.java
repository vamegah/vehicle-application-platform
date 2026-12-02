package com.autoreliance.inbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.events.EventIds;
import com.autoreliance.inbox.InboxConsumer.Kind;
import com.autoreliance.inbox.InboxConsumer.Outcome;
import com.autoreliance.inbox.InboxConsumer.Settings;
import com.autoreliance.outbox.OutboxWriter;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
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
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 4.6 property test (jqwik, 100 tries) over {@link IdempotencyHarness}: the real inbox consumer and the real
 * `configuration` schema migrations (V1 to V3 of configuration-assurance) on the PostgreSQL image of
 * platform/docker-compose.yml. Each try is a fresh consumer group with generated events (two seed tenants, eventIds
 * sometimes shared across tenants, zero to three redeliveries each, shuffled). Records are handed to
 * {@code InboxConsumer.process} directly, so no broker is involved. All data is fictional.
 */
class IdempotentConsumptionPropertyTest {

    // Feature: autoreliance-phase1-foundation-release-wedge, Property 24: Idempotent consumption produces no extra effect

    static final String SCHEMA = "configuration";
    static final String TOPIC = "release.risk.scored";
    static final List<String> TENANTS = List.of("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final UUID DERIVED_NS = UUID.fromString("4e1f0c7a-9b2d-4a6e-8c3f-5d7b1a2e9f60");
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();
    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final AtomicInteger GROUPS = new AtomicInteger();

    static BootstrappedPostgres pg;
    static HikariDataSource contextDataSource;
    static JsonNode vector;

    @BeforeContainer
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        try (Connection c = as(SCHEMA); Statement s = c.createStatement()) {
            for (String file : List.of("V1__baseline.sql", "V2__outbox_relay.sql", "V3__inbox_key.sql")) {
                s.execute(Files.readString(REPO.resolve("services/configuration-assurance/src/main/resources/db/migration/configuration/" + file)));
            }
            s.execute("CREATE TABLE configuration.idempotency_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL, event_id uuid NOT NULL)");
            s.execute("SELECT platform.enable_tenant_rls('configuration.idempotency_probe')");
        }
        contextDataSource = new HikariDataSource();
        contextDataSource.setJdbcUrl(pg.jdbcUrl());
        contextDataSource.setUsername(SCHEMA);
        contextDataSource.setPassword(pg.credentialFor(SCHEMA));
        contextDataSource.setMaximumPoolSize(2);
        for (JsonNode v : MAPPER.readTree(Files.readString(REPO.resolve("libs/test-vectors/events.json"))).get("validEvents")) {
            if (v.get("event").get("eventType").asString().equals(TOPIC)) {
                vector = v.get("event");
            }
        }
    }

    @AfterContainer
    static void stop() {
        if (contextDataSource != null) {
            contextDataSource.close();
        }
    }

    static Connection as(String role) throws SQLException {
        return DriverManager.getConnection(pg.jdbcUrl(), role, pg.credentialFor(role));
    }

    /** One generated event: its tenant, whether it reuses the previous event's eventId, and how often it is redelivered. */
    record Planned(int tenant, boolean reuseEventId, int redeliveries) {
    }

    @Provide
    Arbitrary<List<Planned>> plans() {
        return Combinators.combine(Arbitraries.integers().between(0, 1), Arbitraries.of(false, false, true), Arbitraries.integers().between(0, 3))
                .as(Planned::new).list().ofMinSize(1).ofMaxSize(6);
    }

    @Property(tries = 100)
    void redeliveringAProcessedEventProducesNoExtraEffect(@ForAll("plans") List<Planned> plan, @ForAll long shuffleSeed) throws Exception {
        String group = "configuration-assurance.property-" + GROUPS.incrementAndGet();
        List<ConsumerRecord<String, byte[]>> firsts = new ArrayList<>();
        List<ConsumerRecord<String, byte[]>> again = new ArrayList<>();
        Set<String> identities = new java.util.HashSet<>();
        String previousEventId = null;
        long offset = 0;
        for (Planned p : plan) {
            String tenant = TENANTS.get(p.tenant());
            String eventId = p.reuseEventId() && previousEventId != null ? previousEventId : UUID.randomUUID().toString();
            if (!identities.add(tenant + "|" + eventId)) {
                eventId = UUID.randomUUID().toString(); // the same (tenant, eventId) twice is a redelivery, generated below
                identities.add(tenant + "|" + eventId);
            }
            previousEventId = eventId;
            byte[] value = MAPPER.writeValueAsBytes(event(tenant, eventId));
            String key = tenant + ":" + vector.get("payload").get("softwareArtifactCanonicalId").asString();
            firsts.add(new ConsumerRecord<>(TOPIC, 0, offset++, key, value));
            for (int i = 0; i < p.redeliveries(); i++) {
                again.add(new ConsumerRecord<>(TOPIC, 0, offset++, key, value));
            }
        }
        // Each redelivery comes after its first delivery; otherwise everything is shuffled together.
        List<ConsumerRecord<String, byte[]>> deliveries = new ArrayList<>(firsts);
        Random random = new Random(shuffleSeed);
        Collections.shuffle(deliveries, random);
        for (ConsumerRecord<String, byte[]> r : again) {
            int first = indexOfIdentity(deliveries, IdempotencyHarness.identity(r));
            deliveries.add(first + 1 + random.nextInt(deliveries.size() - first), r);
        }

        AtomicInteger handled = new AtomicInteger();
        EventHandler handler = (c, e) -> {
            handled.incrementAndGet();
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO configuration.idempotency_probe (id, tenant_id, event_id) VALUES (?, ?, ?)")) {
                ps.setObject(1, UUID.randomUUID());
                ps.setObject(2, e.tenantId());
                ps.setObject(3, e.eventId());
                ps.executeUpdate();
            }
            ObjectNode derived = (ObjectNode) e.envelope().deepCopy();
            derived.put("eventId", EventIds.uuid5(DERIVED_NS, group + "|" + e.tenantId() + "|" + e.eventId()).toString());
            new OutboxWriter(SCHEMA).write(c, derived, e.trace());
        };
        Consumer<String, byte[]> unusedConsumer = new MockConsumer<>("earliest");
        Producer<String, byte[]> unusedProducer = new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
        Settings settings = new Settings(SCHEMA, group, "configuration-assurance", Set.of(TOPIC), 3, Duration.ofMillis(1), Duration.ofSeconds(5));
        InboxConsumer consumer = new InboxConsumer(contextDataSource, settings,
                () -> Set.of(UUID.fromString(TENANTS.get(0)), UUID.fromString(TENANTS.get(1))), unusedConsumer, unusedProducer, handler);

        IdempotencyHarness.Report report = IdempotencyHarness.check(consumer, deliveries, () -> snapshot(group));

        assertThat(report.firstDeliveries()).isEqualTo(firsts.size());
        assertThat(report.redeliveries()).isEqualTo(again.size());
        assertThat(handled).as("the handler ran exactly once per (eventId, tenantId)").hasValue(firsts.size());
        assertThat(report.outcomes()).extracting(Outcome::kind).filteredOn(k -> k == Kind.PROCESSED).hasSize(firsts.size());
        assertThat(((MockProducer<String, byte[]>) unusedProducer).history()).as("nothing was dead-lettered").isEmpty();
        List<String> state = snapshot(group);
        assertThat(state.stream().filter(s -> s.startsWith("inbox ")).count()).isEqualTo(firsts.size());
    }

    @Example
    void theHarnessFailsWhenARedeliveryChangesTheState() throws Exception {
        String group = "configuration-assurance.property-" + GROUPS.incrementAndGet();
        String tenant = TENANTS.get(0);
        byte[] value = MAPPER.writeValueAsBytes(event(tenant, UUID.randomUUID().toString()));
        String key = tenant + ":" + vector.get("payload").get("softwareArtifactCanonicalId").asString();
        List<ConsumerRecord<String, byte[]>> deliveries = List.of(new ConsumerRecord<>(TOPIC, 0, 0, key, value),
                new ConsumerRecord<>(TOPIC, 0, 1, key, value));
        Settings settings = new Settings(SCHEMA, group, "configuration-assurance", Set.of(TOPIC), 3, Duration.ofMillis(1), Duration.ofSeconds(5));
        InboxConsumer consumer = new InboxConsumer(contextDataSource, settings, () -> Set.of(UUID.fromString(tenant)),
                new MockConsumer<>("earliest"), new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer()), (c, e) -> { });
        AtomicInteger reads = new AtomicInteger();
        assertThatThrownBy(() -> IdempotencyHarness.check(consumer, deliveries, reads::incrementAndGet))
                .isInstanceOf(AssertionError.class).hasMessageContaining("changed the state");
    }

    static int indexOfIdentity(List<ConsumerRecord<String, byte[]>> deliveries, String identity) {
        for (int i = 0; i < deliveries.size(); i++) {
            if (IdempotencyHarness.identity(deliveries.get(i)).equals(identity)) {
                return i;
            }
        }
        throw new IllegalStateException("no first delivery of " + identity);
    }

    static ObjectNode event(String tenant, String eventId) {
        ObjectNode e = (ObjectNode) vector.deepCopy();
        e.put("tenantId", tenant);
        e.put("eventId", eventId);
        return e;
    }

    /** The probe rows, outbox rows, and inbox rows of this group's tenants, sorted (handler state, published events, inbox). */
    static List<String> snapshot(String group) throws SQLException {
        List<String> out = new ArrayList<>();
        for (String tenant : TENANTS) {
            try (Connection c = contextDataSource.getConnection()) {
                c.setAutoCommit(false);
                try (PreparedStatement set = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                    set.setString(1, tenant);
                    set.execute();
                }
                read(c, "SELECT 'probe ' || tenant_id || ' ' || event_id FROM configuration.idempotency_probe", out);
                read(c, "SELECT 'outbox ' || id || ' ' || md5(payload::text) FROM configuration.outbox", out);
                try (PreparedStatement ps = c.prepareStatement(
                        "SELECT 'inbox ' || tenant_id || ' ' || event_id FROM configuration.inbox_event WHERE consumer_group = ?")) {
                    ps.setString(1, group);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            out.add(rs.getString(1));
                        }
                    }
                }
                c.commit();
            }
        }
        Collections.sort(out);
        return out;
    }

    static void read(Connection c, String sql, List<String> out) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
    }
}
