package com.autoreliance.inbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.inbox.DeadLetterRecords.FailureKind;
import com.autoreliance.inbox.InboxConsumer.Kind;
import com.autoreliance.inbox.InboxConsumer.Outcome;
import com.autoreliance.inbox.InboxConsumer.Settings;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.GenerationMode;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 4.10 property test (jqwik, 100 tries) of Property 31 for events: for any event whose envelope tenant is not one
 * of the consumer's authorized tenants, or whose Kafka key prefix differs from the envelope tenant, the inbox consumer
 * dead-letters it as tenant-mismatch, the handler never runs, and no handler or inbox row is written. Real
 * `configuration` schema migrations on the PostgreSQL image of platform/docker-compose.yml. All data is fictional.
 */
class TenantMismatchEventPropertyTest {

    // Feature: autoreliance-phase1-foundation-release-wedge, Property 31: Tenant mismatch is rejected

    static final String SCHEMA = "configuration";
    static final String TOPIC = "release.risk.scored";
    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final AtomicInteger GROUPS = new AtomicInteger();
    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    static JsonNode vector;

    @BeforeContainer
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA)); Statement s = c.createStatement()) {
            SchemaMigrations.ensure(c, SCHEMA, "services/configuration-assurance/src/main/resources/db/migration/configuration");
            s.execute("CREATE TABLE configuration.mismatch_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL, event_id uuid NOT NULL)");
            s.execute("SELECT platform.enable_tenant_rls('configuration.mismatch_probe')");
        }
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setMaximumPoolSize(2);
        for (JsonNode v : MAPPER.readTree(Files.readString(SchemaMigrations.REPO.resolve("libs/test-vectors/events.json"))).get("validEvents")) {
            if (v.get("event").get("eventType").asString().equals(TOPIC)) {
                vector = v.get("event");
                break;
            }
        }
    }

    @AfterContainer
    static void stop() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    /** An event tenant, the consumer's authorized tenants, and the tenant prefix of the Kafka key. */
    record Case(String eventTenant, Set<String> authorized, String keyTenant) {
    }

    @Provide
    Arbitrary<Case> mismatches() {
        Arbitrary<String> tenants = Arbitraries.create(() -> UUID.randomUUID().toString());
        Arbitrary<Set<String>> others = tenants.set().ofMinSize(0).ofMaxSize(3);
        return Combinators.combine(tenants, others, tenants, Arbitraries.integers().between(0, 2)).as((tenant, otherTenants, other, variant) -> {
            Set<String> authorized = new HashSet<>(otherTenants);
            return switch (variant) {
                case 0 -> new Case(tenant, authorized, tenant); // the event tenant is not authorized
                case 1 -> { // authorized, but the key names another tenant
                    authorized.add(tenant);
                    yield new Case(tenant, authorized, other);
                }
                default -> { // authorized, but the key prefix is not the canonical form of the envelope tenant
                    authorized.add(tenant);
                    yield new Case(tenant, authorized, tenant.toUpperCase());
                }
            };
        });
    }

    @Property(tries = 100, generation = GenerationMode.RANDOMIZED)
    void anEventForAnotherTenantIsDeadLetteredWithNoStateChange(@ForAll("mismatches") Case c) throws Exception {
        String group = "configuration-assurance.mismatch-" + GROUPS.incrementAndGet();
        ObjectNode e = (ObjectNode) vector.deepCopy();
        String eventId = UUID.randomUUID().toString();
        e.put("eventId", eventId);
        e.put("tenantId", c.eventTenant());
        String key = c.keyTenant() + ":" + e.get("payload").get("softwareArtifactCanonicalId").asString();
        AtomicInteger handled = new AtomicInteger();
        MockProducer<String, byte[]> dlt = new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
        Set<UUID> authorized = new HashSet<>();
        c.authorized().forEach(t -> authorized.add(UUID.fromString(t)));
        InboxConsumer consumer = new InboxConsumer(dataSource,
                new Settings(SCHEMA, group, "configuration-assurance", Set.of(TOPIC), 3, Duration.ofMillis(1), Duration.ofSeconds(5)),
                () -> authorized, new MockConsumer<>("earliest"), dlt, (conn, ev) -> {
                    handled.incrementAndGet();
                    try (PreparedStatement ps = conn.prepareStatement("INSERT INTO configuration.mismatch_probe (id, tenant_id, event_id) VALUES (?, ?, ?)")) {
                        ps.setObject(1, UUID.randomUUID());
                        ps.setObject(2, ev.tenantId());
                        ps.setObject(3, ev.eventId());
                        ps.executeUpdate();
                    }
                });

        Outcome outcome = consumer.process(new ConsumerRecord<>(TOPIC, 0, 0, key, MAPPER.writeValueAsBytes(e)));

        assertThat(outcome.kind()).isEqualTo(Kind.DEAD_LETTERED);
        assertThat(outcome.failureKind()).isEqualTo(FailureKind.TENANT_MISMATCH);
        assertThat(handled).as("the handler never ran").hasValue(0);
        assertThat(count(c.eventTenant(), "SELECT count(*) FROM configuration.mismatch_probe WHERE event_id = ?", eventId)).isZero();
        assertThat(count(c.eventTenant(), "SELECT count(*) FROM configuration.inbox_event WHERE event_id = ?", eventId)).isZero();
        assertThat(dlt.history()).singleElement().satisfies(r -> {
            JsonNode record = MAPPER.readTree(r.value());
            assertThat(r.topic()).isEqualTo("dlt." + group);
            assertThat(record.get("failureKind").asString()).isEqualTo("tenant-mismatch");
            assertThat(record.get("originalEventId").asString()).isEqualTo(eventId);
        });
    }

    static long count(String tenant, String sql, String eventId) throws SQLException {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement set = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                set.setString(1, tenant);
                set.execute();
            }
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, UUID.fromString(eventId));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    long n = rs.getLong(1);
                    c.commit();
                    return n;
                }
            }
        }
    }
}
