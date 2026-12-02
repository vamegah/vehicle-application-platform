package com.autoreliance.inbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.inbox.InboxConsumer.Settings;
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
import java.util.function.Function;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.Size;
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
 * Task 4.7 property test (jqwik, 100 tries) over {@link ConvergenceHarness}: the real inbox consumer and the real
 * `integration` schema migrations (V1 to V3 of integration-intelligence) on the PostgreSQL image of
 * platform/docker-compose.yml. Events are `vehicle.identity.resolved` versions of one or two entities; the reference
 * handler applies the contract rule (ignore an event whose entityVersion is not greater than the stored one). Records
 * are handed to {@code InboxConsumer.process} directly, so no broker is involved. All data is fictional.
 */
class ReorderedDeliveryPropertyTest {

    // Feature: autoreliance-phase1-foundation-release-wedge, Property 25: Reordered delivery converges to the same state

    static final String SCHEMA = "integration";
    static final String TOPIC = "vehicle.identity.resolved";
    static final List<String> TENANTS = List.of("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();
    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final AtomicInteger RUNS = new AtomicInteger();

    static BootstrappedPostgres pg;
    static HikariDataSource contextDataSource;
    static JsonNode vector;

    @BeforeContainer
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA)); Statement s = c.createStatement()) {
            for (String file : List.of("V1__baseline.sql", "V2__outbox_relay.sql", "V3__inbox_key.sql")) {
                s.execute(Files.readString(REPO.resolve("services/integration-intelligence/src/main/resources/db/migration/integration/" + file)));
            }
            s.execute("CREATE TABLE integration.convergence_probe (consumer_group text NOT NULL, tenant_id uuid NOT NULL, canonical_id uuid NOT NULL, "
                    + "entity_version integer NOT NULL, attributes jsonb NOT NULL, PRIMARY KEY (consumer_group, tenant_id, canonical_id))");
            s.execute("SELECT platform.enable_tenant_rls('integration.convergence_probe')");
        }
        contextDataSource = new HikariDataSource();
        contextDataSource.setJdbcUrl(pg.jdbcUrl());
        contextDataSource.setUsername(SCHEMA);
        contextDataSource.setPassword(pg.credentialFor(SCHEMA));
        contextDataSource.setMaximumPoolSize(2);
        for (JsonNode v : MAPPER.readTree(Files.readString(REPO.resolve("libs/test-vectors/events.json"))).get("validEvents")) {
            if (v.get("event").get("eventType").asString().equals(TOPIC)
                    && v.get("event").get("payload").get("entityType").asString().equals("vehicle")) {
                vector = v.get("event");
                break;
            }
        }
    }

    @AfterContainer
    static void stop() {
        if (contextDataSource != null) {
            contextDataSource.close();
        }
    }

    /** One entity: its tenant and how many versions occurred. */
    record Entity(int tenant, int versions) {
    }

    @Provide
    Arbitrary<List<Entity>> entities() {
        return Combinators.combine(Arbitraries.integers().between(0, 1), Arbitraries.integers().between(1, 6)).as(Entity::new)
                .list().ofMinSize(1).ofMaxSize(2);
    }

    @Property(tries = 100)
    void anyPermutationWithDuplicatesConvergesToTheInOrderState(@ForAll("entities") List<Entity> entities,
            @ForAll @Size(min = 3, max = 3) List<Long> streamSeeds) throws Exception {
        List<ConsumerRecord<String, byte[]>> inOrder = occurrenceOrder(entities);
        List<List<ConsumerRecord<String, byte[]>>> streams = new ArrayList<>();
        for (long seed : streamSeeds) {
            streams.add(permutedWithDuplicates(inOrder, new Random(seed)));
        }
        AtomicInteger applied = new AtomicInteger();
        var report = ConvergenceHarness.check("integration-intelligence.convergence-" + RUNS.incrementAndGet(), consumers(applied), inOrder, streams,
                ReorderedDeliveryPropertyTest::snapshot);
        assertThat(report.streams()).isEqualTo(3);
        @SuppressWarnings("unchecked")
        List<String> state = (List<String>) report.inOrderState();
        for (int e = 0; e < entities.size(); e++) {
            int last = entities.get(e).versions();
            assertThat(state).as("the in-order state holds the last version of entity " + e)
                    .anyMatch(s -> s.startsWith("entity ") && s.contains(" v" + last + " "));
        }
        assertThat(state.stream().filter(s -> s.startsWith("inbox ")).count()).isEqualTo(inOrder.size());
    }

    @Example
    void theHarnessFailsWhenAHandlerDoesNotConverge() throws Exception {
        List<ConsumerRecord<String, byte[]>> inOrder = occurrenceOrder(List.of(new Entity(0, 2)));
        List<ConsumerRecord<String, byte[]>> reversed = new ArrayList<>(inOrder);
        Collections.reverse(reversed);
        // A last-writer-wins handler without the version guard: the reversed stream ends on version 1.
        Function<String, InboxConsumer> unguarded = group -> consumer(group, (c, e) -> upsert(c, group, e, false));
        assertThatThrownBy(() -> ConvergenceHarness.check("integration-intelligence.unguarded-" + RUNS.incrementAndGet(), unguarded, inOrder,
                List.of(reversed), ReorderedDeliveryPropertyTest::snapshot)).isInstanceOf(AssertionError.class).hasMessageContaining("did not converge");
    }

    // ------------------------------------------------------------------ events and streams

    /** Versions 1..n of each entity, entities interleaved round-robin (any interleaving is an occurrence order). */
    static List<ConsumerRecord<String, byte[]>> occurrenceOrder(List<Entity> entities) {
        List<String> canonicalIds = new ArrayList<>();
        entities.forEach(e -> canonicalIds.add(UUID.randomUUID().toString()));
        List<ConsumerRecord<String, byte[]>> out = new ArrayList<>();
        int max = entities.stream().mapToInt(Entity::versions).max().orElse(0);
        long offset = 0;
        for (int v = 1; v <= max; v++) {
            for (int e = 0; e < entities.size(); e++) {
                if (v <= entities.get(e).versions()) {
                    String tenant = TENANTS.get(entities.get(e).tenant());
                    out.add(new ConsumerRecord<>(TOPIC, 0, offset++, tenant + ":" + canonicalIds.get(e),
                            MAPPER.writeValueAsBytes(event(tenant, canonicalIds.get(e), v))));
                }
            }
        }
        return out;
    }

    static ObjectNode event(String tenant, String canonicalId, int version) {
        ObjectNode e = (ObjectNode) vector.deepCopy();
        e.put("eventId", UUID.randomUUID().toString());
        e.put("tenantId", tenant);
        ObjectNode p = (ObjectNode) e.get("payload");
        p.put("canonicalId", canonicalId);
        p.put("entityVersion", version);
        p.put("change", version == 1 ? "created" : "updated");
        ((ObjectNode) p.get("attributes")).put("trim", "FICTIONAL-TRIM-V" + version);
        return e;
    }

    /** A random permutation of the set with zero to three duplicates of random events injected. */
    static List<ConsumerRecord<String, byte[]>> permutedWithDuplicates(List<ConsumerRecord<String, byte[]>> set, Random random) {
        List<ConsumerRecord<String, byte[]>> out = new ArrayList<>(set);
        int duplicates = random.nextInt(4);
        for (int i = 0; i < duplicates; i++) {
            ConsumerRecord<String, byte[]> r = set.get(random.nextInt(set.size()));
            out.add(new ConsumerRecord<>(r.topic(), r.partition(), r.offset() + 1000 + i, r.key(), r.value()));
        }
        Collections.shuffle(out, random);
        return out;
    }

    // ------------------------------------------------------------------ consumer and reference handler

    static Function<String, InboxConsumer> consumers(AtomicInteger applied) {
        return group -> consumer(group, (c, e) -> {
            if (upsert(c, group, e, true)) {
                applied.incrementAndGet();
            }
        });
    }

    static InboxConsumer consumer(String group, EventHandler handler) {
        Settings settings = new Settings(SCHEMA, group, "integration-intelligence", Set.of(TOPIC), 3, Duration.ofMillis(1), Duration.ofSeconds(5));
        return new InboxConsumer(contextDataSource, settings, () -> Set.of(UUID.fromString(TENANTS.get(0)), UUID.fromString(TENANTS.get(1))),
                new MockConsumer<>("earliest"), new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer()), handler);
    }

    /** The contract rule: write the entity only when the incoming entityVersion is greater than the stored one. */
    static boolean upsert(Connection c, String group, InboundEvent e, boolean versionGuard) throws SQLException {
        JsonNode p = e.envelope().get("payload");
        String sql = "INSERT INTO integration.convergence_probe (consumer_group, tenant_id, canonical_id, entity_version, attributes) "
                + "VALUES (?, ?, ?, ?, ?::jsonb) ON CONFLICT (consumer_group, tenant_id, canonical_id) DO UPDATE "
                + "SET entity_version = EXCLUDED.entity_version, attributes = EXCLUDED.attributes"
                + (versionGuard ? " WHERE integration.convergence_probe.entity_version < EXCLUDED.entity_version" : "");
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, group);
            ps.setObject(2, e.tenantId());
            ps.setObject(3, UUID.fromString(p.get("canonicalId").asString()));
            ps.setInt(4, p.get("entityVersion").asInt());
            ps.setString(5, MAPPER.writeValueAsString(p.get("attributes")));
            return ps.executeUpdate() == 1;
        }
    }

    /** One group's entity rows and processed eventIds, sorted, without the group name. */
    static List<String> snapshot(String group) throws SQLException {
        List<String> out = new ArrayList<>();
        for (String tenant : TENANTS) {
            try (Connection c = contextDataSource.getConnection()) {
                c.setAutoCommit(false);
                try (PreparedStatement set = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                    set.setString(1, tenant);
                    set.execute();
                }
                read(c, "SELECT 'entity ' || tenant_id || ' ' || canonical_id || ' v' || entity_version || ' ' || md5(attributes::text) "
                        + "FROM integration.convergence_probe WHERE consumer_group = ?", group, out);
                read(c, "SELECT 'inbox ' || tenant_id || ' ' || event_id FROM integration.inbox_event WHERE consumer_group = ?", group, out);
                c.commit();
            }
        }
        Collections.sort(out);
        return out;
    }

    static void read(Connection c, String sql, String group, List<String> out) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, group);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(rs.getString(1));
                }
            }
        }
    }
}
