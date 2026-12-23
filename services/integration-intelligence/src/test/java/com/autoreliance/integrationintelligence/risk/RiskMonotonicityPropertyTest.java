package com.autoreliance.integrationintelligence.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.impact.FirmwareChanges;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 9.10 property test (jqwik, 100 tries), Property 12: the integration risk score is monotonic in the affected set (Req 6.3). The real
 * 9.9 handler {@link RiskProjection} runs on the PostgreSQL Testcontainer (the image of platform/docker-compose.yml), the way the inbox
 * consumer runs it, and the scores are read from the published {@code integration.risk.scored} events in the outbox.
 *
 * <p>A generated scenario is one tenant, one changed artifact, a fixed defect history (absent in some tries, so the defect factor is
 * unavailable there), and two affected-entity sets B and A with A a superset of B (B may be empty; A may equal B). The tenant records two
 * firmware changes of the artifact and receives one dependency.impact.computed event for each, with A and B as the affected entities, in a
 * random order. All other factors are equal: same artifact, same tenant, same defect history. The property: the score published for A is
 * greater than or equal to the score published for B, and their confidences are equal (the same factors are available). A non-vacuity
 * example checks that strict increases, equal sets, and both defect-history states are generated. All data is fictional; each try uses a
 * fresh tenant.
 */
class RiskMonotonicityPropertyTest {
    // Feature: autoreliance-phase1-foundation-release-wedge, Property 12: Integration risk score is monotonic in the affected set

    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Instant AT = Instant.parse("2026-12-23T12:00:00.000Z");
    static final List<String> TYPES = List.of("ecu", "firmware-version", "calibration-file", "sensor", "cloud-service", "configuration-snapshot");

    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    static RiskProjection projection;

    @BeforeContainer
    static void start() {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        dataSource.setMaximumPoolSize(3);
        new IntegrationIntelligencePersistence().integrationFlyway(dataSource).migrate();
        projection = new RiskProjection(IntegrationRiskModel::score, () -> AT);
    }

    @AfterContainer
    static void stop() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    // ------------------------------------------------------------------ the property

    @Property(tries = 100)
    void aSupersetOfAffectedEntitiesScoresHigherOrEqual(@ForAll long seed) throws Exception {
        Scenario s = Scenario.generate(new Random(seed));
        UUID tenant = UUID.randomUUID();
        if (s.defects() != null) {
            seedDefects(tenant, s.defects());
        }
        UUID changeA = record(tenant, s.artifact());
        UUID changeB = record(tenant, s.artifact());
        List<Runnable> deliveries = new ArrayList<>(List.of(() -> deliver(tenant, changeA, s.artifact(), s.superset()),
                () -> deliver(tenant, changeB, s.artifact(), s.subset())));
        Collections.shuffle(deliveries, new Random(seed ^ 0x9E3779B97F4A7C15L));
        deliveries.forEach(Runnable::run);

        JsonNode a = published(tenant, changeA);
        JsonNode b = published(tenant, changeB);
        assertThat(a.get("score").asDouble()).as("%s: superset %s, subset %s", s, a, b).isGreaterThanOrEqualTo(b.get("score").asDouble());
        assertThat(a.get("confidence").asDouble()).as("the same factors are available for both").isEqualTo(b.get("confidence").asDouble());
        if (s.superset().size() == s.subset().size()) {
            assertThat(a.get("score").asDouble()).as("equal sets score equally").isEqualTo(b.get("score").asDouble());
        }
    }

    /** The generator produces strict supersets, equal sets, and tries with and without a defect history. */
    @Example
    void theGeneratorCoversStrictSupersetsEqualSetsAndBothDefectStates() throws Exception {
        boolean strict = false;
        boolean equal = false;
        boolean withHistory = false;
        boolean withoutHistory = false;
        boolean higher = false;
        for (long seed = 0; seed < 300 && !(strict && equal && withHistory && withoutHistory && higher); seed++) {
            Scenario s = Scenario.generate(new Random(seed));
            strict |= s.superset().size() > s.subset().size();
            equal |= s.superset().size() == s.subset().size();
            withHistory |= s.defects() != null;
            withoutHistory |= s.defects() == null;
            if (!higher && s.superset().size() > s.subset().size()) {
                higher = IntegrationRiskModel.score(s.input(s.superset())).score() > IntegrationRiskModel.score(s.input(s.subset())).score();
            }
        }
        assertThat(strict).isTrue();
        assertThat(equal).isTrue();
        assertThat(withHistory).isTrue();
        assertThat(withoutHistory).isTrue();
        assertThat(higher).as("some strict superset scores strictly higher").isTrue();
    }

    // ------------------------------------------------------------------ scenario

    /** {@code defects} is null when the tenant has no defect history. */
    record Scenario(UUID artifact, List<ImpactAnalyzer.Affected> subset, List<ImpactAnalyzer.Affected> superset, Map<UUID, Integer> defects) {

        static Scenario generate(Random r) {
            UUID artifact = new UUID(r.nextLong(), r.nextLong());
            List<ImpactAnalyzer.Affected> superset = new ArrayList<>();
            int n = r.nextInt(80);
            for (int i = 0; i < n; i++) {
                UUID id = new UUID(r.nextLong(), r.nextLong());
                int depth = 1 + r.nextInt(4);
                superset.add(new ImpactAnalyzer.Affected(id, TYPES.get(r.nextInt(TYPES.size())), depth,
                        List.of(new ImpactAnalyzer.PathStep(artifact, "installed-on", id))));
            }
            List<ImpactAnalyzer.Affected> subset = new ArrayList<>();
            boolean equal = r.nextInt(8) == 0;
            for (ImpactAnalyzer.Affected a : superset) {
                if (equal || r.nextBoolean()) {
                    subset.add(a);
                }
            }
            Map<UUID, Integer> defects = null;
            if (r.nextBoolean()) {
                defects = new java.util.LinkedHashMap<>();
                if (r.nextBoolean()) {
                    defects.put(artifact, r.nextInt(5));
                }
                for (ImpactAnalyzer.Affected a : superset) {
                    if (r.nextInt(3) == 0) {
                        defects.put(a.canonicalId(), r.nextInt(10));
                    }
                }
                defects.put(new UUID(r.nextLong(), r.nextLong()), 1 + r.nextInt(3));
            }
            return new Scenario(artifact, List.copyOf(subset), List.copyOf(superset), defects);
        }

        IntegrationRiskModel.Input input(List<ImpactAnalyzer.Affected> affected) {
            return new IntegrationRiskModel.Input(artifact, affected.stream()
                    .map(a -> new IntegrationRiskModel.Affected(a.canonicalId(), a.entityType(), a.depth())).toList(),
                    defects == null ? java.util.Optional.empty() : java.util.Optional.of(defects));
        }

        @Override
        public String toString() {
            return "Scenario[subset=" + subset.size() + ", superset=" + superset.size() + ", defects=" + (defects == null ? "none" : defects.size()) + "]";
        }
    }

    // ------------------------------------------------------------------ helpers

    @FunctionalInterface
    interface Work<T> {
        T run(Connection c) throws Exception;
    }

    static <T> T inTenant(UUID tenant, Work<T> work) throws Exception {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                ps.setString(1, tenant.toString());
                ps.executeQuery().close();
            }
            T out = work.run(c);
            c.commit();
            return out;
        }
    }

    /** The defect history rows of the tenant (a row with zero defects keeps the history present). */
    static void seedDefects(UUID tenant, Map<UUID, Integer> defects) throws Exception {
        inTenant(tenant, c -> {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".defect_history (tenant_id, canonical_id, entity_type, defect_count, "
                    + "source_ref) VALUES (?, ?, 'ecu', ?, 'FICT-PROPERTY')")) {
                for (Map.Entry<UUID, Integer> e : defects.entrySet()) {
                    ps.setObject(1, tenant);
                    ps.setObject(2, e.getKey());
                    ps.setInt(3, e.getValue());
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            return null;
        });
    }

    static UUID record(UUID tenant, UUID artifact) throws Exception {
        UUID id = UUID.randomUUID();
        inTenant(tenant, c -> FirmwareChanges.insert(c, tenant, new FirmwareChanges.Change(id, artifact, "1.0", "1.1", "gateway", AT.minusSeconds(10),
                null, null, "pending"), false));
        return id;
    }

    static void deliver(UUID tenant, UUID change, UUID artifact, List<ImpactAnalyzer.Affected> affected) {
        ObjectNode envelope = FirmwareChanges.impactEvent(tenant, change, artifact, new ImpactAnalyzer.Result(true, false, 4, affected), AT.minusSeconds(5));
        EventValidator.validateOutbound(envelope);
        InboundEvent event = new InboundEvent(envelope, UUID.fromString(envelope.get("eventId").asString()), tenant, "dependency.impact.computed", 1,
                RiskProjection.TOPIC, 0, 0L, tenant + ":" + artifact, new TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null),
                Map.of());
        try {
            inTenant(tenant, c -> {
                projection.handle(c, event);
                return null;
            });
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** The payload of the integration.risk.scored event published for the change. */
    static JsonNode published(UUID tenant, UUID change) throws Exception {
        return inTenant(tenant, c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM " + SCHEMA + ".outbox WHERE tenant_id = ? "
                    + "AND topic = 'integration.risk.scored' AND payload -> 'payload' ->> 'firmwareChangeId' = ?")) {
                ps.setObject(1, tenant);
                ps.setString(2, change.toString());
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).as("an event was published for %s", change).isTrue();
                    JsonNode event = JSON.readTree(rs.getString(1));
                    EventValidator.validateOutbound(event);
                    assertThat(rs.next()).as("exactly one event for %s", change).isFalse();
                    return event.get("payload");
                }
            }
        });
    }
}
