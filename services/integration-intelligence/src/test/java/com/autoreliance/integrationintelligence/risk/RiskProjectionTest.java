package com.autoreliance.integrationintelligence.risk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.identity.IdentityGraphProjection;
import com.autoreliance.integrationintelligence.impact.FirmwareChanges;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Score;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 9.9 Testcontainers tests (PostgreSQL) of the dependency.impact.computed handler and the defect history seed, run the way the inbox
 * consumer runs the handler (one transaction, app.tenant_id bound): the score is stored with its model version; integration.risk.scored is
 * written to the outbox, validates against its own contract, carries the labels, the factors with weights, and a non-empty citation list,
 * and is keyed by the changed artifact; a second delivery writes nothing more; the tenant's defect history makes the defect factor
 * available and raises the score; a score without citations is discarded with an audit event; no other risk topic is ever written; tenant
 * B sees none of tenant A's scores or defect history; and the seeder loads only the configured tenants, idempotently, with the Canonical_IDs
 * the graph derives. All data is fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class RiskProjectionTest {

    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Instant AT = Instant.parse("2026-12-23T09:00:00.000Z");

    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    static RiskProjection projection;

    @TempDir
    static Path dir;

    @BeforeAll
    static void start() {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new IntegrationIntelligencePersistence().integrationFlyway(dataSource).migrate();
        projection = new RiskProjection(IntegrationRiskModel::score, () -> AT);
    }

    @AfterAll
    static void stop() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    record Change(UUID tenant, UUID id, UUID artifact, UUID ecu, UUID snapshot) {
    }

    /** A recorded change of a fresh tenant whose impact reaches one ECU (depth 1) and one snapshot (depth 1). */
    static Change change() throws Exception {
        UUID tenant = UUID.randomUUID();
        Change c = new Change(tenant, UUID.randomUUID(), UUID.randomUUID(), IdentityGraphProjection.derivedId(tenant, DependencyGraph.ECU, "FICT-ECU-X"),
                UUID.randomUUID());
        inTenant(tenant, conn -> FirmwareChanges.insert(conn, tenant, new FirmwareChanges.Change(c.id(), c.artifact(), "1.0", "1.1", "gateway",
                AT.minusSeconds(10), null, null, "pending"), false));
        return c;
    }

    static InboundEvent impact(Change c) {
        ImpactAnalyzer.Result result = new ImpactAnalyzer.Result(true, false, 4, List.of(
                new ImpactAnalyzer.Affected(c.ecu(), "ecu", 1, List.of(new ImpactAnalyzer.PathStep(c.artifact(), "installed-on", c.ecu()))),
                new ImpactAnalyzer.Affected(c.snapshot(), "configuration-snapshot", 1,
                        List.of(new ImpactAnalyzer.PathStep(c.snapshot(), "depends-on", c.artifact())))));
        ObjectNode envelope = FirmwareChanges.impactEvent(c.tenant(), c.id(), c.artifact(), result, AT.minusSeconds(5));
        EventValidator.validateOutbound(envelope);
        return new InboundEvent(envelope, UUID.fromString(envelope.get("eventId").asString()), c.tenant(), "dependency.impact.computed", 1,
                RiskProjection.TOPIC, 0, 0L, c.tenant() + ":" + c.artifact(),
                new TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null), Map.of());
    }

    // ------------------------------------------------------------------ scoring and publication

    @Test
    void theScoreIsStoredAndPublishedAsTheContractDefinesIt() throws Exception {
        Change c = change();
        apply(c.tenant(), projection, impact(c));

        List<Row> rows = outbox(c.tenant());
        assertThat(rows).singleElement().satisfies(r -> {
            assertThat(r.topic()).isEqualTo("integration.risk.scored");
            assertThat(r.partitionKey()).isEqualTo(c.tenant() + ":" + c.artifact());
            EventValidator.validateOutbound(r.payload());
            JsonNode p = r.payload().get("payload");
            assertThat(p.get("firmwareChangeId").asString()).isEqualTo(c.id().toString());
            assertThat(p.get("artifactCanonicalId").asString()).isEqualTo(c.artifact().toString());
            assertThat(p.get("estimate").asBoolean()).isTrue();
            assertThat(p.get("requiresHumanReview").asBoolean()).isTrue();
            assertThat(p.get("modelVersion").asString()).isEqualTo(IntegrationRiskModel.MODEL_VERSION);
            assertThat(p.get("score").asDouble()).isBetween(0.0, 100.0);
            assertThat(p.get("confidence").asDouble()).as("no defect history: the defect factor is unavailable").isEqualTo(0.8);
            assertThat(p.get("citations")).isNotEmpty();
            assertThat(p.get("citations").get(0).get("id").asString()).isEqualTo(c.artifact().toString());
            assertThat(p.get("factors")).hasSize(3).allSatisfy(f -> assertThat(f.get("weight").asDouble()).isPositive());
            JsonNode defects = p.get("factors").get(2);
            assertThat(defects.get("available").asBoolean()).isFalse();
            assertThat(defects.has("contribution")).isFalse();
        });
        Map<String, Object> stored = stored(c.tenant(), c.id());
        assertThat(stored.get("model_version")).isEqualTo(IntegrationRiskModel.MODEL_VERSION);
        assertThat(stored.get("artifact_canonical_id")).isEqualTo(c.artifact());
        assertThat(((Number) stored.get("score")).doubleValue()).isEqualTo(rows.get(0).payload().get("payload").get("score").asDouble());
        assertThat(stored.get("id")).isEqualTo(RiskScores.scoreId(c.tenant(), c.id()));
    }

    @Test
    void aSecondDeliveryWritesNothingMore() throws Exception {
        Change c = change();
        InboundEvent e = impact(c);
        apply(c.tenant(), projection, e);
        apply(c.tenant(), projection, e);
        assertThat(outbox(c.tenant())).hasSize(1);
        assertThat(count(c.tenant(), "integration_risk_score")).isEqualTo(1);
    }

    @Test
    void theTenantsDefectHistoryMakesTheFactorAvailableAndRaisesTheScore() throws Exception {
        Change without = change();
        apply(without.tenant(), projection, impact(without));
        double base = outbox(without.tenant()).get(0).payload().get("payload").get("score").asDouble();

        Change with = change();
        Path csv = dir.resolve("defects-" + with.tenant() + ".csv");
        Files.writeString(csv, DefectHistorySeeder.HEADER + "\n" + with.tenant() + ",ecu,FICT-ECU-X,5,FICT-LOG-1\n");
        assertThat(new DefectHistorySeeder(dataSource, csv, Set.of(with.tenant())).seed()).isEqualTo(1);
        apply(with.tenant(), projection, impact(with));
        JsonNode p = outbox(with.tenant()).get(0).payload().get("payload");
        assertThat(p.get("confidence").asDouble()).isEqualTo(1.0);
        JsonNode defects = p.get("factors").get(2);
        assertThat(defects.get("available").asBoolean()).isTrue();
        assertThat(defects.get("contribution").asDouble()).isPositive();
        assertThat(defects.get("supportingIds").get(0).asString()).as("the seeded ECU name maps to the graph's derived ID").isEqualTo(with.ecu().toString());
        assertThat(p.get("score").asDouble()).isGreaterThan(base);
    }

    @Test
    void aScoreWithoutCitationsIsDiscardedAndAudited() throws Exception {
        Change c = change();
        RiskProjection uncited = new RiskProjection(in -> {
            Score s = IntegrationRiskModel.score(in);
            return new Score(s.score(), s.confidence(), s.factors(), List.of(), s.modelVersion());
        }, () -> AT);
        apply(c.tenant(), uncited, impact(c));
        assertThat(count(c.tenant(), "integration_risk_score")).isZero();
        assertThat(outbox(c.tenant())).isEmpty();
        List<JsonNode> audits = audits(c.tenant());
        assertThat(audits).singleElement().satisfies(a -> {
            EventValidator.validateOutbound(a);
            assertThat(a.get("payload").get("action").asString()).isEqualTo(RiskProjection.DISCARDED);
            assertThat(a.get("payload").get("result").asString()).isEqualTo("failure");
            assertThat(a.get("payload").get("resourceId").asString()).isEqualTo(c.id().toString());
        });
    }

    @Test
    void noOtherRiskTopicIsEverWritten() throws Exception {
        Change c = change();
        apply(c.tenant(), projection, impact(c));
        List<String> topics = inTenant(c.tenant(), conn -> {
            List<String> out = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement("SELECT DISTINCT topic FROM " + SCHEMA + ".outbox WHERE topic LIKE '%risk%'")) {
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(rs.getString(1));
                    }
                }
            }
            return out;
        });
        assertThat(topics).containsExactly("integration.risk.scored");
        try (Stream<Path> files = Files.walk(Path.of("src", "main"))) {
            List<Path> offenders = files.filter(Files::isRegularFile).filter(f -> {
                try {
                    String text = Files.readString(f);
                    return text.contains("configuration.risk.scored") || text.contains("release.risk.scored");
                } catch (java.io.IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            }).toList();
            assertThat(offenders).as("integration-intelligence names no other risk topic").isEmpty();
        }
    }

    @Test
    void tenantBSeesNoneOfTenantAsScoresOrDefectHistory() throws Exception {
        Change a = change();
        Path csv = dir.resolve("defects-a-" + a.tenant() + ".csv");
        Files.writeString(csv, DefectHistorySeeder.HEADER + "\n" + a.tenant() + ",ecu,FICT-ECU-X,5,FICT-LOG-1\n");
        new DefectHistorySeeder(dataSource, csv, Set.of(a.tenant())).seed();
        apply(a.tenant(), projection, impact(a));
        UUID b = UUID.randomUUID();
        assertThat(count(b, "integration_risk_score")).isZero();
        assertThat(count(b, "defect_history")).isZero();
        java.util.Optional<Map<UUID, Integer>> seenByB = inTenant(b, conn -> RiskScores.defects(conn, b, List.of(a.ecu())));
        assertThat(seenByB).as("B has no defect history").isEmpty();
    }

    // ------------------------------------------------------------------ the seeder

    @Test
    void theSeederLoadsOnlyTheConfiguredTenantsIdempotently() throws Exception {
        UUID served = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        Path csv = dir.resolve("seed-" + served + ".csv");
        Files.writeString(csv, "# FICTIONAL\n" + DefectHistorySeeder.HEADER + "\n\n" + served + ",ecu,FICT-ECU-S,2,FICT-1\n" + served
                + ",calibration-file,FICT-CAL-S,1,FICT-2\n" + other + ",ecu,FICT-ECU-O,9,FICT-3\n");
        DefectHistorySeeder seeder = new DefectHistorySeeder(dataSource, csv, Set.of(served));
        assertThat(seeder.seed()).isEqualTo(2);
        assertThat(seeder.seed()).as("a second start loads the same rows").isEqualTo(2);
        assertThat(count(served, "defect_history")).isEqualTo(2);
        assertThat(count(other, "defect_history")).as("a tenant that is not configured gets nothing").isZero();
        Map<UUID, Integer> found = inTenant(served, conn -> RiskScores.defects(conn, served,
                List.of(IdentityGraphProjection.derivedId(served, DependencyGraph.CALIBRATION_FILE, "FICT-CAL-S")))).orElseThrow();
        assertThat(found).containsValue(1);
    }

    @Test
    void aMalformedSeedFileNamesTheLine() {
        assertThatThrownBy(() -> DefectHistorySeeder.parse(List.of("tenant,type"))).hasMessageContaining("line 1");
        assertThatThrownBy(() -> DefectHistorySeeder.parse(List.of(DefectHistorySeeder.HEADER, UUID.randomUUID() + ",sensor,X,1,R")))
                .hasMessageContaining("line 2");
        assertThatThrownBy(() -> DefectHistorySeeder.parse(List.of(DefectHistorySeeder.HEADER, UUID.randomUUID() + ",ecu,X,-1,R")))
                .hasMessageContaining("line 2");
    }

    @Test
    void theComposeSeedFileParsesAndIsLabelledFictional() throws Exception {
        Path file = Path.of("").toAbsolutePath().getParent().getParent().resolve("platform/fixtures/defect-history/defect-history.fictional.csv");
        List<String> lines = Files.readAllLines(file);
        assertThat(lines.get(0)).contains("FICTIONAL");
        assertThat(DefectHistorySeeder.parse(lines)).isNotEmpty().allSatisfy(r -> assertThat(r.name()).startsWith("FICT-"));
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

    static void apply(UUID tenant, RiskProjection p, InboundEvent e) throws Exception {
        inTenant(tenant, c -> {
            p.handle(c, e);
            return null;
        });
    }

    record Row(String topic, String partitionKey, JsonNode payload) {
    }

    /** The tenant's outbox rows other than audit events. */
    static List<Row> outbox(UUID tenant) throws Exception {
        return inTenant(tenant, c -> {
            List<Row> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT topic, partition_key, payload::text FROM " + SCHEMA + ".outbox WHERE tenant_id = ? "
                    + "AND event_type <> 'audit.event.recorded' ORDER BY created_at")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(new Row(rs.getString(1), rs.getString(2), JSON.readTree(rs.getString(3))));
                    }
                }
            }
            return out;
        });
    }

    static List<JsonNode> audits(UUID tenant) throws Exception {
        return inTenant(tenant, c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM " + SCHEMA + ".outbox WHERE tenant_id = ? "
                    + "AND event_type = 'audit.event.recorded'")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(JSON.readTree(rs.getString(1)));
                    }
                }
            }
            return out;
        });
    }

    static long count(UUID tenant, String table) throws Exception {
        return inTenant(tenant, c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM " + SCHEMA + "." + table + " WHERE tenant_id = ?")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getLong(1);
                }
            }
        });
    }

    static Map<String, Object> stored(UUID tenant, UUID change) throws Exception {
        return inTenant(tenant, c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT id, model_version, artifact_canonical_id, score FROM " + SCHEMA
                    + ".integration_risk_score WHERE tenant_id = ? AND firmware_change_id = ?")) {
                ps.setObject(1, tenant);
                ps.setObject(2, change);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return Map.of("id", rs.getObject(1, UUID.class), "model_version", rs.getString(2), "artifact_canonical_id",
                            rs.getObject(3, UUID.class), "score", rs.getBigDecimal(4));
                }
            }
        });
    }
}
