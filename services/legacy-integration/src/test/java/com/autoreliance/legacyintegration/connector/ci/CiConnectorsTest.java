package com.autoreliance.legacyintegration.connector.ci;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AntiCorruptionLayer;
import com.autoreliance.legacyintegration.connector.Backoff;
import com.autoreliance.legacyintegration.connector.Connector;
import com.autoreliance.legacyintegration.connector.ConnectorCredential;
import com.autoreliance.legacyintegration.connector.ConnectorRunner;
import com.autoreliance.legacyintegration.connector.RunSummary;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariDataSource;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.3c integration tests of the Azure DevOps and Jenkins connectors with recorded HTTP fixtures (src/test/resources/ci, FICTIONAL
 * responses in the APIs' own shapes, served by the JDK HttpServer keyed by request URI) and the real runner, ACL, TestResultPublisher,
 * identity projection, and outbox writer on the bootstrapped PostgreSQL Testcontainer. Checked: every emitted test.result.recorded is valid
 * against its AsyncAPI schema and names the artifact from the projection; outcomes, times, durations, commit, and build map per CI system; a
 * build without the artifact variables is rejected; a result whose artifact is unknown waits and is published once the projection has it,
 * or expires; a re-run publishes nothing; changed content gets the next occurrenceVersion; the token is sent as basic authentication and
 * never logged or stored; an http base URL is refused without allow-http; and the connectors exist only when enabled. All data is fictional.
 */
class CiConnectorsTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final String TENANT = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String TOKEN = "FICT-TOKEN-" + UUID.randomUUID();
    static HikariDataSource dataSource;
    static HttpServer server;
    static final List<String> authorizations = Collections.synchronizedList(new ArrayList<>());
    static String baseUrl;
    @BeforeAll
    static void start() throws Exception {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(dataSource).migrate();
        Map<String, JsonNode> recorded = new java.util.HashMap<>();
        for (String system : List.of("azure-devops", "jenkins")) {
            try (InputStream in = CiConnectorsTest.class.getResourceAsStream("/ci/" + system + ".json")) {
                JSON.readTree(in).properties().forEach(e -> recorded.put(e.getKey(), e.getValue()));
            }
        }
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            authorizations.add(exchange.getRequestHeaders().getFirst("Authorization"));
            JsonNode body = recorded.get(exchange.getRequestURI().toString());
            byte[] bytes = (body == null ? "{\"message\":\"not found\"}" : body.toString()).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(body == null ? 404 : 200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }
    @AfterAll
    static void stop() {
        server.stop(0);
        dataSource.close();
    }
    @BeforeEach
    void clean() throws SQLException {
        authorizations.clear();
        for (String sql : List.of("DELETE FROM " + SCHEMA + ".outbox WHERE event_type = 'test.result.recorded'", "DELETE FROM " + SCHEMA + ".test_result_published",
                "DELETE FROM " + SCHEMA + ".test_result_pending", "DELETE FROM " + SCHEMA + ".connector_checkpoint WHERE connector_name IN ('azure-devops', 'jenkins')",
                "DELETE FROM " + SCHEMA + ".identity_software_artifact WHERE ecu LIKE 'FICT-ECU-ADO%' OR ecu LIKE 'FICT-ECU-JEN%'")) {
            new TenantTransactions(dataSource).inTenant(TENANT, c -> {
                try (PreparedStatement ps = c.prepareStatement(sql)) {
                    ps.executeUpdate();
                }
                return null;
            });
        }
    }
    static ConnectorRunner runner(Duration pendingMaxAge) {
        return new ConnectorRunner(dataSource, new AntiCorruptionLayer(), (tenant, connector) -> new ConnectorCredential(Map.of("baseUrl", baseUrl,
                "user", "fictional-ci-user", "token", TOKEN)), new Backoff(Duration.ofMillis(1), Duration.ofMillis(2), 2, d -> { }), Clock.systemUTC())
                .withPendingMaxAge(pendingMaxAge);
    }
    static UUID project(String ecu, String firmware, String calibration) throws SQLException {
        UUID id = UUID.randomUUID();
        new TenantTransactions(dataSource).inTenant(TENANT, c -> {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".identity_software_artifact (tenant_id, canonical_id, ecu, "
                    + "firmware_version, calibration_id, entity_version) VALUES (?::uuid, ?, ?, ?, ?, 1)")) {
                ps.setString(1, TENANT);
                ps.setObject(2, id);
                ps.setString(3, ecu);
                ps.setString(4, firmware);
                ps.setString(5, calibration);
                ps.executeUpdate();
            }
            return null;
        });
        return id;
    }
    static List<JsonNode> events() throws SQLException {
        return new TenantTransactions(dataSource).inTenant(TENANT, c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM " + SCHEMA + ".outbox WHERE event_type = 'test.result.recorded' "
                    + "ORDER BY created_at, id"); ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(JSON.readTree(rs.getString(1)));
                }
            }
            return out;
        });
    }
    static long pending() throws SQLException {
        return new TenantTransactions(dataSource).inTenant(TENANT, c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM " + SCHEMA + ".test_result_pending"); ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        });
    }
    static Connector azure() {
        AzureDevOpsConnector c = new AzureDevOpsConnector();
        c.configure(Map.of("allow-http", "true", "environment", "hil"));
        return c;
    }
    static Connector jenkins() {
        JenkinsConnector c = new JenkinsConnector();
        c.configure(Map.of("allow-http", "true", "job", "fict-firmware"));
        return c;
    }
    static JsonNode byCase(List<JsonNode> events, String testCaseId) {
        return events.stream().filter(e -> e.get("payload").get("testCaseId").asString().equals(testCaseId)).findFirst().orElseThrow();
    }
    // ------------------------------------------------------------------------------------------------ Azure DevOps
    @Test
    void azureDevOpsResultsArePublishedAsContractValidEventsThatNameTheProjectedArtifact() throws Exception {
        UUID artifact = project("FICT-ECU-ADO", "4.2.0", "FICT-CAL-ADO-1");
        RunSummary run = runner(Duration.ofHours(24)).trigger(azure(), TENANT).orElseThrow();
        assertThat(List.of(run.outcome(), run.read(), run.published(), run.rejected(), run.deferred()))
                .containsExactly(RunSummary.Outcome.PARTIAL, 4L, 2L, 1L, 1L);
        List<JsonNode> events = events();
        assertThat(events).hasSize(2);
        for (JsonNode e : events) {
            EventValidator.validateOutbound(e);
            JsonNode p = e.get("payload");
            assertThat(List.of(p.get("ciSystem").asString(), p.get("environment").asString(), p.get("softwareArtifactCanonicalId").asString(),
                    p.get("coveredEntityCanonicalIds").get(0).asString(), p.get("occurrenceVersion").asInt(), p.get("testRunId").asString()))
                    .containsExactly("azure-devops", "hil", artifact.toString(), artifact.toString(), 1, "9001");
            assertThat(p.get("commitId").asString()).isEqualTo("fict0000000000000000000000000000000000a1");
            assertThat(p.get("firmwareBuildId").asString()).isEqualTo("FICT.2026.11.1");
        }
        JsonNode passed = byCase(events, "Fict.Bcm.DoorLock.LocksAtSpeed").get("payload");
        assertThat(List.of(passed.get("result").asString(), passed.get("startedAt").asString(), passed.get("finishedAt").asString(),
                passed.get("durationMs").asLong())).containsExactly("passed", "2026-11-10T10:00:00.500Z", "2026-11-10T10:00:02.250Z", 1750L);
        assertThat(byCase(events, "Fict.Bcm.DoorLock.UnlocksOnCrash").get("payload").get("result").asString()).isEqualTo("failed");
        assertThat(authorizations).isNotEmpty().allSatisfy(a -> assertThat(a)
                .isEqualTo("Basic " + Base64.getEncoder().encodeToString((":" + TOKEN).getBytes(StandardCharsets.UTF_8))));
        assertThat(events.toString()).doesNotContain(TOKEN).doesNotContain("errorMessage").doesNotContain("FICTIONAL assertion");
    }
    @Test
    void aResultWaitsForItsArtifactAndIsPublishedOnceTheProjectionHasIt() throws Exception {
        project("FICT-ECU-ADO", "4.2.0", "FICT-CAL-ADO-1");
        ConnectorRunner r = runner(Duration.ofHours(24));
        r.trigger(azure(), TENANT).orElseThrow();
        assertThat(pending()).isEqualTo(1);
        UUID later = project("FICT-ECU-ADO-NEW", "5.0.0", "FICT-CAL-ADO-9");
        RunSummary second = r.trigger(azure(), TENANT).orElseThrow();
        assertThat(List.of(second.published(), second.read(), second.deferred())).as("the held result, not a re-read").containsExactly(1L, 0L, 0L);
        assertThat(pending()).isZero();
        JsonNode e = byCase(events(), "Fict.Gw.Routing.Extended");
        EventValidator.validateOutbound(e);
        assertThat(List.of(e.get("payload").get("result").asString(), e.get("payload").get("softwareArtifactCanonicalId").asString()))
                .containsExactly("skipped", later.toString());
    }
    @Test
    void aResultThatWaitsLongerThanTheMaximumAgeExpiresAndIsCounted() throws Exception {
        ConnectorRunner r = runner(Duration.ofMillis(1));
        r.trigger(azure(), TENANT).orElseThrow();
        assertThat(pending()).isEqualTo(3);
        Thread.sleep(20);
        RunSummary second = r.trigger(azure(), TENANT).orElseThrow();
        assertThat(List.of(second.expired(), second.published())).containsExactly(3L, 0L);
        assertThat(pending()).isZero();
    }
    @Test
    void aReRunPublishesNothingAndChangedContentGetsTheNextOccurrenceVersion() throws Exception {
        project("FICT-ECU-ADO", "4.2.0", "FICT-CAL-ADO-1");
        ConnectorRunner r = runner(Duration.ofHours(24));
        r.trigger(azure(), TENANT).orElseThrow();
        new TenantTransactions(dataSource).inTenant(TENANT, c -> {
            try (PreparedStatement ps = c.prepareStatement("DELETE FROM " + SCHEMA + ".connector_checkpoint WHERE connector_name = 'azure-devops'")) {
                ps.executeUpdate();
            }
            return null;
        });
        RunSummary again = r.trigger(azure(), TENANT).orElseThrow();
        assertThat(List.of(again.published(), again.unchanged())).as("re-read from the start: the same content").containsExactly(0L, 2L);
        com.autoreliance.legacyintegration.acl.AclMapper.Mapped mapped = new AntiCorruptionLayer().translate(
                com.autoreliance.legacyintegration.connector.LegacyRecord.of("azure-devops", "ci.azure-devops.test-result", Map.ofEntries(
                        Map.entry("RUN_ID", "9001"), Map.entry("CASE_ID", "Fict.Bcm.DoorLock.UnlocksOnCrash"), Map.entry("OUTCOME", "Passed"),
                        Map.entry("FINISHED", "2026-11-10T10:30:00Z"), Map.entry("ENVIRONMENT", "hil"), Map.entry("ECU", "FICT-ECU-ADO"),
                        Map.entry("FW", "4.2.0"), Map.entry("CAL", "FICT-CAL-ADO-1"))));
        new TenantTransactions(dataSource).inTenant(TENANT, c -> new com.autoreliance.legacyintegration.connector.TestResultPublisher()
                .publish(c, TENANT, "azure-devops", mapped, "2026-11-10T10:31:00.000Z", null));
        List<JsonNode> rerun = events().stream().filter(e -> e.get("payload").get("testCaseId").asString().equals("Fict.Bcm.DoorLock.UnlocksOnCrash")).toList();
        assertThat(rerun).hasSize(2);
        assertThat(rerun.get(0).get("payload").get("testResultId").asString()).isEqualTo(rerun.get(1).get("payload").get("testResultId").asString());
        assertThat(List.of(rerun.get(1).get("payload").get("occurrenceVersion").asInt(), rerun.get(1).get("payload").get("result").asString()))
                .containsExactly(2, "passed");
        assertThat(rerun.get(1).get("eventId").asString()).isNotEqualTo(rerun.get(0).get("eventId").asString());
    }
    // ------------------------------------------------------------------------------------------------ Jenkins
    @Test
    void jenkinsResultsArePublishedAndABuildWithoutAReportOrStillRunningIsSkipped() throws Exception {
        UUID artifact = project("FICT-ECU-JEN", "2.0.1", "FICT-CAL-JEN-1");
        RunSummary run = runner(Duration.ofHours(24)).trigger(jenkins(), TENANT).orElseThrow();
        assertThat(List.of(run.outcome(), run.read(), run.published())).containsExactly(RunSummary.Outcome.SUCCEEDED, 3L, 3L);
        List<JsonNode> events = events();
        for (JsonNode e : events) {
            EventValidator.validateOutbound(e);
            JsonNode p = e.get("payload");
            assertThat(List.of(p.get("ciSystem").asString(), p.get("testRunId").asString(), p.get("softwareArtifactCanonicalId").asString(),
                    p.get("environment").asString(), p.get("startedAt").asString(), p.get("finishedAt").asString()))
                    .containsExactly("jenkins", "fict-firmware#41", artifact.toString(), "ci", "2026-11-16T10:00:00.000Z", "2026-11-16T10:02:00.000Z"); // timestamp 1794823200000 ms, duration 120 s
            assertThat(p.get("commitId").asString()).isEqualTo("fict00000000000000000000000000000000000b1");
        }
        assertThat(byCase(events, "fict.telematics.Uplink.retriesOnLoss").get("payload").get("result").asString()).isEqualTo("failed");
        assertThat(byCase(events, "fict.telematics.Uplink.retriesOnLoss").get("payload").get("durationMs").asLong()).isEqualTo(1500L);
        assertThat(byCase(events, "fict.telematics.Uplink.rotatesKeys").get("payload").get("result").asString()).isEqualTo("skipped");
        String checkpoint = new TenantTransactions(dataSource).inTenant(TENANT, c -> new com.autoreliance.legacyintegration.connector.CheckpointStore()
                .read(c, TENANT, "jenkins"));
        assertThat(checkpoint).as("42 has no report and 43 is still running").isEqualTo("42");
        assertThat(authorizations).contains("Basic " + Base64.getEncoder().encodeToString(("fictional-ci-user:" + TOKEN).getBytes(StandardCharsets.UTF_8)));
    }
    // ------------------------------------------------------------------------------------------------ configuration
    @Test
    void anHttpBaseUrlOrUserInfoIsRefusedAndJenkinsNeedsItsJob() {
        assertThatThrownBy(() -> new CiHttp("http://ci.fictional.example", "", "t", false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CiHttp("https://user:pw@ci.fictional.example", "", "t", false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CiHttp("https://ci.fictional.example?x=1", "", "t", false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CiHttp("https://ci.fictional.example", "", " ", false)).isInstanceOf(IllegalArgumentException.class);
        new CiHttp("https://ci.fictional.example/org/project/", "", "t", false);
        assertThatThrownBy(() -> new JenkinsConnector().configure(Map.of())).isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void theCiConnectorsExistOnlyWhenEnabled() {
        org.springframework.boot.test.context.runner.ApplicationContextRunner contexts = new org.springframework.boot.test.context.runner.ApplicationContextRunner()
                .withBean(LegacyIntegrationPersistence.DATA_SOURCE, javax.sql.DataSource.class,
                        () -> new org.springframework.jdbc.datasource.DelegatingDataSource(dataSource)) // not closed with the test context
                .withUserConfiguration(com.autoreliance.legacyintegration.connector.ConnectorFrameworkConfig.class)
                .withPropertyValues("autoreliance.connectors.initial-delay=PT1H");
        contexts.run(ctx -> {
            assertThat(ctx).doesNotHaveBean(AzureDevOpsConnector.class);
            assertThat(ctx).doesNotHaveBean(JenkinsConnector.class);
        });
        contexts.withPropertyValues("autoreliance.connectors.azure-devops.enabled=true", "autoreliance.connectors.jenkins.enabled=true",
                "autoreliance.connectors.settings.jenkins.job=fict-firmware").run(ctx -> {
                    assertThat(ctx).hasSingleBean(AzureDevOpsConnector.class);
                    assertThat(ctx).hasSingleBean(JenkinsConnector.class);
                });
    }
}
