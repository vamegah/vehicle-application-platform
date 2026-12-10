package com.autoreliance.legacyintegration.connector;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.material;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.purchaseOrder;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.workOrder;
import static org.assertj.core.api.Assertions.assertThat;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AntiCorruptionLayer;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.2a tests of the ConnectorRunner on the bootstrapped PostgreSQL Testcontainer, as the legacy_integration role with the context's
 * own migrations: events reach the outbox only as contract-valid events of the four ERP and MES topics; an unchanged re-extraction
 * publishes nothing and a changed record publishes a new contentHash; an interrupted run resumes from its committed checkpoint;
 * sourceRecordVersion is set only, and then always, when the source provides one; run completion queues the audit event with the counts
 * and outcome; the credential appears in no log line, event, or run row; one run per connector and tenant at a time; and one scheduler
 * tick runs each connector once per tenant. All data is fictional.
 */
class ConnectorRunnerTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final String TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    static final String SECRET = "FICT-SECRET-" + UUID.randomUUID();
    static final String PASSWORD_FIELD = "password";
    static final List<String> SOURCE_TOPICS = List.of("erp.masterdata.changed", "erp.purchaseorder.updated", "mes.workorder.reported",
            "mes.quality.inspection.recorded");
    static HikariDataSource dataSource;
    static ConnectorRunner runner;
    static final List<String> credentialRequests = Collections.synchronizedList(new ArrayList<>());
    static ListAppender<ILoggingEvent> logs;
    @BeforeAll
    static void setUp() {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(dataSource).migrate();
        Clock clock = Clock.fixed(Instant.parse("2026-11-02T09:00:05.123Z"), ZoneOffset.UTC);
        runner = new ConnectorRunner(dataSource, new AntiCorruptionLayer(), (tenant, connector) -> {
            credentialRequests.add(tenant + "|" + connector);
            if (connector.startsWith("no-credential")) {
                throw new ConnectorRunner.CredentialUnavailable("no credential for this connector");
            }
            return new ConnectorCredential(Map.of("username", "fictional-user", PASSWORD_FIELD, SECRET));
        }, new Backoff(Duration.ofMillis(1), Duration.ofMillis(4), 3, d -> { }), clock);
        logs = new ListAppender<>();
        logs.start();
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).addAppender(logs);
    }
    @AfterAll
    static void tearDown() {
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).detachAppender(logs);
        dataSource.close();
    }
    /** A connector that serves batches by checkpoint: null gives the first, and each batch's checkpoint names the next. */
    static final class FakeConnector implements Connector {
        final String name;
        final boolean versions;
        final Map<String, Batch> byCheckpoint;
        final List<String> extractedFrom = Collections.synchronizedList(new ArrayList<>());
        volatile String failFrom;
        volatile CountDownLatch block;
        volatile CountDownLatch entered;
        RunSummary completed;
        FakeConnector(String name, boolean versions, Map<String, Batch> byCheckpoint) {
            this.name = name;
            this.versions = versions;
            this.byCheckpoint = byCheckpoint;
        }
        @Override
        public String name() {
            return name;
        }
        @Override
        public boolean sourceProvidesVersions() {
            return versions;
        }
        @Override
        public void configure(Map<String, String> settings) {
        }
        @Override
        public void testConnection(ConnectorCredential credential) throws ConnectionFailure {
            if (!SECRET.equals(credential.get(PASSWORD_FIELD))) {
                throw new ConnectionFailure("authentication refused");
            }
        }
        @Override
        public Batch extract(String tenantId, ConnectorCredential credential, String checkpoint) throws ConnectionFailure {
            extractedFrom.add(String.valueOf(checkpoint));
            if (entered != null) {
                entered.countDown();
            }
            if (block != null) {
                try {
                    block.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (failFrom != null && failFrom.equals(String.valueOf(checkpoint))) {
                throw new ConnectionFailure("the source did not answer");
            }
            return byCheckpoint.get(String.valueOf(checkpoint));
        }
        @Override
        public void onRunCompleted(RunSummary run) {
            completed = run;
        }
    }
    static Connector.Batch batch(String next, boolean last, LegacyRecord... records) {
        return new Connector.Batch(List.of(records), next, last);
    }
    static String uniqueName(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }
    static <T> T query(String tenant, TenantTransactions.Work<T, RuntimeException> work) {
        try {
            return new TenantTransactions(dataSource).inTenant(tenant, work);
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException(e);
        }
    }
    static List<JsonNode> outbox(String tenant, String where, Object... params) {
        return query(tenant, c -> {
            JdbcTemplate jdbc = new JdbcTemplate(new org.springframework.jdbc.datasource.SingleConnectionDataSource(c, true));
            return jdbc.queryForList("SELECT payload::text FROM " + SCHEMA + ".outbox WHERE " + where + " ORDER BY created_at, id", String.class, params)
                    .stream().map(JSON::readTree).toList();
        });
    }
    static List<JsonNode> sourceEvents(String tenant, String naturalKeyPrefix) {
        return outbox(tenant, "event_type <> 'audit.event.recorded' AND payload->>'naturalKey' LIKE ?", naturalKeyPrefix + "%");
    }
    static JsonNode audit(String tenant, UUID runId) {
        List<JsonNode> found = outbox(tenant, "event_type = 'audit.event.recorded' AND payload->'payload'->>'resourceId' = ?", runId.toString());
        assertThat(found).hasSize(1);
        return found.get(0);
    }
    static RunSummary run(Connector c, String tenant) {
        Optional<RunSummary> s = runner.trigger(c, tenant);
        assertThat(s).isPresent();
        return s.get();
    }
    // ------------------------------------------------------------------------------------------------ publishing
    @Test
    void changedRecordsArePublishedAsContractValidEventsAndAnUnchangedReExtractionPublishesNothing() {
        String tag = uniqueName("T");
        FakeConnector c = new FakeConnector(uniqueName("fake-erp"), false, Map.of("null", batch("1", true, material(tag + "-PN"), purchaseOrder(tag + "-PO"))));
        RunSummary first = run(c, TENANT_A);
        assertThat(List.of(first.outcome(), first.read(), first.published(), first.unchanged(), first.rejected()))
                .containsExactly(RunSummary.Outcome.SUCCEEDED, 2L, 2L, 0L, 0L);
        List<JsonNode> events = new ArrayList<>(sourceEvents(TENANT_A, "FICTIONAL-ERP|part|" + tag));
        events.addAll(sourceEvents(TENANT_A, "FICTIONAL-ERP|" + tag));
        assertThat(events).hasSize(2);
        for (JsonNode e : events) {
            assertThat(SOURCE_TOPICS).contains(e.get("eventType").asString());
            EventValidator.validateOutbound(e);
            assertThat(e.has("sourceRecordVersion")).as("the source provides no version").isFalse();
            assertThat(e.get("extractedAt").asString()).isEqualTo("2026-11-02T09:00:05.123Z");
        }
        RunSummary again = run(new FakeConnector(c.name, false, Map.of("1", batch("2", true, material(tag + "-PN"), purchaseOrder(tag + "-PO")))), TENANT_A);
        assertThat(List.of(again.published(), again.unchanged())).containsExactly(0L, 2L);
        assertThat(sourceEvents(TENANT_A, "FICTIONAL-ERP|part|" + tag)).hasSize(1);
        RunSummary changed = run(new FakeConnector(c.name, false, Map.of("2", batch("3", true, material(tag + "-PN", "MAT_DESC", "Revised")))), TENANT_A);
        assertThat(changed.published()).isEqualTo(1L);
        List<JsonNode> versions = sourceEvents(TENANT_A, "FICTIONAL-ERP|part|" + tag);
        assertThat(versions).hasSize(2);
        assertThat(versions.get(0).get("contentHash").asString()).isNotEqualTo(versions.get(1).get("contentHash").asString());
        assertThat(versions.get(0).get("eventId").asString()).isNotEqualTo(versions.get(1).get("eventId").asString());
        assertThat(versions.get(1).get("payload").get("description").asString()).isEqualTo("Revised");
    }
    @Test
    void aRevertInsideOneBatchPublishesOnlyTheLastVersionAndDoesNotFailTheBatch() {
        // Task 7.4 (found by Property 7): A, B, A of one record in one batch used to give the two A events the same eventId.
        String tag = uniqueName("AB");
        RunSummary s = run(new FakeConnector(uniqueName("fake-revert"), false, Map.of("null", batch("1", true, material(tag, "MAT_DESC", "A"),
                material(tag, "MAT_DESC", "B"), material(tag, "MAT_DESC", "A")))), TENANT_A);
        assertThat(List.of(s.outcome(), s.read(), s.published(), s.unchanged())).containsExactly(RunSummary.Outcome.SUCCEEDED, 3L, 1L, 2L);
        List<JsonNode> events = sourceEvents(TENANT_A, "FICTIONAL-ERP|part|" + tag);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).get("payload").get("description").asString()).isEqualTo("A");
    }
    @Test
    void aRevertAcrossBatchesWithAClockThatDoesNotMoveGetsStrictlyLaterExtractionTimes() {
        String tag = uniqueName("ABA");
        RunSummary s = run(new FakeConnector(uniqueName("fake-revert-batches"), false, Map.of("null", batch("1", false, material(tag, "MAT_DESC", "A")),
                "1", batch("2", false, material(tag, "MAT_DESC", "B")), "2", batch("3", true, material(tag, "MAT_DESC", "A")))), TENANT_A);
        assertThat(List.of(s.outcome(), s.published())).containsExactly(RunSummary.Outcome.SUCCEEDED, 3L);
        List<String> times = sourceEvents(TENANT_A, "FICTIONAL-ERP|part|" + tag).stream().map(e -> e.get("extractedAt").asString()).toList();
        assertThat(times).containsExactly("2026-11-02T09:00:05.123Z", "2026-11-02T09:00:05.124Z", "2026-11-02T09:00:05.125Z");
    }
    @Test
    void anInterruptedRunResumesFromItsLastCommittedCheckpoint() {
        String tag = uniqueName("R");
        FakeConnector c = new FakeConnector(uniqueName("fake-mes"), false, Map.of(
                "null", batch("cp-1", false, workOrder(tag + "-WO1")),
                "cp-1", batch("cp-2", true, workOrder(tag + "-WO2"))));
        c.failFrom = "cp-1";
        RunSummary interrupted = run(c, TENANT_A);
        assertThat(List.of(interrupted.outcome(), interrupted.published())).containsExactly(RunSummary.Outcome.FAILED, 1L);
        assertThat(interrupted.failureReason()).isEqualTo("connection-failed");
        assertThat(c.extractedFrom).containsExactly("null", "cp-1", "cp-1", "cp-1");
        c.failFrom = null;
        c.extractedFrom.clear();
        RunSummary resumed = run(c, TENANT_A);
        assertThat(c.extractedFrom).as("the second run starts at the committed checkpoint").containsExactly("cp-1");
        assertThat(List.of(resumed.outcome(), resumed.published())).containsExactly(RunSummary.Outcome.SUCCEEDED, 1L);
        assertThat(sourceEvents(TENANT_A, "FICTIONAL-MES|PL01|" + tag)).hasSize(2);
        assertThat(audit(TENANT_A, interrupted.runId()).get("payload").get("details").get("failureReason").asString()).isEqualTo("connection-failed");
        // Task 7.6: the run rows carry what the REST contract reports: the failure reason of the failed run, and the resumption of the next.
        assertThat(runRow(interrupted.runId())).containsEntry("failure_reason", "connection-failed").containsEntry("resumed_from_checkpoint", false);
        assertThat(runRow(resumed.runId())).containsEntry("failure_reason", null).containsEntry("resumed_from_checkpoint", true);
    }
    Map<String, Object> runRow(java.util.UUID runId) {
        return query(TENANT_A, conn -> new JdbcTemplate(new org.springframework.jdbc.datasource.SingleConnectionDataSource(conn, true))
                .queryForMap("SELECT failure_reason, resumed_from_checkpoint FROM " + SCHEMA + ".connector_run WHERE id = ?", runId));
    }
    @Test
    void sourceRecordVersionIsSetOnlyAndAlwaysWhenTheSourceProvidesOne() {
        String tag = uniqueName("V");
        LegacyRecord versioned = new LegacyRecord("FICTIONAL-ERP", "erp.material", material(tag + "-A").columns(), 7L);
        LegacyRecord unversioned = material(tag + "-B");
        RunSummary withVersions = run(new FakeConnector(uniqueName("fake-versioned"), true, Map.of("null", batch("1", true, versioned, unversioned))), TENANT_A);
        assertThat(List.of(withVersions.outcome(), withVersions.published(), withVersions.rejected()))
                .containsExactly(RunSummary.Outcome.PARTIAL, 1L, 1L);
        assertThat(sourceEvents(TENANT_A, "FICTIONAL-ERP|part|" + tag + "-A").get(0).get("sourceRecordVersion").asLong()).isEqualTo(7L);
        assertThat(sourceEvents(TENANT_A, "FICTIONAL-ERP|part|" + tag + "-B")).isEmpty();
        LegacyRecord stray = new LegacyRecord("FICTIONAL-ERP", "erp.material", material(tag + "-C").columns(), 3L);
        RunSummary without = run(new FakeConnector(uniqueName("fake-unversioned"), false, Map.of("null", batch("1", true, stray))), TENANT_A);
        assertThat(List.of(without.published(), without.rejected())).containsExactly(0L, 1L);
    }
    @Test
    void aRecordTheContractRefusesIsRejectedAndNotForwarded() {
        String tag = uniqueName("X");
        RunSummary s = run(new FakeConnector(uniqueName("fake-bad-vin"), false, Map.of("null", batch("1", true, workOrder(tag + "-WO", "VIN", "SHORT")))), TENANT_A);
        assertThat(List.of(s.outcome(), s.rejected(), s.published())).containsExactly(RunSummary.Outcome.PARTIAL, 1L, 0L);
        assertThat(sourceEvents(TENANT_A, "FICTIONAL-MES|PL01|" + tag)).isEmpty();
    }
    // ------------------------------------------------------------------------------------------------ audit, credential, concurrency
    @Test
    void runCompletionQueuesTheAuditEventWithTheCountsAndOutcome() {
        String tag = uniqueName("A");
        FakeConnector c = new FakeConnector(uniqueName("fake-audit"), false, Map.of("null", batch("1", true, material(tag + "-1"),
                LegacyRecord.of("FICTIONAL-ERP", "erp.unknown", Map.of("A", "1")))));
        RunSummary s = run(c, TENANT_A);
        JsonNode event = audit(TENANT_A, s.runId());
        EventValidator.validateOutbound(event);
        JsonNode p = event.get("payload");
        assertThat(List.of(p.get("action").asString(), p.get("result").asString(), p.get("sourceContext").asString(), p.get("resourceType").asString(),
                p.get("actor").get("id").asString())).containsExactly("connector-run.completed", "success", "legacy-integration", "connector-run",
                "connector:" + c.name);
        assertThat(p.get("details").get("outcome").asString()).isEqualTo("partial");
        assertThat(List.of(p.get("details").get("read").asString(), p.get("details").get("published").asString(), p.get("details").get("rejected").asString(),
                p.get("details").get("failed").asString())).containsExactly("2", "1", "1", "0");
        assertThat(event.get("tenantId").asString()).isEqualTo(TENANT_A);
        assertThat(c.completed).isEqualTo(s);
        List<Map<String, Object>> row = query(TENANT_A, conn ->
                new JdbcTemplate(new org.springframework.jdbc.datasource.SingleConnectionDataSource(conn, true))
                        .queryForList("SELECT outcome, record_counts::text AS counts, finished_at FROM " + SCHEMA + ".connector_run WHERE id = ?", s.runId()));
        assertThat(row.get(0).get("outcome")).isEqualTo("partial");
        assertThat(JSON.readTree((String) row.get(0).get("counts")).get("published").asLong()).isEqualTo(1L);
        assertThat(row.get(0).get("finished_at")).isNotNull();
    }
    @Test
    void aMissingCredentialFailsTheRunClosedAndIsAudited() {
        RunSummary s = run(new FakeConnector(uniqueName("no-credential"), false, Map.of()), TENANT_B);
        assertThat(List.of(s.outcome(), s.failureReason())).containsExactly(RunSummary.Outcome.FAILED, "credential-unavailable");
        JsonNode p = audit(TENANT_B, s.runId()).get("payload");
        assertThat(List.of(p.get("result").asString(), p.get("details").get("failed").asString())).containsExactly("failure", "1");
    }
    @Test
    void theCredentialAppearsInNoLogLineEventOrRunRow() {
        String tag = uniqueName("S");
        FakeConnector ok = new FakeConnector(uniqueName("fake-secret"), false, Map.of("null", batch("1", true, material(tag))));
        run(ok, TENANT_A);
        FakeConnector failing = new FakeConnector(uniqueName("fake-secret"), false, Map.of());
        failing.failFrom = "null";
        run(failing, TENANT_A);
        assertThat(credentialRequests).contains(TENANT_A + "|" + ok.name, TENANT_A + "|" + failing.name);
        for (ILoggingEvent line : List.copyOf(logs.list)) {
            assertThat(line.getFormattedMessage()).doesNotContain(SECRET).doesNotContain("fictional-user");
        }
        List<String> rows = query(TENANT_A, conn ->
                new JdbcTemplate(new org.springframework.jdbc.datasource.SingleConnectionDataSource(conn, true)).queryForList(
                        "SELECT payload::text FROM " + SCHEMA + ".outbox UNION ALL SELECT record_counts::text FROM " + SCHEMA + ".connector_run "
                                + "UNION ALL SELECT checkpoint_value FROM " + SCHEMA + ".connector_checkpoint", String.class));
        assertThat(rows).isNotEmpty().allSatisfy(r -> assertThat(r).doesNotContain(SECRET));
        assertThat(new ConnectorCredential(Map.of(PASSWORD_FIELD, SECRET)).toString()).doesNotContain(SECRET);
    }
    @Test
    void aSecondTriggerWhileARunIsGoingIsSkipped() throws Exception {
        FakeConnector c = new FakeConnector(uniqueName("fake-slow"), false, Map.of("null", batch("1", true)));
        CountDownLatch release = new CountDownLatch(1);
        c.block = release;
        c.entered = new CountDownLatch(1);
        CompletableFuture<Optional<RunSummary>> first = CompletableFuture.supplyAsync(() -> runner.trigger(c, TENANT_A));
        assertThat(c.entered.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(runner.trigger(c, TENANT_A)).isEmpty();
        c.block = null; // the first run stays blocked on its latch; a run for another tenant does not wait
        assertThat(runner.trigger(c, TENANT_B)).as("another tenant is another run").isPresent();
        release.countDown();
        assertThat(first.get(10, TimeUnit.SECONDS)).isPresent();
    }
    // ------------------------------------------------------------------------------------------------ scheduler
    @Test
    void oneTickRunsEachConnectorOnceForEachConfiguredTenant() {
        FakeConnector one = new FakeConnector(uniqueName("fake-tick"), false, Map.of("null", batch("1", true), "1", batch("2", true)));
        FakeConnector two = new FakeConnector(uniqueName("fake-tick"), false, Map.of("null", batch("1", true), "1", batch("2", true)));
        credentialRequests.clear();
        new ConnectorScheduler(runner, List.of(one, two), List.of(TENANT_A, TENANT_B)).tick();
        assertThat(credentialRequests).containsExactly(TENANT_A + "|" + one.name, TENANT_B + "|" + one.name, TENANT_A + "|" + two.name,
                TENANT_B + "|" + two.name);
        assertThat(one.extractedFrom).hasSize(2);
    }
    @Test
    void theOnlySchedulerUsesAreTheConnectorTickTheOutboxRelayAndDocumentDiscoveryAndNoDistributedLockLibraryExists() throws Exception {
        Path service = Path.of("").toAbsolutePath();
        List<Path> sources;
        try (Stream<Path> files = Files.walk(service.resolve("src/main"))) {
            sources = files.filter(Files::isRegularFile).toList();
        }
        long scheduled = 0;
        for (Path f : sources) {
            String text = Files.readString(f).toLowerCase();
            scheduled += text.split("@scheduled\\(", -1).length - 1;
            assertThat(text).as(f.toString()).doesNotContain("net.javacrumbs.shedlock").doesNotContain("org.quartz").doesNotContain("@schedulerlock");
        }
        assertThat(scheduled).as("ConnectorScheduler.tick, OutboxRelayJob.publish, DocumentDiscoveryJob.tick (task 7.5a), and ReaperJob.tick (task 7.8)").isEqualTo(4);
        String pom = Files.readString(service.resolve("pom.xml")).toLowerCase();
        assertThat(pom).doesNotContain("shedlock").doesNotContain("quartz").doesNotContain("redbeat");
    }
}
