package com.autoreliance.legacyintegration.connector;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AntiCorruptionLayer;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.3a tests of the Sample_Connector against the FICTIONAL seed source tables of migration V4, through the real runner, ACL, and
 * outbox writer on the bootstrapped PostgreSQL Testcontainer: every seed record of the tenant is delivered on the four ERP and MES topics,
 * each emitted event is valid against its topic's AsyncAPI schema (one validation per topic and more), a second run publishes nothing, a
 * small batch size delivers the same set, the other tenant's records are never read, and the connector needs no credential. The tests use
 * their own connector name per case, so their checkpoints and published state do not interfere, except the published state of a tenant,
 * which each case resets for itself. All data is fictional.
 */
class SampleConnectorTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final String TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    /** Seed records per tenant and topic (V4): 3 materials and 2 vendors, 2 purchase orders, 2 work orders, 2 inspections. */
    static final Map<String, Integer> PER_TOPIC = Map.of("erp.masterdata.changed", 5, "erp.purchaseorder.updated", 2, "mes.workorder.reported", 2,
            "mes.quality.inspection.recorded", 2);
    static HikariDataSource dataSource;
    static ConnectorRunner runner;
    @BeforeAll
    static void setUp() {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(dataSource).migrate();
        runner = new ConnectorRunner(dataSource, new AntiCorruptionLayer(), (tenant, connector) -> {
            throw new AssertionError("the Sample_Connector needs no credential");
        }, new Backoff(Duration.ofMillis(1), Duration.ofMillis(2), 2, d -> { }), Clock.systemUTC());
    }
    @AfterAll
    static void tearDown() {
        dataSource.close();
    }
    /** A sample connector under another name, so each case has its own checkpoint. */
    static Connector sample(String name, Map<String, String> settings) {
        SampleConnector inner = new SampleConnector(dataSource);
        inner.configure(settings);
        return new Connector() {
            @Override
            public String name() {
                return name;
            }
            @Override
            public boolean sourceProvidesVersions() {
                return inner.sourceProvidesVersions();
            }
            @Override
            public boolean needsCredential() {
                return inner.needsCredential();
            }
            @Override
            public void configure(Map<String, String> s) {
                inner.configure(s);
            }
            @Override
            public void testConnection(ConnectorCredential credential) {
                inner.testConnection(credential);
            }
            @Override
            public Batch extract(String tenantId, ConnectorCredential credential, String checkpoint) throws ConnectionFailure {
                return inner.extract(tenantId, credential, checkpoint);
            }
        };
    }
    static void sql(String tenant, String statement) throws SQLException {
        new TenantTransactions(dataSource).inTenant(tenant, c -> {
            try (PreparedStatement ps = c.prepareStatement(statement)) {
                ps.executeUpdate();
            }
            return null;
        });
    }
    static List<JsonNode> sampleEvents(String tenant) throws SQLException {
        return new TenantTransactions(dataSource).inTenant(tenant, c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM " + SCHEMA + ".outbox WHERE event_type <> 'audit.event.recorded' "
                    + "AND (payload->>'sourceSystem') IN ('FICTIONAL-ERP-01', 'FICTIONAL-MES-01') ORDER BY created_at, id");
                    ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(JSON.readTree(rs.getString(1)));
                }
            }
            return out;
        });
    }
    /** Clears the tenant's sample events and published state, so a case starts as if the connector had never run. */
    static void reset(String tenant) throws SQLException {
        sql(tenant, "DELETE FROM " + SCHEMA + ".outbox WHERE (payload->>'sourceSystem') IN ('FICTIONAL-ERP-01', 'FICTIONAL-MES-01')");
        sql(tenant, "DELETE FROM " + SCHEMA + ".source_record_published");
    }
    static Map<String, Integer> byTopic(List<JsonNode> events) {
        Map<String, Integer> counts = new TreeMap<>();
        for (JsonNode e : events) {
            counts.merge(e.get("eventType").asString(), 1, Integer::sum);
        }
        return counts;
    }
    @Test
    void everySeedRecordOfTheTenantIsDeliveredOnTheFourTopicsAsContractValidEvents() throws SQLException {
        reset(TENANT_A);
        RunSummary run = runner.trigger(sample("sample-all", Map.of()), TENANT_A).orElseThrow();
        assertThat(List.of(run.outcome(), run.read(), run.published(), run.rejected())).containsExactly(RunSummary.Outcome.SUCCEEDED, 11L, 11L, 0L);
        List<JsonNode> events = sampleEvents(TENANT_A);
        assertThat(byTopic(events)).isEqualTo(new TreeMap<>(PER_TOPIC));
        for (JsonNode e : events) {
            EventValidator.validateOutbound(e);
            assertThat(e.get("tenantId").asString()).isEqualTo(TENANT_A);
            assertThat(e.has("sourceRecordVersion")).isFalse();
            assertThat(e.toString()).doesNotContain("_B").doesNotContain("FICT-MAT-B").doesNotContain("MATERIAL_NO").doesNotContain("PO_STATUS");
        }
        JsonNode po = events.stream().filter(e -> e.get("naturalKey").asString().equals("FICTIONAL-ERP-01|FICT-PO-A4711")).findFirst().orElseThrow();
        assertThat(po.get("payload").get("status").asString()).isEqualTo("confirmed");
        assertThat(po.get("payload").get("lines").get(0).get("supplierBatch").asString()).isEqualTo("FICT-BATCH-A01");
        assertThat(po.get("payload").get("lines").get(1).has("supplierBatch")).isFalse();
        JsonNode wo = events.stream().filter(e -> e.get("naturalKey").asString().equals("FICTIONAL-MES-01|FICT-PL01|FICT-WO-A9001")).findFirst().orElseThrow();
        assertThat(wo.get("payload").get("installedSoftware")).hasSize(2);
        assertThat(wo.get("payload").get("vin").asString()).isEqualTo("1FXCT00000SEED001");
    }
    @Test
    void aSecondRunRescansTheSourceAndPublishesNothing() throws SQLException {
        reset(TENANT_A);
        Connector c = sample("sample-twice", Map.of());
        runner.trigger(c, TENANT_A).orElseThrow();
        RunSummary second = runner.trigger(c, TENANT_A).orElseThrow();
        assertThat(List.of(second.read(), second.published(), second.unchanged())).containsExactly(11L, 0L, 11L);
        assertThat(sampleEvents(TENANT_A)).hasSize(11);
    }
    @Test
    void aSmallBatchSizeDeliversTheSameRecords() throws SQLException {
        reset(TENANT_A);
        RunSummary run = runner.trigger(sample("sample-small", Map.of("batch-size", "2")), TENANT_A).orElseThrow();
        assertThat(List.of(run.read(), run.published())).containsExactly(11L, 11L);
        assertThat(byTopic(sampleEvents(TENANT_A))).isEqualTo(new TreeMap<>(PER_TOPIC));
        String checkpoint = new TenantTransactions(dataSource).inTenant(TENANT_A, conn -> new CheckpointStore().read(conn, TENANT_A, "sample-small"));
        assertThat(checkpoint).as("a completed pass returns to the start").isEqualTo("0:");
    }
    @Test
    void eachTenantGetsOnlyItsOwnSeedRecords() throws SQLException {
        reset(TENANT_B);
        RunSummary run = runner.trigger(sample("sample-b", Map.of()), TENANT_B).orElseThrow();
        assertThat(run.published()).isEqualTo(11L);
        List<JsonNode> events = sampleEvents(TENANT_B);
        assertThat(events).allSatisfy(e -> {
            assertThat(e.get("tenantId").asString()).isEqualTo(TENANT_B);
            assertThat(e.get("naturalKey").asString()).doesNotContain("-A");
        });
        assertThat(events.stream().map(e -> e.get("naturalKey").asString())).anyMatch(k -> k.contains("FICT-PO-B4711"));
    }
    @Test
    void theSourceSystemNamesComeFromTheSettings() throws Exception {
        SampleConnector c = new SampleConnector(dataSource);
        c.configure(Map.of("erp-source-system", "FICTIONAL-ERP-09", "mes-source-system", "FICTIONAL-MES-09", "batch-size", "50"));
        Connector.Batch first = c.extract(TENANT_A, ConnectorCredential.NONE, null);
        assertThat(first.records()).isNotEmpty().allSatisfy(r -> assertThat(r.sourceSystem()).isEqualTo("FICTIONAL-ERP-09"));
        assertThat(first.records().get(0).columns()).containsKeys("MATERIAL_NO", "PLANT_CD", "CHG_TYPE", "CHG_TS");
        assertThat(c.needsCredential()).isFalse();
        try (Connection conn = dataSource.getConnection()) {
            assertThat(conn.isValid(2)).isTrue();
        }
    }
    @Test
    void theComposeEnvironmentVariablesBindToTheConnectorProperties() {
        org.springframework.core.env.StandardEnvironment env = new org.springframework.core.env.StandardEnvironment();
        Map<String, Object> compose = Map.of("AUTORELIANCE_CONNECTORS_SAMPLE_ENABLED", "true", "AUTORELIANCE_CONNECTORS_TENANTS", TENANT_A + " " + TENANT_B,
                "AUTORELIANCE_CONNECTORS_INITIAL_DELAY", "PT15S", "AUTORELIANCE_CONNECTORS_FIXED_DELAY", "PT1M");
        env.getPropertySources().addFirst(new org.springframework.core.env.SystemEnvironmentPropertySource("compose", compose));
        assertThat(env.getProperty("autoreliance.connectors.sample.enabled")).isEqualTo("true");
        assertThat(env.getProperty("autoreliance.connectors.tenants")).isEqualTo(TENANT_A + " " + TENANT_B);
        assertThat(env.resolvePlaceholders("${autoreliance.connectors.fixed-delay:PT5M} ${autoreliance.connectors.initial-delay:PT1M}")).isEqualTo("PT1M PT15S");
    }
}