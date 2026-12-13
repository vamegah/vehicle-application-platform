package com.autoreliance.legacyintegration.provision;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.12b: the provisioning record and its audit events over PostgreSQL (V10, the context's outbox). The first record writes one row
 * and one {@code storage.dedicated-provisioned} event, valid against the audit-sink AsyncAPI schema, with the reason, approval reference,
 * approval date, buckets, and claimed operator and no credential; a second record writes nothing; a refusal writes one
 * {@code storage.layout-refused} event whose actor is {@code legacy-integration/storage-provision}. Row-level security hides the row from
 * another tenant. All values are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class JdbcProvisionRecordsTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static HikariDataSource contextDs;
    @BeforeAll
    static void start() {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        contextDs = new HikariDataSource();
        contextDs.setJdbcUrl(pg.jdbcUrl());
        contextDs.setUsername(LegacyIntegrationPersistence.SCHEMA);
        contextDs.setPassword(pg.credentialFor(LegacyIntegrationPersistence.SCHEMA));
        contextDs.setSchema(LegacyIntegrationPersistence.SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(contextDs).migrate();
    }
    @AfterAll
    static void stop() {
        if (contextDs != null) {
            contextDs.close();
        }
    }
    static TenantLayout layout(UUID tenant) {
        return new LayoutResolver("ci", List.of(tenant), t -> new LayoutResolver.Entry(Map.of("storage.layout", "dedicated",
                "storage.layout.reason", "cost-allocation", "storage.layout.approval-ref", "DEC-2026-12-13-fictional-cost",
                "storage.layout.approved-at", "2026-12-13T09:00:00Z"), 3), Clock.systemUTC()).layout(tenant);
    }
    static List<JsonNode> events(UUID tenant, String action) throws Exception {
        return new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM legacy_integration.outbox WHERE tenant_id = ? "
                    + "AND event_type = 'audit.event.recorded' AND payload->'payload'->>'action' = ? ORDER BY created_at")) {
                ps.setObject(1, tenant);
                ps.setString(2, action);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(JSON.readTree(rs.getString(1)));
                    }
                }
            }
            return out;
        });
    }
    @Test
    void theFirstRecordWritesOneRowAndOneValidEventAndASecondWritesNothing() throws Exception {
        UUID tenant = UUID.randomUUID();
        JdbcProvisionRecords records = new JdbcProvisionRecords(contextDs, Clock.systemUTC());
        TenantLayout l = layout(tenant);
        ProvisionRecords.Provisioned p = new ProvisionRecords.Provisioned(l, l.bucket(com.autoreliance.legacyintegration.storage.BucketRole.RAW),
                l.bucket(com.autoreliance.legacyintegration.storage.BucketRole.TEXT), "fictional-operator@example.invalid");
        assertThat(records.recorded(tenant)).isFalse();
        assertThat(records.record(p)).isTrue();
        assertThat(records.recorded(tenant)).isTrue();
        assertThat(records.record(p)).isFalse();
        List<JsonNode> events = events(tenant, "storage.dedicated-provisioned");
        assertThat(events).hasSize(1);
        JsonNode event = events.get(0);
        EventValidator.validateOutbound(event);
        assertThat(event.get("tenantId").asString()).isEqualTo(tenant.toString());
        JsonNode payload = event.get("payload");
        assertThat(payload.get("actor").get("id").asString()).isEqualTo(JdbcProvisionRecords.ACTOR);
        assertThat(payload.get("result").asString()).isEqualTo("success");
        assertThat(payload.get("resourceId").asString()).isEqualTo(tenant.toString());
        JsonNode d = payload.get("details");
        assertThat(List.of(d.get("reason").asString(), d.get("approvalRef").asString(), d.get("approvedAt").asString(), d.get("rawBucket").asString(),
                d.get("textBucket").asString(), d.get("claimedOperator").asString())).containsExactly("cost-allocation", "DEC-2026-12-13-fictional-cost",
                        "2026-12-13T09:00:00Z", "autoreliance-raw-ci-" + tenant, "autoreliance-text-ci-" + tenant, "fictional-operator@example.invalid");
        assertThat(event.toString()).doesNotContain("secret").doesNotContain("accessKey");
        // The row is the tenant's: another tenant does not see it.
        assertThat(new JdbcProvisionRecords(contextDs, Clock.systemUTC()).recorded(UUID.randomUUID())).isFalse();
        String eventId = new TenantTransactions(contextDs).inTenant(UUID.randomUUID().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM legacy_integration.storage_provisioning")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return String.valueOf(rs.getLong(1));
                }
            }
        });
        assertThat(eventId).isEqualTo("0");
    }
    @Test
    void aRefusalWritesOneLayoutRefusedEventWithTheProvisionActor() throws Exception {
        UUID tenant = UUID.randomUUID();
        new JdbcProvisionRecords(contextDs, Clock.systemUTC()).refused(layout(tenant), StorageInitializer.LAYOUT_CHANGE_REQUIRES_MIGRATION,
                StorageInitializer.MIGRATION_MESSAGE);
        List<JsonNode> events = events(tenant, "storage.layout-refused");
        assertThat(events).hasSize(1);
        EventValidator.validateOutbound(events.get(0));
        JsonNode payload = events.get(0).get("payload");
        assertThat(payload.get("actor").get("id").asString()).isEqualTo(JdbcProvisionRecords.ACTOR);
        assertThat(payload.get("result").asString()).isEqualTo("denied");
        assertThat(payload.get("details").get("code").asString()).isEqualTo("LAYOUT_CHANGE_REQUIRES_MIGRATION");
        assertThat(events(tenant, "storage.dedicated-provisioned")).isEmpty();
    }
}
