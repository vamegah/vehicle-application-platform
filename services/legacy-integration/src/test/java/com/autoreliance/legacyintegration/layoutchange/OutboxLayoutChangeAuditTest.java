package com.autoreliance.legacyintegration.layoutchange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.14: a refusal of the layout-change scaffolding writes exactly one {@code storage.layout-change-refused} event to the context's
 * outbox, valid against the audit-sink AsyncAPI schema, with the tenant as the envelope tenant and the code, operation, and resolution as
 * details. All tenants are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class OutboxLayoutChangeAuditTest {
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
    static List<JsonNode> events(UUID tenant) throws Exception {
        return new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM legacy_integration.outbox WHERE tenant_id = ? "
                    + "AND event_type = 'audit.event.recorded' AND payload->'payload'->>'action' = ?")) {
                ps.setObject(1, tenant);
                ps.setString(2, OutboxLayoutChangeAudit.ACTION);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(JsonMapper.builder().build().readTree(rs.getString(1)));
                    }
                }
            }
            return out;
        });
    }
    @Test
    void aRefusalWritesOneValidAuditEvent() throws Exception {
        UUID tenant = UUID.randomUUID();
        DualWriteStorage port = new RefusingDualWriteStorage(new OutboxLayoutChangeAudit(contextDs, Clock.systemUTC()));
        assertThatThrownBy(() -> port.delete(tenant, BucketRole.TEXT, null, null, tenant + "/text/documents/x/y.txt"))
                .isInstanceOf(LayoutChangeNotSupportedException.class);
        List<JsonNode> events = events(tenant);
        assertThat(events).hasSize(1);
        JsonNode event = events.get(0);
        EventValidator.validateOutbound(event);
        assertThat(event.get("tenantId").asString()).isEqualTo(tenant.toString());
        JsonNode payload = event.get("payload");
        assertThat(payload.get("result").asString()).isEqualTo("denied");
        assertThat(payload.get("resourceId").asString()).isEqualTo(tenant.toString());
        assertThat(payload.get("actor").get("id").asString()).isEqualTo("legacy-integration/layout-change");
        JsonNode d = payload.get("details");
        assertThat(d.get("code").asString()).isEqualTo(LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1);
        assertThat(d.get("operation").asString()).isEqualTo("dual-write delete");
        assertThat(d.get("resolution").asString()).contains("ADR-022");
    }
}
