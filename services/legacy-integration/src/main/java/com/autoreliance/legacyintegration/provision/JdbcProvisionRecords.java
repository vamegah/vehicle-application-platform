package com.autoreliance.legacyintegration.provision;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import com.autoreliance.legacyintegration.storageconfig.OutboxLayoutAudit;
import com.autoreliance.outbox.OutboxWriter;
import java.security.SecureRandom;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.UUID;
import javax.sql.DataSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@link ProvisionRecords} over {@code legacy_integration.storage_provisioning} (V10) and the context's outbox (task 7.12b). The record and
 * its {@code audit.event.recorded} event ({@code storage.dedicated-provisioned}, result {@code success}) commit together in a tenant
 * transaction, so the event is emitted once per first provisioning and never on a re-run. The event's tenant and resource are the
 * tenant; its details are the reason, the approval reference, the approval date, the two bucket names, and the operator as the command
 * was given it ({@code claimedOperator}: the command has no verified identity). A refusal is {@code storage.layout-refused} through
 * {@link OutboxLayoutAudit} with the actor {@code legacy-integration/storage-provision}. No credential is written here.
 */
public final class JdbcProvisionRecords implements ProvisionRecords {
    public static final String ACTOR = "legacy-integration/storage-provision";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    private final TenantTransactions tx;
    private final OutboxWriter outbox = new OutboxWriter(SCHEMA);
    private final OutboxLayoutAudit refusals;
    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    public JdbcProvisionRecords(DataSource dataSource, Clock clock) {
        this.tx = new TenantTransactions(dataSource);
        this.refusals = new OutboxLayoutAudit(dataSource, clock, ACTOR);
        this.clock = clock;
    }
    @Override
    public boolean recorded(UUID tenantId) {
        try {
            return tx.inTenant(tenantId.toString(), c -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT 1 FROM " + SCHEMA + ".storage_provisioning WHERE tenant_id = ?")) {
                    ps.setObject(1, tenantId);
                    try (ResultSet rs = ps.executeQuery()) {
                        return rs.next();
                    }
                }
            });
        } catch (SQLException e) {
            throw new IllegalStateException("storage-provision: the provisioning record of tenant " + tenantId + " could not be read", e);
        }
    }
    @Override
    public boolean record(Provisioned p) {
        TenantLayout layout = p.layout();
        UUID eventId = UUID.randomUUID();
        String now = RFC3339_MILLIS.format(clock.instant());
        TraceContext trace = newTrace();
        ObjectNode details = JSON.createObjectNode();
        details.put("reason", layout.reason());
        details.put("approvalRef", layout.approvalRef());
        details.put("approvedAt", layout.approvedAt());
        details.put("rawBucket", p.rawBucket());
        details.put("textBucket", p.textBucket());
        details.put("claimedOperator", p.operator());
        ObjectNode payload = JSON.createObjectNode();
        payload.put("sourceContext", "legacy-integration");
        payload.putObject("actor").put("type", "service").put("id", ACTOR);
        payload.put("action", "storage.dedicated-provisioned");
        payload.put("resourceType", "storage-layout");
        payload.put("resourceId", layout.tenantId().toString());
        payload.put("result", "success");
        payload.put("occurredAt", now);
        payload.put("traceId", trace.traceparent().substring(3, 35));
        payload.set("details", details);
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", eventId.toString());
        event.put("eventType", "audit.event.recorded");
        event.put("version", 1);
        event.put("tenantId", layout.tenantId().toString());
        event.put("occurredAt", now);
        event.set("payload", payload);
        try {
            return tx.inTenant(layout.tenantId().toString(), c -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + SCHEMA + ".storage_provisioning (tenant_id, approval_ref, reason, "
                        + "raw_bucket, text_bucket, operator, audit_event_id) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (tenant_id) DO NOTHING")) {
                    ps.setObject(1, layout.tenantId());
                    ps.setString(2, layout.approvalRef());
                    ps.setString(3, layout.reason());
                    ps.setString(4, p.rawBucket());
                    ps.setString(5, p.textBucket());
                    ps.setString(6, p.operator());
                    ps.setObject(7, eventId);
                    if (ps.executeUpdate() == 0) {
                        return false;
                    }
                }
                outbox.write(c, event, trace);
                return true;
            });
        } catch (SQLException e) {
            throw new IllegalStateException("storage-provision: the provisioning of tenant " + layout.tenantId() + " could not be recorded", e);
        }
    }
    @Override
    public void refused(TenantLayout layout, String code, String message) {
        refusals.layoutRefused(layout, code, message);
    }
    private TraceContext newTrace() {
        byte[] traceId = new byte[16];
        byte[] spanId = new byte[8];
        random.nextBytes(traceId);
        random.nextBytes(spanId);
        traceId[0] |= 1;
        spanId[0] |= 1;
        return new TraceContext("00-" + HexFormat.of().formatHex(traceId) + "-" + HexFormat.of().formatHex(spanId) + "-01", null);
    }
}
