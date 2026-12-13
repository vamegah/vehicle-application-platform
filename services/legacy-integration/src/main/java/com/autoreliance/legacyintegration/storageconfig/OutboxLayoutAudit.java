package com.autoreliance.legacyintegration.storageconfig;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import com.autoreliance.outbox.OutboxWriter;
import java.security.SecureRandom;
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
 * The audit event of a refused layout (task 7.7b): {@code audit.event.recorded} with action {@code storage.layout-refused}, result
 * {@code denied}, the tenant as the envelope tenant and the resource, and the error code, layout, reason, approval reference, entry version,
 * and resolution (ADR-022) as details, written through the context's outbox in a tenant transaction. It holds no credential.
 */
public final class OutboxLayoutAudit implements StorageInitializer.LayoutAudit {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private final TenantTransactions tx;
    private final OutboxWriter outbox = new OutboxWriter(LegacyIntegrationPersistence.SCHEMA);
    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    private final String actor;
    public OutboxLayoutAudit(DataSource dataSource, Clock clock) {
        this(dataSource, clock, "legacy-integration/storage-adapter");
    }
    /** With the service actor id of the refusing component (task 7.12b: {@code legacy-integration/storage-provision}). */
    public OutboxLayoutAudit(DataSource dataSource, Clock clock, String actor) {
        this.tx = new TenantTransactions(dataSource);
        this.clock = clock;
        this.actor = actor;
    }
    @Override
    public void layoutRefused(TenantLayout layout, String code, String message) {
        String now = RFC3339_MILLIS.format(clock.instant());
        TraceContext trace = newTrace();
        ObjectNode details = JSON.createObjectNode();
        details.put("code", code);
        details.put("layout", layout.layout().value);
        if (layout.reason() != null) {
            details.put("reason", layout.reason());
        }
        if (layout.approvalRef() != null) {
            details.put("approvalRef", layout.approvalRef());
        }
        if (layout.vaultVersion() != null) {
            details.put("layoutVersion", layout.vaultVersion().toString());
        }
        details.put("resolution", "ADR-022 migration path (Phase 2)");
        ObjectNode payload = JSON.createObjectNode();
        payload.put("sourceContext", "legacy-integration");
        payload.putObject("actor").put("type", "service").put("id", actor);
        payload.put("action", "storage.layout-refused");
        payload.put("resourceType", "storage-layout");
        payload.put("resourceId", layout.tenantId().toString());
        payload.put("result", "denied");
        payload.put("occurredAt", now);
        payload.put("traceId", trace.traceparent().substring(3, 35));
        payload.set("details", details);
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", UUID.randomUUID().toString());
        event.put("eventType", "audit.event.recorded");
        event.put("version", 1);
        event.put("tenantId", layout.tenantId().toString());
        event.put("occurredAt", now);
        event.set("payload", payload);
        try {
            tx.inTenant(layout.tenantId().toString(), c -> outbox.write(c, event, trace));
        } catch (SQLException e) {
            throw new IllegalStateException("storage: the layout refusal of tenant " + layout.tenantId() + " could not be audited", e);
        }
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
