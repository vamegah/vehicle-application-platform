package com.autoreliance.legacyintegration.layoutchange;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.outbox.OutboxWriter;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@link LayoutChangeAudit} through the context's outbox (task 7.14): {@code audit.event.recorded} with action
 * {@code storage.layout-change-refused}, result {@code denied}, the tenant as the envelope tenant and the resource, and the code, the
 * operation, and the ADR-022 resolution as details, in a tenant transaction. It holds no credential.
 */
public final class OutboxLayoutChangeAudit implements LayoutChangeAudit {
    public static final String ACTION = "storage.layout-change-refused";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private final TenantTransactions tx;
    private final OutboxWriter outbox = new OutboxWriter(LegacyIntegrationPersistence.SCHEMA);
    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    public OutboxLayoutChangeAudit(DataSource dataSource, Clock clock) {
        this.tx = new TenantTransactions(Objects.requireNonNull(dataSource));
        this.clock = Objects.requireNonNull(clock);
    }
    @Override
    public void refused(LayoutChangeNotSupportedException refusal) {
        String now = RFC3339_MILLIS.format(clock.instant());
        TraceContext trace = newTrace();
        ObjectNode details = JSON.createObjectNode();
        details.put("code", refusal.code());
        details.put("operation", refusal.operation());
        details.put("resolution", "ADR-022 migration path (Phase 2)");
        ObjectNode payload = JSON.createObjectNode();
        payload.put("sourceContext", "legacy-integration");
        payload.putObject("actor").put("type", "service").put("id", "legacy-integration/layout-change");
        payload.put("action", ACTION);
        payload.put("resourceType", "storage-layout");
        payload.put("resourceId", refusal.tenantId().toString());
        payload.put("result", "denied");
        payload.put("occurredAt", now);
        payload.put("traceId", trace.traceparent().substring(3, 35));
        payload.set("details", details);
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", UUID.randomUUID().toString());
        event.put("eventType", "audit.event.recorded");
        event.put("version", 1);
        event.put("tenantId", refusal.tenantId().toString());
        event.put("occurredAt", now);
        event.set("payload", payload);
        try {
            tx.inTenant(refusal.tenantId().toString(), c -> outbox.write(c, event, trace));
        } catch (SQLException e) {
            throw new IllegalStateException("layout change: the refusal of tenant " + refusal.tenantId() + " could not be audited", e);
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
