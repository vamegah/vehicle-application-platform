package com.autoreliance.legacyintegration.admincache;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.outbox.OutboxWriter;
import com.autoreliance.tenancy.Rejection;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * The operator audit event of the layout cache endpoint (task 7.17, as task 6.15 for data-readiness): every call, allowed or denied, writes
 * one {@code audit.event.recorded} (the OperatorAuditRecord of the audit-sink contract: {@code operatorPrincipal}, {@code targetTenantId},
 * action {@code layout-cache.read}, {@code result}, {@code route}, {@code occurredAt}, {@code traceId}) through the context's outbox in a
 * transaction of the target tenant, which is also the envelope tenant, before the answer. A rejected call without a principal is
 * recorded as {@code unauthenticated}; a call whose path holds no valid tenant has no tenant to record it under and is logged only. A
 * failed write throws, and the call is answered 503.
 */
public final class AdminCacheAudit implements Rejection.Listener {
    private static final Logger LOG = LoggerFactory.getLogger(AdminCacheAudit.class);
    public static final String ACTION = "layout-cache.read";
    public static final String ROUTE = "/admin/v1/layout-cache/{tenantId}";
    static final Pattern PATH = Pattern.compile("^/admin/v1/layout-cache/([^/]+)$");
    static final Pattern TENANT = Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private final TenantTransactions tx;
    private final OutboxWriter outbox = new OutboxWriter(LegacyIntegrationPersistence.SCHEMA);
    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    public AdminCacheAudit(DataSource dataSource, Clock clock) {
        this.tx = new TenantTransactions(dataSource);
        this.clock = clock;
    }
    /** A rejection by the principal filter on the layout cache route. */
    @Override
    public void rejected(Rejection rejection) {
        Matcher m = PATH.matcher(rejection.route());
        String target = m.matches() ? m.group(1) : null;
        if (target == null || !TENANT.matcher(target).matches()) {
            LOG.warn("admin-cache call rejected with no valid target tenant: {}", rejection.kind());
            return;
        }
        record(UUID.fromString(target), rejection.subject() == null || rejection.subject().isBlank() ? "unauthenticated" : rejection.subject(),
                "denied", null);
    }
    /** Writes one event; throws when it cannot be written. */
    public void record(UUID target, String operator, String result, String traceId) {
        String now = RFC3339_MILLIS.format(clock.instant());
        TraceContext trace = trace(traceId);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("sourceContext", "legacy-integration");
        payload.put("operatorPrincipal", operator.length() > 256 ? operator.substring(0, 256) : operator);
        payload.put("targetTenantId", target.toString());
        payload.put("action", ACTION);
        payload.put("result", result);
        payload.put("route", ROUTE);
        payload.put("occurredAt", now);
        payload.put("traceId", trace.traceparent().substring(3, 35));
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", UUID.randomUUID().toString());
        event.put("eventType", "audit.event.recorded");
        event.put("version", 1);
        event.put("tenantId", target.toString());
        event.put("occurredAt", now);
        event.set("payload", payload);
        try {
            tx.inTenant(target.toString(), c -> outbox.write(c, event, trace));
        } catch (SQLException e) {
            throw new IllegalStateException("the layout-cache audit record could not be written", e);
        }
    }
    private TraceContext trace(String traceId) {
        byte[] span = new byte[8];
        random.nextBytes(span);
        span[0] |= 1;
        String id = traceId;
        if (id == null || !id.matches("^[0-9a-f]{32}$") || id.equals("0".repeat(32))) {
            byte[] t = new byte[16];
            random.nextBytes(t);
            t[0] |= 1;
            id = HexFormat.of().formatHex(t);
        }
        return new TraceContext("00-" + id + "-" + HexFormat.of().formatHex(span) + "-01", null);
    }
}
