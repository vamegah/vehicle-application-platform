package com.autoreliance.integrationintelligence.web;

import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.outbox.OutboxWriter;
import com.autoreliance.tenancy.Rejection;
import com.autoreliance.tenancy.TenantJdbc;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Audits rejected API calls of integration-intelligence (task 9.4, the rule of legacy-integration's task 7.6). A rejection with a verified
 * tenant (a tenant mismatch, or a role the operation does not allow) writes {@code audit.event.recorded} with action
 * {@code authorization.denied} and result {@code denied} through the outbox, in that tenant. A rejection without a verified tenant has no
 * trustworthy tenant to write it under and is logged only. Neither holds the token.
 */
public final class RejectionAudit implements Rejection.Listener {

    private static final Logger LOG = LoggerFactory.getLogger(RejectionAudit.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private static final Pattern TRACE_ID = Pattern.compile("^[0-9a-f]{32}$");
    private static final SecureRandom RANDOM = new SecureRandom();

    private final TenantJdbc tx;
    private final OutboxWriter outbox = new OutboxWriter(IntegrationIntelligencePersistence.SCHEMA);
    private final Clock clock;

    public RejectionAudit(DataSource dataSource, Clock clock) {
        this.tx = new TenantJdbc(dataSource);
        this.clock = clock;
    }

    @Override
    public void rejected(Rejection rejection) {
        if (rejection.principalTenant() == null) {
            LOG.warn("request rejected: {} ({}) on {}", rejection.kind(), rejection.reason(), rejection.route());
            return;
        }
        audit(UUID.fromString(rejection.principalTenant()), rejection.subject(), rejection.route(), rejection.kind().name().toLowerCase().replace('_', '-'),
                rejection.reason(), null);
    }

    /** A verified tenant principal without a role the operation allows. */
    public void roleDenied(UUID tenant, String subject, String route, String traceId) {
        audit(tenant, subject, route, "role-not-allowed", "the principal's roles do not allow this operation", traceId);
    }

    private void audit(UUID tenant, String subject, String route, String kind, String reason, String traceId) {
        String now = RFC3339_MILLIS.format(clock.instant());
        TraceContext trace = trace(traceId);
        ObjectNode details = JSON.createObjectNode();
        details.put("kind", kind);
        details.put("reason", reason == null ? kind : reason);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("sourceContext", "integration-intelligence");
        payload.putObject("actor").put("type", "user").put("id", subject == null || subject.isBlank() ? "unknown" : subject);
        payload.put("action", "authorization.denied");
        payload.put("resourceType", "route");
        payload.put("resourceId", route.length() > 256 ? route.substring(0, 256) : route);
        payload.put("result", "denied");
        payload.put("occurredAt", now);
        payload.put("traceId", trace.traceparent().substring(3, 35));
        payload.set("details", details);
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", UUID.randomUUID().toString());
        event.put("eventType", "audit.event.recorded");
        event.put("version", 1);
        event.put("tenantId", tenant.toString());
        event.put("occurredAt", now);
        event.set("payload", payload);
        try {
            tx.inTenantTransaction(tenant, c -> outbox.write(c, event, trace));
        } catch (SQLException | RuntimeException e) {
            LOG.warn("the rejection on {} for tenant {} could not be audited", route, tenant, e);
        }
    }

    /** A W3C trace context on the request's trace ID (or a new one) with a new span. */
    static TraceContext trace(String traceId) {
        byte[] span = new byte[8];
        RANDOM.nextBytes(span);
        span[0] |= 1;
        String id;
        if (traceId != null && TRACE_ID.matcher(traceId).matches() && !traceId.equals("0".repeat(32))) {
            id = traceId;
        } else {
            byte[] t = new byte[16];
            RANDOM.nextBytes(t);
            t[0] |= 1;
            id = HexFormat.of().formatHex(t);
        }
        return new TraceContext("00-" + id + "-" + HexFormat.of().formatHex(span) + "-01", null);
    }
}
