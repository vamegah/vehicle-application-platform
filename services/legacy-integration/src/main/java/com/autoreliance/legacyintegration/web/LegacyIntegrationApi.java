package com.autoreliance.legacyintegration.web;
import com.autoreliance.api.ApiEnvelope;
import com.autoreliance.api.ApiException;
import com.autoreliance.api.CursorCodec;
import com.autoreliance.api.PageRequest;
import com.autoreliance.api.ProblemType;
import com.autoreliance.api.Problems;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.Connector;
import com.autoreliance.legacyintegration.connector.ConnectorFrameworkConfig;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.document.DocumentDiscovery;
import com.autoreliance.tenancy.PrincipalContext;
import com.autoreliance.tenancy.TenantPrincipal;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
/**
 * The REST API of contracts/openapi/legacy-integration.yaml (task 7.6): connectors, connector runs, and documents, read-only. The tenant is
 * the verified Internal_Principal's ({@link PrincipalContext}), never a request value; every query runs in a tenant transaction, so
 * row-level security applies and another tenant's run or document is the same 404 as a missing one. The roles of each operation are the
 * contract's; a principal without one gets 403 and an audit event. Only {@code cursor} and {@code limit} are accepted as query parameters.
 * Responses use the shared envelope and RFC 9457 problems. Document responses carry metadata and extraction status only: never PDF bytes,
 * extracted text, or an object-store location.
 */
@RestController
public class LegacyIntegrationApi {
    static final String BASE = "/api/v1/legacy-integration";
    static final Set<String> CONNECTOR_ROLES = Set.of("data-engineer", "tenant-administrator");
    static final Set<String> RUN_ROLES = Set.of("data-engineer", "tenant-administrator", "auditor");
    static final Set<String> DOCUMENT_ROLES = Set.of("data-engineer", "tenant-administrator", "auditor");
    private static final Set<String> QUERY_PARAMETERS = Set.of("cursor", "limit");
    private static final Pattern UUID_FORM = Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private final TenantTransactions tx;
    private final CursorCodec cursors;
    private final RejectionAudit audit;
    private final ObjectProvider<Connector> connectors;
    private final ObjectProvider<DocumentDiscovery> discovery;
    private final Environment env;
    public LegacyIntegrationApi(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource, CursorCodec cursors, RejectionAudit audit,
            ObjectProvider<Connector> connectors, ObjectProvider<DocumentDiscovery> discovery, Environment env) {
        this.tx = new TenantTransactions(dataSource);
        this.cursors = cursors;
        this.audit = audit;
        this.connectors = connectors;
        this.discovery = discovery;
        this.env = env;
    }
    // ------------------------------------------------------------------ connectors
    /** One configured connector as the contract lists it. */
    record ConnectorEntry(String name, String kind, boolean enabled, String schedule) {
    }
    @GetMapping(BASE + "/connectors")
    public ResponseEntity<String> listConnectors(HttpServletRequest request) throws SQLException {
        TenantPrincipal principal = principal(request, CONNECTOR_ROLES);
        PageRequest page = page(request, principal);
        List<String> tenants = ConnectorFrameworkConfig.tenants(env);
        boolean served = tenants.contains(principal.tenantId().toString());
        String connectorSchedule = schedule("autoreliance.connectors.fixed-delay", Duration.ofMinutes(5));
        List<ConnectorEntry> all = new ArrayList<>();
        connectors.orderedStream().forEach(c -> all.add(new ConnectorEntry(c.name(), c.kind(), served, connectorSchedule)));
        if (discovery.getIfAvailable() != null) {
            all.add(new ConnectorEntry("document-discovery", "document", served, schedule("autoreliance.documents.discovery.fixed-delay", Duration.ofMinutes(5))));
        }
        all.sort(Comparator.comparing(ConnectorEntry::name));
        String after = page.position().orElse("");
        List<ConnectorEntry> rest = all.stream().filter(e -> e.name().compareTo(after) > 0).toList();
        List<ConnectorEntry> items = rest.stream().limit(page.limit()).toList();
        ArrayNode data = ApiEnvelope.mapper().createArrayNode();
        tx.inTenant(principal.tenantId().toString(), c -> {
            for (ConnectorEntry e : items) {
                ObjectNode item = data.addObject();
                item.put("connectorName", e.name());
                item.put("kind", e.kind());
                item.put("enabled", e.enabled());
                item.put("schedule", e.schedule());
                item.putNull("lastRunAt");
                item.putNull("lastOutcome");
                try (PreparedStatement ps = c.prepareStatement("SELECT started_at, outcome FROM legacy_integration.connector_run WHERE tenant_id = ? "
                        + "AND connector_name = ? AND outcome <> 'running' ORDER BY started_at DESC, id DESC LIMIT 1")) {
                    ps.setObject(1, principal.tenantId());
                    ps.setString(2, e.name());
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            item.put("lastRunAt", timestamp(rs.getTimestamp(1)));
                            item.put("lastOutcome", outcome(rs.getString(2)));
                        }
                    }
                }
            }
            return null;
        });
        String next = rest.size() > items.size() ? cursors.issue(principal, items.get(items.size() - 1).name()) : null;
        return ok(ApiEnvelope.page(data, principal, principal.traceId(), next));
    }
    /** {@code PT5M}-style ISO-8601 fixed delay (the contract allows a cron expression or a fixed delay). */
    private String schedule(String property, Duration fallback) {
        return Binder.get(env).bind(property, Duration.class).orElse(fallback).toString();
    }
    // ------------------------------------------------------------------ connector runs
    private static final String RUN_COLUMNS = "id, connector_name, started_at, finished_at, outcome, record_counts::text, failure_reason, "
            + "resumed_from_checkpoint FROM legacy_integration.connector_run WHERE tenant_id = ?";
    @GetMapping(BASE + "/connector-runs")
    public ResponseEntity<String> listConnectorRuns(HttpServletRequest request) throws SQLException {
        TenantPrincipal principal = principal(request, RUN_ROLES);
        PageRequest page = page(request, principal);
        Keyset after = page.position().map(Keyset::parse).orElse(null);
        ArrayNode data = ApiEnvelope.mapper().createArrayNode();
        Keyset[] last = new Keyset[1];
        boolean more = tx.inTenant(principal.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT " + RUN_COLUMNS + (after == null ? "" : " AND (started_at, id) < (?, ?)")
                    + " ORDER BY started_at DESC, id DESC LIMIT ?")) {
                int i = 1;
                ps.setObject(i++, principal.tenantId());
                if (after != null) {
                    ps.setTimestamp(i++, Timestamp.from(after.at()));
                    ps.setObject(i++, after.id());
                }
                ps.setInt(i, page.limit() + 1);
                try (ResultSet rs = ps.executeQuery()) {
                    int n = 0;
                    while (rs.next()) {
                        if (++n > page.limit()) {
                            return true;
                        }
                        data.add(run(rs));
                        last[0] = new Keyset(rs.getTimestamp(3).toInstant(), rs.getObject(1, UUID.class), null);
                    }
                }
            }
            return false;
        });
        return ok(ApiEnvelope.page(data, principal, principal.traceId(), more ? cursors.issue(principal, last[0].format()) : null));
    }
    @GetMapping(BASE + "/connector-runs/{runId}")
    public ResponseEntity<String> getConnectorRun(HttpServletRequest request, @PathVariable("runId") String runId) throws SQLException {
        TenantPrincipal principal = principal(request, RUN_ROLES);
        noQuery(request);
        UUID id = pathId(runId, "runId");
        ObjectNode found = tx.inTenant(principal.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT " + RUN_COLUMNS + " AND id = ?")) {
                ps.setObject(1, principal.tenantId());
                ps.setObject(2, id);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? run(rs) : null;
                }
            }
        });
        if (found == null) {
            throw ApiException.notFound();
        }
        return ok(ApiEnvelope.of(found, principal, principal.traceId()));
    }
    private static ObjectNode run(ResultSet rs) throws SQLException {
        ObjectNode run = ApiEnvelope.mapper().createObjectNode();
        run.put("runId", rs.getObject(1, UUID.class).toString());
        run.put("connectorName", rs.getString(2));
        run.put("startedAt", timestamp(rs.getTimestamp(3)));
        if (rs.getTimestamp(4) == null) {
            run.putNull("finishedAt");
        } else {
            run.put("finishedAt", timestamp(rs.getTimestamp(4)));
        }
        String outcome = rs.getString(5);
        run.put("outcome", outcome.equals("running") ? "running" : outcome(outcome));
        run.put("resumedFromCheckpoint", rs.getBoolean(8));
        if (rs.getString(7) == null) {
            run.putNull("failureReason");
        } else {
            run.put("failureReason", rs.getString(7));
        }
        ObjectNode stored = (ObjectNode) ApiEnvelope.mapper().readTree(rs.getString(6));
        ObjectNode counts = run.putObject("counts");
        for (String key : List.of("read", "published", "unchanged", "rejected")) {
            counts.put(key, stored.has(key) ? Math.max(0, stored.get(key).asLong()) : 0);
        }
        return run;
    }
    // ------------------------------------------------------------------ documents
    private static final String DOCUMENT_COLUMNS = "d.document_id, d.source_system, d.content_sha256, d.size_bytes, d.discovered_at, e.status, e.attempts, "
            + "e.failure_reason, e.page_count, e.text_size_bytes, e.finished_at FROM legacy_integration.document d LEFT JOIN legacy_integration.document_extraction e "
            + "USING (tenant_id, document_id, content_sha256) WHERE d.tenant_id = ?";
    @GetMapping(BASE + "/documents")
    public ResponseEntity<String> listDocuments(HttpServletRequest request) throws SQLException {
        TenantPrincipal principal = principal(request, DOCUMENT_ROLES);
        PageRequest page = page(request, principal);
        Keyset after = page.position().map(Keyset::parse).orElse(null);
        ArrayNode data = ApiEnvelope.mapper().createArrayNode();
        Keyset[] last = new Keyset[1];
        boolean more = tx.inTenant(principal.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT " + DOCUMENT_COLUMNS
                    + (after == null ? "" : " AND (d.discovered_at, d.document_id, d.content_sha256) < (?, ?, ?)")
                    + " ORDER BY d.discovered_at DESC, d.document_id DESC, d.content_sha256 DESC LIMIT ?")) {
                int i = 1;
                ps.setObject(i++, principal.tenantId());
                if (after != null) {
                    ps.setTimestamp(i++, Timestamp.from(after.at()));
                    ps.setObject(i++, after.id());
                    ps.setString(i++, after.sha256());
                }
                ps.setInt(i, page.limit() + 1);
                try (ResultSet rs = ps.executeQuery()) {
                    int n = 0;
                    while (rs.next()) {
                        if (++n > page.limit()) {
                            return true;
                        }
                        data.add(document(rs));
                        last[0] = new Keyset(rs.getTimestamp(5).toInstant(), rs.getObject(1, UUID.class), rs.getString(3));
                    }
                }
            }
            return false;
        });
        return ok(ApiEnvelope.page(data, principal, principal.traceId(), more ? cursors.issue(principal, last[0].format()) : null));
    }
    /** The latest discovered content version of the document. */
    @GetMapping(BASE + "/documents/{documentId}")
    public ResponseEntity<String> getDocument(HttpServletRequest request, @PathVariable("documentId") String documentId) throws SQLException {
        TenantPrincipal principal = principal(request, DOCUMENT_ROLES);
        noQuery(request);
        UUID id = pathId(documentId, "documentId");
        ObjectNode found = tx.inTenant(principal.tenantId().toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT " + DOCUMENT_COLUMNS + " AND d.document_id = ? "
                    + "ORDER BY d.discovered_at DESC, d.content_sha256 DESC LIMIT 1")) {
                ps.setObject(1, principal.tenantId());
                ps.setObject(2, id);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? document(rs) : null;
                }
            }
        });
        if (found == null) {
            throw ApiException.notFound();
        }
        return ok(ApiEnvelope.of(found, principal, principal.traceId()));
    }
    private static ObjectNode document(ResultSet rs) throws SQLException {
        ObjectNode doc = ApiEnvelope.mapper().createObjectNode();
        doc.put("documentId", rs.getObject(1, UUID.class).toString());
        doc.put("sourceSystem", rs.getString(2));
        doc.put("contentSha256", rs.getString(3));
        doc.put("contentType", "application/pdf");
        doc.put("sizeBytes", rs.getLong(4));
        doc.put("discoveredAt", timestamp(rs.getTimestamp(5)));
        ObjectNode extraction = doc.putObject("extraction");
        extraction.put("status", rs.getString(6) == null ? "queued" : rs.getString(6));
        extraction.put("attempts", rs.getInt(7));
        nullable(extraction, "failureReason", rs.getString(8));
        nullableLong(extraction, "pageCount", rs.getObject(9));
        nullableLong(extraction, "textSizeBytes", rs.getObject(10));
        if (rs.getTimestamp(11) == null) {
            extraction.putNull("finishedAt");
        } else {
            extraction.put("finishedAt", timestamp(rs.getTimestamp(11)));
        }
        return doc;
    }
    // ------------------------------------------------------------------ shared
    /** A keyset cursor position: {@code <epochMillis>|<uuid>[|<sha256>]}; the cursor codec signs and binds it to the tenant. */
    record Keyset(Instant at, UUID id, String sha256) {
        static Keyset parse(String position) {
            String[] parts = position.split("\\|", -1);
            try {
                return new Keyset(Instant.ofEpochMilli(Long.parseLong(parts[0])), UUID.fromString(parts[1]), parts.length > 2 ? parts[2] : null);
            } catch (RuntimeException e) {
                throw ApiException.badRequest("The cursor is invalid or expired.", new ApiException.FieldError("/cursor", "invalid or expired"));
            }
        }
        String format() {
            return at.toEpochMilli() + "|" + id + (sha256 == null ? "" : "|" + sha256);
        }
    }
    private TenantPrincipal principal(HttpServletRequest request, Set<String> allowed) {
        TenantPrincipal principal = PrincipalContext.tenant().orElseThrow(() -> new ApiException(ProblemType.UNAUTHORIZED,
                "A verified principal is required.", null, List.of()));
        if (principal.roles().stream().noneMatch(allowed::contains)) {
            audit.roleDenied(principal.tenantId(), principal.subject(), request.getRequestURI(), principal.traceId());
            throw new ApiException(ProblemType.FORBIDDEN, "The principal's role does not allow this operation.", null, List.of());
        }
        return principal;
    }
    private PageRequest page(HttpServletRequest request, TenantPrincipal principal) {
        Map<String, List<String>> query = query(request);
        for (String name : query.keySet()) {
            if (!QUERY_PARAMETERS.contains(name) && !name.equals("offset") && !name.equals("page")) {
                throw ApiException.badRequest("Unknown query parameter: " + name + ".", new ApiException.FieldError("/" + name, "not a parameter of this operation"));
            }
        }
        return PageRequest.parse(query, principal, cursors);
    }
    private static void noQuery(HttpServletRequest request) {
        for (String name : query(request).keySet()) {
            throw ApiException.badRequest("Unknown query parameter: " + name + ".", new ApiException.FieldError("/" + name, "not a parameter of this operation"));
        }
    }
    private static Map<String, List<String>> query(HttpServletRequest request) {
        Map<String, List<String>> query = new java.util.LinkedHashMap<>();
        request.getParameterMap().forEach((k, v) -> query.put(k, List.of(v)));
        return query;
    }
    private static UUID pathId(String value, String name) {
        if (!UUID_FORM.matcher(value).matches()) {
            throw ApiException.badRequest("The " + name + " is not a lowercase UUID.", new ApiException.FieldError("/" + name, "not a lowercase UUID"));
        }
        return UUID.fromString(value);
    }
    private static String outcome(String column) {
        return column.equals("partial") ? "partially-succeeded" : column;
    }
    private static String timestamp(Timestamp t) {
        return RFC3339_MILLIS.format(t.toInstant());
    }
    private static void nullable(ObjectNode node, String field, String value) {
        if (value == null) {
            node.putNull(field);
        } else {
            node.put(field, value);
        }
    }
    private static void nullableLong(ObjectNode node, String field, Object value) {
        if (value == null) {
            node.putNull(field);
        } else {
            node.put(field, ((Number) value).longValue());
        }
    }
    private static ResponseEntity<String> ok(ObjectNode body) {
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(ApiEnvelope.write(body));
    }
    @ExceptionHandler(Exception.class)
    public ResponseEntity<String> problem(Exception error) {
        String traceId = PrincipalContext.tenant().map(TenantPrincipal::traceId).orElse(null);
        Problems.Response response = Problems.from(error, traceId);
        return ResponseEntity.status(response.status()).contentType(MediaType.valueOf(Problems.CONTENT_TYPE)).body(ApiEnvelope.write(response.body()));
    }
}
