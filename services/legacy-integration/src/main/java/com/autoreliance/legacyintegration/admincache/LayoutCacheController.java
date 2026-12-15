package com.autoreliance.legacyintegration.admincache;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import com.autoreliance.tenancy.OperatorPrincipal;
import com.autoreliance.tenancy.PrincipalContext;
import com.autoreliance.tenancy.PrincipalFilter;
import jakarta.servlet.http.HttpServletRequest;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@code GET /admin/v1/layout-cache/{tenantId}} of legacy-integration (task 7.17; contracts/openapi/admin.yaml {@code getLayoutCache};
 * the same contract and behavior as task 6.15). Reached only on the {@code admin-cache} port ({@link AdminCachePortFilter}) and only by a
 * platform operator, audience {@code legacy-integration}, whose {@code targetTenantId} is the path tenant (the principal filter). It
 * returns the layout the {@code legacy-integration/storage-adapter} loaded at initialization: the layout name, reason, approval reference
 * and date, the Vault KV v2 version of the entry, and the load time. It reads neither Vault nor the object store, and returns no
 * credential, key ARN, document, text, or bucket secret. Every call writes one audit event before the answer.
 * <ul>
 * <li>404, audited {@code denied}: a tenant this process did not load (the body of a missing entity).</li>
 * <li>503, audited {@code error}: a tenant refused at initialization ({@code LAYOUT_CHANGE_REQUIRES_MIGRATION}), or a process that holds
 * no layout cache (no {@code autoreliance.env}); never with a layout value.</li>
 * <li>503, no data: the audit record could not be written.</li>
 * </ul>
 */
@RestController
public class LayoutCacheController {
    private static final Logger LOG = LoggerFactory.getLogger(LayoutCacheController.class);
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private final ObjectProvider<LayoutResolver> layouts;
    private final AdminCacheAudit audit;
    public LayoutCacheController(ObjectProvider<LayoutResolver> layouts, AdminCacheAudit audit) {
        this.layouts = layouts;
        this.audit = audit;
    }
    @GetMapping(path = "/admin/v1/layout-cache/{tenantId}")
    public ResponseEntity<String> layoutCache(@PathVariable("tenantId") String tenantId, HttpServletRequest request) {
        String path = request.getRequestURI();
        String traceId = PrincipalFilter.traceId(request);
        OperatorPrincipal operator = PrincipalContext.operator().orElseThrow(() -> new IllegalStateException("no operator principal is bound"));
        UUID tenant = UUID.fromString(tenantId);
        LayoutResolver resolver = layouts.getIfAvailable();
        String refusal = resolver == null ? "this process holds no storage layout cache" : resolver.refused().containsKey(tenant)
                ? "the layout of this tenant was refused when " + LayoutCacheRegistry.LEGACY_INTEGRATION + " initialized" : null;
        TenantLayout layout = resolver == null || refusal != null ? null : resolver.snapshot().get(tenant);
        String result = refusal != null ? "error" : layout == null ? "denied" : "allowed";
        try {
            audit.record(tenant, operator.operatorPrincipal(), result, traceId);
        } catch (RuntimeException e) {
            LOG.warn("the layout-cache audit write failed", e);
            return problem(AdminCacheProblems.unavailable("the audit record could not be written", path, traceId));
        }
        if (refusal != null) {
            return problem(AdminCacheProblems.unavailable(refusal, path, traceId));
        }
        if (layout == null) {
            return problem(AdminCacheProblems.notFound(path, traceId));
        }
        ObjectNode body = AdminCacheProblems.JSON.createObjectNode();
        ObjectNode data = body.putObject("data");
        data.put("process", LayoutCacheRegistry.LEGACY_INTEGRATION);
        data.put("value", layout.layout().value);
        data.put("reason", layout.reason());
        data.put("approvalRef", layout.approvalRef());
        data.put("approvedAt", layout.approvedAt());
        if (layout.vaultVersion() == null) {
            data.putNull("vaultVersion");
        } else {
            data.put("vaultVersion", layout.vaultVersion());
        }
        data.put("loadedAt", RFC3339_MILLIS.format(layout.loadedAt()));
        ObjectNode meta = body.putObject("meta");
        meta.put("traceId", traceId);
        meta.putNull("tenantId");
        meta.put("targetTenantId", tenant.toString());
        return ResponseEntity.ok().header("Content-Type", "application/json").body(AdminCacheProblems.JSON.writeValueAsString(body));
    }
    private static ResponseEntity<String> problem(ObjectNode body) {
        return ResponseEntity.status(body.get("status").asInt()).header("Content-Type", "application/problem+json")
                .body(AdminCacheProblems.JSON.writeValueAsString(body));
    }
}
