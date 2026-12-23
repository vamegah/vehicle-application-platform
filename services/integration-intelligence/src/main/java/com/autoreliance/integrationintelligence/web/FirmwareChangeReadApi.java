package com.autoreliance.integrationintelligence.web;

import com.autoreliance.api.ApiEnvelope;
import com.autoreliance.api.ApiException;
import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.api.CursorCodec;
import com.autoreliance.api.PageRequest;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.impact.FirmwareChanges;
import com.autoreliance.integrationintelligence.risk.RiskScores;
import com.autoreliance.tenancy.TenantJdbc;
import com.autoreliance.tenancy.TenantPrincipal;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The firmware change read routes of contracts/openapi/integration-intelligence.yaml (task 9.11a): {@code integrationListFirmwareChanges},
 * {@code integrationGetFirmwareChange}, and {@code integrationGetRiskScore}. Every read runs in a tenant transaction, so another tenant's
 * change or score is the same 404 as a missing one. The roles are the contract's.
 *
 * <p>The list is newest first and cursor-paginated ({@code cursor}, {@code limit}; Req 12.11, 12.12). The cursor is signed for the
 * caller's tenant and carries the keyset position and the {@code artifactCanonicalId} filter, so it is rejected for another tenant and for a
 * different filter.
 */
@RestController
public class FirmwareChangeReadApi extends IntegrationApiSupport {

    static final String CHANGES = IntegrationApiConfig.BASE + "/firmware-changes";
    static final Set<String> READ_ROLES = Set.of("firmware-engineer", "release-manager", "configuration-engineer", "auditor");
    static final Set<String> RISK_ROLES = Set.of("firmware-engineer", "release-manager", "auditor");
    private static final Set<String> LIST_PARAMETERS = Set.of("cursor", "limit", "artifactCanonicalId");

    private final TenantJdbc tx;
    private final CursorCodec cursors;

    public FirmwareChangeReadApi(@Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE) DataSource dataSource, RejectionAudit audit,
            @Qualifier(IntegrationApiConfig.CURSORS) CursorCodec cursors) {
        super(audit);
        this.tx = new TenantJdbc(dataSource);
        this.cursors = cursors;
    }

    /** A keyset position: the last row's creation time and id, and the filter the page was read with. */
    record Position(Instant at, UUID id, UUID artifact) {
        String format() {
            return at.toEpochMilli() + "|" + id + "|" + (artifact == null ? "-" : artifact);
        }

        static Position parse(String value) {
            String[] p = value.split("\\|", -1);
            try {
                if (p.length != 3 || !UUID_FORM.matcher(p[1]).matches() || !(p[2].equals("-") || UUID_FORM.matcher(p[2]).matches())) {
                    throw new IllegalArgumentException();
                }
                return new Position(Instant.ofEpochMilli(Long.parseLong(p[0])), UUID.fromString(p[1]), p[2].equals("-") ? null : UUID.fromString(p[2]));
            } catch (RuntimeException e) {
                throw invalidCursor();
            }
        }
    }

    @GetMapping(CHANGES)
    public ResponseEntity<String> list(HttpServletRequest request) throws SQLException {
        TenantPrincipal principal = principal(request, READ_ROLES);
        Map<String, List<String>> query = query(request, LIST_PARAMETERS);
        UUID artifact = null;
        List<String> filter = query.get("artifactCanonicalId");
        if (filter != null) {
            if (filter.size() != 1 || !UUID_FORM.matcher(filter.get(0)).matches()) {
                throw ApiException.badRequest("artifactCanonicalId must be one lowercase UUID.", new FieldError("/artifactCanonicalId", "not a lowercase UUID"));
            }
            artifact = UUID.fromString(filter.get(0));
        }
        PageRequest page = PageRequest.parse(query, principal, cursors);
        Position after = page.position().map(Position::parse).orElse(null);
        if (after != null && !java.util.Objects.equals(after.artifact(), artifact)) {
            throw invalidCursor();
        }
        UUID filterArtifact = artifact;
        List<FirmwareChanges.Change> rows = tx.inTransaction(principal, c -> FirmwareChanges.list(c, principal.tenantId(), filterArtifact,
                after == null ? null : after.at(), after == null ? null : after.id(), page.limit() + 1));
        List<FirmwareChanges.Change> items = rows.subList(0, Math.min(rows.size(), page.limit()));
        ArrayNode data = ApiEnvelope.mapper().createArrayNode();
        items.forEach(change -> data.add(FirmwareChanges.changeJson(change)));
        String next = null;
        if (rows.size() > page.limit()) {
            FirmwareChanges.Change last = items.get(items.size() - 1);
            next = cursors.issue(principal, new Position(last.committedAt(), last.id(), artifact).format());
        }
        return ok(ApiEnvelope.page(data, principal, principal.traceId(), next));
    }

    @GetMapping(CHANGES + "/{firmwareChangeId}")
    public ResponseEntity<String> get(HttpServletRequest request, @PathVariable("firmwareChangeId") String firmwareChangeId) throws SQLException {
        TenantPrincipal principal = principal(request, READ_ROLES);
        query(request, Set.of());
        UUID id = pathId(firmwareChangeId, "firmwareChangeId");
        Optional<FirmwareChanges.Change> change = tx.inTransaction(principal, c -> FirmwareChanges.find(c, principal.tenantId(), id));
        return ok(ApiEnvelope.of(FirmwareChanges.changeJson(change.orElseThrow(ApiException::notFound)), principal, principal.traceId()));
    }

    @GetMapping(CHANGES + "/{firmwareChangeId}/risk-score")
    public ResponseEntity<String> riskScore(HttpServletRequest request, @PathVariable("firmwareChangeId") String firmwareChangeId) throws SQLException {
        TenantPrincipal principal = principal(request, RISK_ROLES);
        query(request, Set.of());
        UUID id = pathId(firmwareChangeId, "firmwareChangeId");
        Optional<ObjectNode> score = tx.inTransaction(principal, c -> RiskScores.findJson(c, principal.tenantId(), id));
        return ok(ApiEnvelope.of(score.orElseThrow(ApiException::notFound), principal, principal.traceId()));
    }

    static ApiException invalidCursor() {
        return ApiException.badRequest("The cursor is not valid for this request.", new FieldError("/cursor", "not a valid cursor"));
    }
}
