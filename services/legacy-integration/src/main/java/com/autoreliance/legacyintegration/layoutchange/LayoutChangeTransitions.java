package com.autoreliance.legacyintegration.layoutchange;
import java.util.Objects;
import java.util.UUID;
/**
 * The transition guard of the layout-change state model (task 7.14; design "Tenant storage onboarding and layout change", ADR-022). In
 * order:
 * <ol>
 * <li>{@code single-layout} to {@code single-layout} is the no-op: it returns the state and records nothing.</li>
 * <li>A pair outside the graph of {@link LayoutChangeState} is refused: {@code TRANSITION_NOT_ALLOWED}.</li>
 * <li>The flag flip ({@code migration-verified} to {@code old-read-only}) without a recorded migration verification for the tenant is
 * refused: {@code NO_VERIFIED_MIGRATION}.</li>
 * <li>Every other transition of the graph, the flag flip with a recorded verification included, is refused:
 * {@code NOT_IMPLEMENTED_IN_PHASE_1}. No flag flip path exists in Phase 1.</li>
 * </ol>
 * Each refusal records one audit event and throws {@link LayoutChangeNotSupportedException}. Not a Spring bean; nothing calls it in Phase 1.
 */
public final class LayoutChangeTransitions {
    private final MigrationVerifications verifications;
    private final LayoutChangeAudit audit;
    public LayoutChangeTransitions(MigrationVerifications verifications, LayoutChangeAudit audit) {
        this.verifications = Objects.requireNonNull(verifications);
        this.audit = Objects.requireNonNull(audit);
    }
    public LayoutChangeState transition(UUID tenantId, LayoutChangeState from, LayoutChangeState to) {
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        if (from == LayoutChangeState.SINGLE_LAYOUT && to == LayoutChangeState.SINGLE_LAYOUT) {
            return to;
        }
        String operation = "transition " + from.value + " to " + to.value;
        if (!from.next().contains(to)) {
            throw refuse(tenantId, LayoutChangeNotSupportedException.TRANSITION_NOT_ALLOWED, operation);
        }
        if (from.isFlagFlip(to) && verifications.find(tenantId).filter(v -> tenantId.equals(v.tenantId())).isEmpty()) {
            throw refuse(tenantId, LayoutChangeNotSupportedException.NO_VERIFIED_MIGRATION, operation);
        }
        throw refuse(tenantId, LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1, operation);
    }
    private LayoutChangeNotSupportedException refuse(UUID tenantId, String code, String operation) {
        return LayoutChangeAudit.refuse(audit, new LayoutChangeNotSupportedException(tenantId, code, operation));
    }
}
