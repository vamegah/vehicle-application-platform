package com.autoreliance.legacyintegration.layoutchange;
import java.util.Objects;
import java.util.UUID;
/**
 * The refusal of every Phase 1 layout-change stub (task 7.14; design "Tenant storage onboarding and layout change", ADR-021, ADR-022). It
 * names the tenant, the refused operation, a stable code, and the missing migration path. It never carries a credential, a key, or object
 * content.
 * <ul>
 * <li>{@link #TRANSITION_NOT_ALLOWED}: the state transition is not in the layout-change graph.</li>
 * <li>{@link #NO_VERIFIED_MIGRATION}: the flag flip ({@code migration-verified} to {@code old-read-only}) without a recorded migration
 * verification for the tenant.</li>
 * <li>{@link #NOT_IMPLEMENTED_IN_PHASE_1}: an allowed transition, the flag flip with a recorded verification, or any dual-write operation;
 * Phase 1 implements none of them.</li>
 * </ul>
 */
public final class LayoutChangeNotSupportedException extends RuntimeException {
    public static final String TRANSITION_NOT_ALLOWED = "TRANSITION_NOT_ALLOWED";
    public static final String NO_VERIFIED_MIGRATION = "NO_VERIFIED_MIGRATION";
    public static final String NOT_IMPLEMENTED_IN_PHASE_1 = "NOT_IMPLEMENTED_IN_PHASE_1";
    public static final String RESOLUTION = "the layout change needs the Phase 2 three-phase migration path of ADR-022 (dual-write window, "
            + "verified background migration, then the flag flip and decommission), with its own dated decision";
    private final UUID tenantId;
    private final String code;
    private final String operation;
    public LayoutChangeNotSupportedException(UUID tenantId, String code, String operation) {
        super("tenant " + Objects.requireNonNull(tenantId) + ": " + operation + " is refused (" + code + "): " + RESOLUTION);
        this.tenantId = tenantId;
        this.code = Objects.requireNonNull(code);
        this.operation = Objects.requireNonNull(operation);
    }
    public UUID tenantId() {
        return tenantId;
    }
    public String code() {
        return code;
    }
    public String operation() {
        return operation;
    }
}
