package com.autoreliance.legacyintegration.layoutchange;
import java.util.EnumSet;
import java.util.Set;
/**
 * The states of a tenant's layout change (task 7.14; design "Tenant storage onboarding and layout change", ADR-021, ADR-022) and the
 * transition graph:
 * <pre>
 * single-layout      -> dual-write                 (phase a: the dual-write window opens)
 * dual-write         -> migrating                  (phase b: the background migration starts)
 * dual-write         -> single-layout              (abandoned before any migration)
 * migrating          -> migration-verified         (every object copied, three equal SHA-256 per object, task 7.16)
 * migrating          -> dual-write                 (the verification failed; the window stays open)
 * migration-verified -> old-read-only              (phase c: the flag flip; needs a recorded verification)
 * old-read-only      -> old-decommissioned         (after the retention window)
 * </pre>
 * Every other pair is not in the graph. {@code single-layout} to itself is the one no-op. In Phase 1 no transition of the graph is
 * implemented ({@link LayoutChangeTransitions}).
 */
public enum LayoutChangeState {
    SINGLE_LAYOUT("single-layout"),
    DUAL_WRITE("dual-write"),
    MIGRATING("migrating"),
    MIGRATION_VERIFIED("migration-verified"),
    OLD_READ_ONLY("old-read-only"),
    OLD_DECOMMISSIONED("old-decommissioned");
    public final String value;
    LayoutChangeState(String value) {
        this.value = value;
    }
    /** The states this one may move to in the graph (the no-op is not a transition). */
    public Set<LayoutChangeState> next() {
        return switch (this) {
            case SINGLE_LAYOUT -> EnumSet.of(DUAL_WRITE);
            case DUAL_WRITE -> EnumSet.of(MIGRATING, SINGLE_LAYOUT);
            case MIGRATING -> EnumSet.of(MIGRATION_VERIFIED, DUAL_WRITE);
            case MIGRATION_VERIFIED -> EnumSet.of(OLD_READ_ONLY);
            case OLD_READ_ONLY -> EnumSet.of(OLD_DECOMMISSIONED);
            case OLD_DECOMMISSIONED -> EnumSet.noneOf(LayoutChangeState.class);
        };
    }
    public boolean isFlagFlip(LayoutChangeState to) {
        return this == MIGRATION_VERIFIED && to == OLD_READ_ONLY;
    }
}
