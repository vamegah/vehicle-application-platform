package com.autoreliance.legacyintegration.layoutchange;
/**
 * Records every refusal of a layout-change stub (task 7.14): one {@code audit.event.recorded} event, action
 * {@code storage.layout-change-refused}, result {@code denied} ({@link OutboxLayoutChangeAudit}).
 */
@FunctionalInterface
public interface LayoutChangeAudit {
    void refused(LayoutChangeNotSupportedException refusal);
    /** Audits the refusal and returns it to be thrown; when the audit write fails, the refusal is still thrown, with the failure suppressed. */
    static LayoutChangeNotSupportedException refuse(LayoutChangeAudit audit, LayoutChangeNotSupportedException refusal) {
        try {
            audit.refused(refusal);
        } catch (RuntimeException failure) {
            refusal.addSuppressed(failure);
        }
        return refusal;
    }
}
