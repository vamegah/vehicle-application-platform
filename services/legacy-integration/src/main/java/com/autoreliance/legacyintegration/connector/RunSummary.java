package com.autoreliance.legacyintegration.connector;
import java.util.UUID;
/**
 * The outcome and counts of one connector run (task 7.2a). {@code read} counts the legacy records extracted, {@code published} the events
 * written to the outbox, {@code unchanged} the records whose contentHash equals the last published one (nothing written), {@code rejected}
 * the records the ACL refused, and {@code failed} is 1 when the run itself failed.
 */
public record RunSummary(UUID runId, String tenantId, String connectorName, Outcome outcome, long read, long published, long unchanged,
        long rejected, String failureReason) {
    public enum Outcome {
        SUCCEEDED("succeeded"), PARTIAL("partial"), FAILED("failed");
        public final String column;
        Outcome(String column) {
            this.column = column;
        }
    }
}
