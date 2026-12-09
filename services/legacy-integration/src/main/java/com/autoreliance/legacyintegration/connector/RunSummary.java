package com.autoreliance.legacyintegration.connector;
import java.util.UUID;
/**
 * The outcome and counts of one connector run (task 7.2a). {@code read} counts the legacy records extracted, {@code published} the events
 * written to the outbox, {@code unchanged} the records whose contentHash equals the last published one (nothing written), {@code rejected}
 * the records the ACL refused, and {@code failed} is 1 when the run itself failed. {@code deferred} counts the test results held until their
 * software artifact is known and {@code expired} those dropped after the maximum age (task 7.3c; zero for the other connectors).
 */
public record RunSummary(UUID runId, String tenantId, String connectorName, Outcome outcome, long read, long published, long unchanged,
        long rejected, String failureReason, long deferred, long expired) {
    public RunSummary(UUID runId, String tenantId, String connectorName, Outcome outcome, long read, long published, long unchanged,
            long rejected, String failureReason) {
        this(runId, tenantId, connectorName, outcome, read, published, unchanged, rejected, failureReason, 0, 0);
    }
    public enum Outcome {
        SUCCEEDED("succeeded"), PARTIAL("partial"), FAILED("failed");
        public final String column;
        Outcome(String column) {
            this.column = column;
        }
    }
}
