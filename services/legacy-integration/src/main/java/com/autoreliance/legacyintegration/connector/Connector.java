package com.autoreliance.legacyintegration.connector;
import java.util.List;
import java.util.Map;
/**
 * The connector interface of the Connector_Framework (task 7.2a, Req 3.1 to 3.5). A connector knows how to talk to one legacy source; the
 * {@link ConnectorRunner} owns everything else: the run row, the retries, the checkpoint commit, the ACL translation, the outbox writes,
 * and the audit event. A connector holds no state between runs except what {@link #configure} gives it, and never stores the credential.
 */
public interface Connector {
    /**
     * The connector kind of the REST contract (task 7.6): {@code erp}, {@code mes}, {@code azure-devops}, {@code jenkins}, or {@code sample};
     * a connector that does not override it is a legacy ERP connector.
     */
    default String kind() {
        return "erp";
    }
    /** The connector name, the key of its checkpoint and its runs: lowercase letters, digits, and hyphens, at most 64 characters. */
    String name();
    /** Whether the source provides a record version. Declared once per connector, so sourceRecordVersion is set always or never. */
    boolean sourceProvidesVersions();
    /**
     * Whether a run needs the tenant's credential (from Vault). A connector of a local source, such as the Sample_Connector, does not;
     * it then gets {@link ConnectorCredential#NONE} and the credential source is not asked.
     */
    default boolean needsCredential() {
        return true;
    }
    /** Applies the non-secret settings of the connector (for example a source system name or a page size). */
    void configure(Map<String, String> settings);
    /** Checks that the source is reachable with the credential; throws {@link ConnectionFailure} when it is not (retried with backoff). */
    void testConnection(ConnectorCredential credential) throws ConnectionFailure;
    /**
     * Extracts the next batch of the tenant's records after the checkpoint ({@code null} on the first run). The batch's next checkpoint is committed together with
     * the batch's events, so a run that stops resumes after the last committed batch. Throws {@link ConnectionFailure} for a failure
     * that a retry can cure.
     */
    Batch extract(String tenantId, ConnectorCredential credential, String checkpoint) throws ConnectionFailure;
    /** Called once when a run ends, with its outcome and counts. */
    default void onRunCompleted(RunSummary run) {
    }
    /** A batch of legacy records and the checkpoint after it; {@code last} is true when the source has nothing more. */
    record Batch(List<LegacyRecord> records, String nextCheckpoint, boolean last) {
        public Batch {
            records = List.copyOf(records);
            if (nextCheckpoint == null || nextCheckpoint.isBlank() || nextCheckpoint.length() > 1024) {
                throw new IllegalArgumentException("a batch carries a checkpoint of 1 to 1024 characters");
            }
        }
    }
    /** A failure to reach the source. Its message must never contain a credential. */
    final class ConnectionFailure extends Exception {
        public ConnectionFailure(String message) {
            super(message);
        }
    }
}
