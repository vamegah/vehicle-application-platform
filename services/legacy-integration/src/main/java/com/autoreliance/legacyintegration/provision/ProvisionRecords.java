package com.autoreliance.legacyintegration.provision;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import java.util.UUID;
/**
 * The provisioning record and the audit events of {@code storage-provision} (task 7.12b), implemented over the context's own schema and
 * outbox ({@link JdbcProvisionRecords}).
 */
public interface ProvisionRecords {
    /** What one first provisioning produced. */
    record Provisioned(TenantLayout layout, String rawBucket, String textBucket, String operator) {
    }
    /** Whether the tenant's provisioning was recorded (its audit event was emitted). */
    boolean recorded(UUID tenantId);
    /**
     * Writes the {@code storage_provisioning} row and its {@code audit.event.recorded} event ({@code storage.dedicated-provisioned}) in one
     * tenant transaction. Returns false, and writes nothing, when a row already exists (a concurrent run recorded it first).
     */
    boolean record(Provisioned provisioned);
    /** Records one {@code storage.layout-refused} event for a refused provisioning. */
    void refused(TenantLayout layout, String code, String message);
}
