package com.autoreliance.legacyintegration.storageconfig;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;
/**
 * The committed-metadata half of the Phase 1 dedicated-bucket restriction (task 7.7b): whether the tenant has a {@code document} row in the
 * shared raw bucket or a {@code document_extraction} row in the shared text bucket. Rows in the tenant's dedicated buckets are the new
 * layout and do not count. Read in a tenant transaction, so row-level security applies.
 */
public final class JdbcStoredMetadata implements StorageInitializer.StoredMetadata {
    private final TenantTransactions tx;
    public JdbcStoredMetadata(DataSource dataSource) {
        this.tx = new TenantTransactions(dataSource);
    }
    @Override
    public boolean hasCommittedObjects(UUID tenantId, String sharedRawBucket, String sharedTextBucket) {
        try {
            return tx.inTenant(tenantId.toString(), c -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT EXISTS (SELECT 1 FROM legacy_integration.document WHERE tenant_id = ? "
                        + "AND object_bucket = ?) OR EXISTS (SELECT 1 FROM legacy_integration.document_extraction WHERE tenant_id = ? "
                        + "AND text_object_bucket = ?)")) {
                    ps.setObject(1, tenantId);
                    ps.setString(2, sharedRawBucket);
                    ps.setObject(3, tenantId);
                    ps.setString(4, sharedTextBucket);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        return rs.getBoolean(1);
                    }
                }
            });
        } catch (SQLException e) {
            throw new IllegalStateException("storage: the committed metadata of tenant " + tenantId + " could not be read", e);
        }
    }
}
