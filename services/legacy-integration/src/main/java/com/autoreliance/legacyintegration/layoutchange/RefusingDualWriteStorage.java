package com.autoreliance.legacyintegration.layoutchange;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.ObjectInfo;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
/**
 * The Phase 1 {@link DualWriteStorage} (task 7.14): every operation fails closed. It touches no store, reads no Vault value, and records one
 * {@code storage.layout-change-refused} audit event, then throws {@link LayoutChangeNotSupportedException}
 * ({@code NOT_IMPLEMENTED_IN_PHASE_1}) naming the tenant, the operation, and the missing migration path. Nothing succeeds silently.
 */
public final class RefusingDualWriteStorage implements DualWriteStorage {
    private final LayoutChangeAudit audit;
    public RefusingDualWriteStorage(LayoutChangeAudit audit) {
        this.audit = Objects.requireNonNull(audit);
    }
    @Override
    public ObjectInfo put(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key, Path file, String sha256) {
        throw refuse(tenantId, "dual-write put");
    }
    @Override
    public ObjectInfo get(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key, Path target,
            String expectedSha256) {
        throw refuse(tenantId, "dual-write get");
    }
    @Override
    public Optional<ObjectInfo> head(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key) {
        throw refuse(tenantId, "dual-write head");
    }
    @Override
    public void delete(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key) {
        throw refuse(tenantId, "dual-write delete");
    }
    private LayoutChangeNotSupportedException refuse(UUID tenantId, String operation) {
        return LayoutChangeAudit.refuse(audit, new LayoutChangeNotSupportedException(tenantId,
                LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1, operation));
    }
}
