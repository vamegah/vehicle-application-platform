package com.autoreliance.legacyintegration.layoutchange;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.ObjectInfo;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;
/**
 * The dual-write window, phase (a) of the three-phase layout change (task 7.14; design "Tenant storage onboarding and layout change",
 * ADR-021, ADR-022): while a tenant moves from its old layout to its new one, every write goes to both layouts, and every read goes to the
 * new layout and falls back to the old one when the new one does not have the object. Phase (b) is the verified background migration
 * (task 7.16) and phase (c) the flag flip and decommission ({@link LayoutChangeTransitions}).
 * <p>
 * Phase 1 scaffolding only. The one implementation is {@link RefusingDualWriteStorage}, which refuses every operation with
 * {@link LayoutChangeNotSupportedException} and an audit event. The port is deliberately not a {@code StorageProvider}: it is wired into no
 * request path, it is not a Spring bean, and no configuration value or profile enables it. A flag flip without the migration is data loss,
 * and no part of it is implemented.
 */
public interface DualWriteStorage {
    /** Writes the object under the key to the tenant's old and new layout for the role (the same key form in both). */
    ObjectInfo put(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key, Path file, String sha256);
    /** Reads the object from the new layout, or from the old one when the new one does not have it. */
    ObjectInfo get(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key, Path target, String expectedSha256);
    /** The object's metadata from the new layout, or from the old one when the new one does not have it. */
    Optional<ObjectInfo> head(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key);
    /** Deletes the object from both layouts. */
    void delete(UUID tenantId, BucketRole role, TenantLayout oldLayout, TenantLayout newLayout, String key);
}
