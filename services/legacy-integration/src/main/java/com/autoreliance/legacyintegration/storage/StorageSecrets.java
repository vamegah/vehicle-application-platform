package com.autoreliance.legacyintegration.storage;
import java.util.UUID;
/**
 * Where the adapter's deploy-time configuration comes from (task 7.7b): Vault in every profile ({@code VaultStorageSecrets}), a counting
 * fake in tests. {@link #settings()} and {@link #layout(UUID)} are read once at initialization; {@link #credential(UUID)} is read at
 * initialization and again only when the cached credential expires.
 */
public interface StorageSecrets {
    /** {@code kv/platform/storage/settings}: endpoint, region, path-style flag. */
    StorageSettings settings();
    /** {@code kv/tenants/<tenantId>/storage/legacy-integration}: the tenant's read-write credential, or null when none is stored. */
    StorageCredentials credential(UUID tenantId);
    /** {@code kv/tenants/<tenantId>/storage/layout}: the layout entry and its KV version, or null when none is stored (shared). */
    LayoutResolver.Entry layout(UUID tenantId);
    /**
     * {@code kv/tenants/<tenantId>/storage/kms} field {@code keyArn}: the tenant's SSE-KMS key ARN, or null when none is stored (task 7.10).
     * Read once at initialization, only under {@code storage.encryption.key-strategy=per-tenant}.
     */
    default String kmsKeyArn(UUID tenantId) {
        return null;
    }
    /**
     * {@code kv/platform/storage/kms} field {@code keyArn}: the shared SSE-KMS key ARN, or null when none is stored (task 7.10). Read once
     * at initialization, only under {@code storage.encryption.key-strategy=shared}, which the {@code prod} profile refuses.
     */
    default String sharedKmsKeyArn() {
        return null;
    }
}
