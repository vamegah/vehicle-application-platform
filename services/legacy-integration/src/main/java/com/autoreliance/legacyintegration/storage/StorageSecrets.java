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
}
