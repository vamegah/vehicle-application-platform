package com.autoreliance.legacyintegration.provision;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import java.util.Map;
import java.util.UUID;
/**
 * What {@code storage-provision} reads from and writes to Vault (task 7.12b), with the {@code storage-provision} token: the admin credential
 * {@code kv/platform/storage/admin} (backend, adminUrl, adminToken), the backend settings, the tenant's layout entry, and the tenant's two
 * storage credentials {@code kv/tenants/<tenantId>/storage/legacy-integration} and {@code .../data-readiness}, the only paths it writes.
 */
public interface ProvisionSecrets {
    /** The two roles whose credential the command writes, and the Vault path segment of each. */
    String LEGACY_INTEGRATION = "legacy-integration";
    String DATA_READINESS = "data-readiness";
    /** The admin credential fields, or null when none is stored. */
    Map<String, String> admin();
    StorageSettings settings();
    LayoutResolver.Entry layout(UUID tenantId);
    /** The tenant's stored credential of the role, or null when none is stored. */
    StorageCredentials credential(UUID tenantId, String role);
    void writeCredential(UUID tenantId, String role, StorageCredentials credential);
}
