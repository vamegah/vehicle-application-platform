package com.autoreliance.legacyintegration.provision;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import com.autoreliance.legacyintegration.storageconfig.VaultStorageSecrets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.vault.core.VaultOperations;
import org.springframework.vault.core.VaultVersionedKeyValueOperations;
import org.springframework.vault.support.Versioned;
/**
 * {@link ProvisionSecrets} over Vault KV version 2 at mount {@code kv} (task 7.12b). The settings and the layout entry are read as the
 * services read them ({@link VaultStorageSecrets}); the admin credential and the two tenant credentials are read and written here. An
 * error names the path kind, never a value.
 */
public final class VaultProvisionSecrets implements ProvisionSecrets {
    private static final Set<String> ROLES = Set.of(LEGACY_INTEGRATION, DATA_READINESS);
    private final VaultVersionedKeyValueOperations kv;
    private final VaultStorageSecrets storage;
    public VaultProvisionSecrets(VaultOperations vault) {
        this.kv = vault.opsForVersionedKeyValue(VaultStorageSecrets.MOUNT);
        this.storage = new VaultStorageSecrets(vault);
    }
    @Override
    public Map<String, String> admin() {
        return strings(kv.get("platform/storage/admin"), "storage admin");
    }
    @Override
    public StorageSettings settings() {
        return storage.settings();
    }
    @Override
    public LayoutResolver.Entry layout(UUID tenantId) {
        return storage.layout(tenantId);
    }
    @Override
    public StorageCredentials credential(UUID tenantId, String role) {
        Map<String, String> f = strings(kv.get(path(tenantId, role)), "storage credential");
        return f == null || f.get("accessKeyId") == null || f.get("secretAccessKey") == null ? null
                : new StorageCredentials(f.get("accessKeyId"), f.get("secretAccessKey"));
    }
    @Override
    public void writeCredential(UUID tenantId, String role, StorageCredentials credential) {
        kv.put(path(tenantId, role), Map.of("accessKeyId", credential.accessKeyId(), "secretAccessKey", credential.secretAccessKey()));
    }
    private static String path(UUID tenantId, String role) {
        if (!ROLES.contains(role)) {
            throw new IllegalArgumentException("not a storage role");
        }
        return "tenants/" + tenantId + "/storage/" + role;
    }
    private static Map<String, String> strings(Versioned<Map<String, Object>> secret, String kind) {
        if (secret == null || !secret.hasData() || secret.getData().isEmpty()) {
            return null;
        }
        Map<String, String> fields = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : secret.getData().entrySet()) {
            if (!(e.getValue() instanceof String value)) {
                throw new IllegalStateException("a " + kind + " field is not a string");
            }
            fields.put(e.getKey(), value);
        }
        return fields;
    }
}
