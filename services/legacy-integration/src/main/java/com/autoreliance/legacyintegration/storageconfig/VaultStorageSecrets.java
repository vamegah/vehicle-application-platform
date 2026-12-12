package com.autoreliance.legacyintegration.storageconfig;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageSecrets;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.vault.core.VaultOperations;
import org.springframework.vault.core.VaultVersionedKeyValueOperations;
import org.springframework.vault.support.Versioned;
/**
 * The adapter's configuration from Vault through Spring Vault (task 7.7b), KV version 2 at mount {@code kv}:
 * {@code platform/storage/settings} (endpoint, region, pathStyle), {@code tenants/<tenantId>/storage/legacy-integration} (accessKeyId,
 * secretAccessKey), and {@code tenants/<tenantId>/storage/layout} (the {@code storage.layout*} fields, with the entry's KV version), and for SSE-KMS (task 7.10)
 * {@code tenants/<tenantId>/storage/kms} and {@code platform/storage/kms} (keyArn). The
 * legacy-integration token's policy reads these paths read-only. An error names the path kind only, never a value.
 */
public final class VaultStorageSecrets implements StorageSecrets {
    public static final String MOUNT = "kv";
    private final VaultVersionedKeyValueOperations kv;
    public VaultStorageSecrets(VaultOperations vault) {
        this.kv = vault.opsForVersionedKeyValue(MOUNT);
    }
    @Override
    public StorageSettings settings() {
        Map<String, String> f = strings(read("platform/storage/settings"), "storage settings");
        if (f == null) {
            return null;
        }
        String endpoint = f.get("endpoint");
        String pathStyle = f.getOrDefault("pathStyle", "false");
        if (!pathStyle.equals("true") && !pathStyle.equals("false")) {
            throw new IllegalStateException("the storage settings pathStyle is true or false");
        }
        return new StorageSettings(endpoint == null || endpoint.isBlank() ? null : URI.create(endpoint), f.get("region"), pathStyle.equals("true"));
    }
    @Override
    public StorageCredentials credential(UUID tenantId) {
        Map<String, String> f = strings(read("tenants/" + tenantId + "/storage/legacy-integration"), "storage credential");
        return f == null ? null : new StorageCredentials(f.get("accessKeyId"), f.get("secretAccessKey"));
    }
    @Override
    public LayoutResolver.Entry layout(UUID tenantId) {
        Versioned<Map<String, Object>> entry = read("tenants/" + tenantId + "/storage/layout");
        Map<String, String> f = strings(entry, "storage layout");
        return f == null ? null : new LayoutResolver.Entry(f, entry.getVersion() == null ? null : entry.getVersion().getVersion());
    }
    @Override
    public String kmsKeyArn(UUID tenantId) {
        return keyArn(read("tenants/" + tenantId + "/storage/kms"));
    }
    @Override
    public String sharedKmsKeyArn() {
        return keyArn(read("platform/storage/kms"));
    }
    private static String keyArn(Versioned<Map<String, Object>> secret) {
        Map<String, String> f = strings(secret, "storage kms");
        return f == null ? null : f.get("keyArn");
    }
    private Versioned<Map<String, Object>> read(String path) {
        return kv.get(path);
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
