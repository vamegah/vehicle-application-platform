package com.autoreliance.legacyintegration.storage;
import java.util.Map;
import java.util.UUID;
/**
 * The SSE-KMS key of each tenant (task 7.10), resolved once at initialization from {@code kv/tenants/<tenantId>/storage/kms} (per-tenant)
 * or {@code kv/platform/storage/kms} (shared) and cached for the process lifetime, like the layout: Vault is never read on the request path,
 * and a key change takes effect after a restart. Under mode {@code none} nothing is encrypted. A tenant whose key did not resolve is refused
 * on every put ({@code KMS_KEY_UNRESOLVED}) before any request is sent; under {@code prod} it never gets that far, because the guard refuses
 * to start. A key id is an identifier, not a secret, but it is never written to a log or an error message.
 */
public final class TenantKeys {
    public static final TenantKeys NONE = new TenantKeys(EncryptionSettings.NONE, Map.of());
    private final EncryptionSettings settings;
    private final Map<UUID, String> keys;
    public TenantKeys(EncryptionSettings settings, Map<UUID, String> keys) {
        this.settings = settings;
        this.keys = Map.copyOf(keys);
    }
    public boolean encrypts() {
        return settings.encrypts();
    }
    /** The tenant's key id; {@link StorageException.Refused} {@code KMS_KEY_UNRESOLVED} when it has none. Only called under sse-kms. */
    public String keyFor(UUID tenant) {
        String key = keys.get(tenant);
        if (key == null) {
            throw new StorageException.Refused("KMS_KEY_UNRESOLVED", "the tenant's SSE-KMS key could not be resolved at initialization; nothing is written");
        }
        return key;
    }
    int size() {
        return keys.size();
    }
}
