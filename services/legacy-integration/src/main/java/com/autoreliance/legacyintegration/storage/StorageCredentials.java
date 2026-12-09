package com.autoreliance.legacyintegration.storage;
import java.util.UUID;
/** One tenant's read-write object-store credential. {@link #toString()} never shows the secret or the access key. */
public record StorageCredentials(String accessKeyId, String secretAccessKey) {
    public StorageCredentials {
        if (accessKeyId == null || accessKeyId.isBlank() || secretAccessKey == null || secretAccessKey.isBlank()) {
            throw new IllegalArgumentException("a storage credential needs an access key id and a secret");
        }
    }
    @Override
    public String toString() {
        return "StorageCredentials[redacted]";
    }
    /** Resolves the credential of the tenant a request runs for (task 7.7b reads it from Vault and caches it for a bounded time). */
    @FunctionalInterface
    public interface Source {
        StorageCredentials forTenant(UUID tenantId);
    }
}
