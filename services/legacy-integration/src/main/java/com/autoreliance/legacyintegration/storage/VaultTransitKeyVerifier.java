package com.autoreliance.legacyintegration.storage;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.vault.core.VaultOperations;
import org.springframework.vault.support.VaultResponse;

/**
 * The Ceph RGW key check of the encryption guard (open item 6, decided by the user on 2026-12-17): Ceph RGW uses Vault Transit for SSE-KMS,
 * so a tenant's key is a Transit key and the stored {@code keyArn} value is its name, which is also what the adapter sends as the SSE key id.
 * One read of {@code <mount>/keys/<name>} per key (the mount is {@code storage.encryption.kms.vault-transit-mount}, default {@code transit}),
 * bounded by the configured timeout. The key must:
 * <ul>
 * <li>be named {@code autoreliance-<tenantId>} of the tenant it is stored for, so a tenant cannot point at another tenant's key;</li>
 * <li>exist and support both encryption and decryption;</li>
 * <li>not be {@code exportable} and not allow plaintext backup (the Ceph token policy forbids both, so either means a wrong setup).</li>
 * </ul>
 * It reads key metadata only: the legacy-integration token has {@code read} on {@code transit/keys/autoreliance-*} and no encrypt or decrypt
 * capability. Every missing or malformed field is a refusal. A failure never carries the key name or a Vault response body into its message.
 */
public final class VaultTransitKeyVerifier implements KmsKeyVerifier, AutoCloseable {
    /** The key of a tenant is named {@code autoreliance-<tenantId>}. */
    public static final String KEY_PREFIX = "autoreliance-";

    private final VaultOperations vault;
    private final String mount;
    private final Duration timeout;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "vault-transit-key-check");
        t.setDaemon(true);
        return t;
    });

    public VaultTransitKeyVerifier(VaultOperations vault, EncryptionSettings settings) {
        this.vault = vault;
        this.mount = settings.transitMount();
        this.timeout = settings.kmsTimeout();
    }

    /** The key name of a tenant. */
    public static String keyName(UUID tenant) {
        return KEY_PREFIX + tenant;
    }

    @Override
    public void verify(String keyId) {
        throw new IllegalStateException("a Vault Transit key check needs the tenant the key is stored for");
    }

    @Override
    public void verify(UUID tenant, String keyId) {
        if (!keyName(tenant).equals(keyId)) {
            throw new IllegalStateException("the stored key name is not autoreliance-<tenantId> of this tenant");
        }
        VaultResponse response = read(mount + "/keys/" + keyId);
        Map<String, Object> data = response == null ? null : response.getData();
        if (data == null || data.isEmpty()) {
            throw new IllegalStateException("the Transit key does not exist");
        }
        requireTrue(data, "supports_encryption", "the Transit key does not support encryption");
        requireTrue(data, "supports_decryption", "the Transit key does not support decryption");
        requireFalse(data, "exportable", "the Transit key is exportable");
        requireFalse(data, "allow_plaintext_backup", "the Transit key allows plaintext backup");
    }

    private VaultResponse read(String path) {
        Future<VaultResponse> future = executor.submit(() -> vault.read(path));
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new IllegalStateException("the Transit key read timed out");
        } catch (ExecutionException e) {
            throw new IllegalStateException("the Transit key read failed (" + e.getCause().getClass().getSimpleName() + ")");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            throw new IllegalStateException("the Transit key read was interrupted");
        }
    }

    private static void requireTrue(Map<String, Object> data, String field, String message) {
        if (!Boolean.TRUE.equals(data.get(field))) {
            throw new IllegalStateException(message);
        }
    }

    private static void requireFalse(Map<String, Object> data, String field, String message) {
        if (!Boolean.FALSE.equals(data.get(field))) {
            throw new IllegalStateException(message + " or the field is missing");
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
