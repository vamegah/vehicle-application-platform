package com.autoreliance.legacyintegration.storage;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
/**
 * The encryption startup guard and per-tenant key resolution (task 7.10, Req 3.20; decided by the user on 2026-12-10). It runs during
 * adapter initialization, before the adapter exists, so a refusal fails the Spring context and the process exits non-zero before it accepts
 * work. Under the {@code prod} profile it refuses to start when the mode is not {@code sse-kms}, when the key strategy is not
 * {@code per-tenant}, when any tenant of the registry has no key, or when a key cannot be verified ({@code DescribeKey} fails, times out, or
 * the key is not enabled). It fails closed: an exception while evaluating any condition is a refusal. The refusal names the condition and
 * the tenant, never the key id. Outside {@code prod} it resolves what it can: a tenant without a key starts and is refused on every put.
 */
public final class EncryptionGuard {
    private static final Logger LOG = LoggerFactory.getLogger(EncryptionGuard.class);
    /** Thrown when the guard refuses to start. */
    public static final class Refused extends IllegalStateException {
        Refused(String condition) {
            super("storage encryption guard refused to start: " + condition);
        }
    }
    private EncryptionGuard() {
    }
    /**
     * Resolves the tenant keys and, under {@code prod}, enforces the start conditions. {@code verifier} is created only when keys must be
     * verified (production, sse-kms).
     */
    public static TenantKeys check(boolean prod, EncryptionSettings settings, Collection<UUID> tenants, StorageSecrets secrets,
            Supplier<KmsKeyVerifier> verifier) {
        try {
            return evaluate(prod, settings, tenants, secrets, verifier);
        } catch (Refused refused) {
            throw refused;
        } catch (RuntimeException e) {
            if (!prod) {
                throw e;
            }
            throw new Refused("an error while evaluating the guard (" + e.getClass().getSimpleName() + ")");
        }
    }
    private static TenantKeys evaluate(boolean prod, EncryptionSettings settings, Collection<UUID> tenants, StorageSecrets secrets,
            Supplier<KmsKeyVerifier> verifier) {
        if (prod && settings.mode() != EncryptionSettings.Mode.SSE_KMS) {
            throw new Refused("storage.encryption.mode is " + settings.mode().value + "; the prod profile requires sse-kms");
        }
        if (prod && settings.keyStrategy() != EncryptionSettings.KeyStrategy.PER_TENANT) {
            throw new Refused("storage.encryption.key-strategy is " + settings.keyStrategy().value + "; the prod profile requires per-tenant");
        }
        if (!settings.encrypts()) {
            LOG.info("storage encryption: mode none, key strategy none (objects are not encrypted by the store)");
            return new TenantKeys(settings, Map.of());
        }
        Map<UUID, String> keys = new LinkedHashMap<>();
        String shared = settings.keyStrategy() == EncryptionSettings.KeyStrategy.SHARED ? secrets.sharedKmsKeyArn() : null;
        for (UUID tenant : tenants) {
            String key;
            try {
                key = settings.keyStrategy() == EncryptionSettings.KeyStrategy.SHARED ? shared : secrets.kmsKeyArn(tenant);
            } catch (RuntimeException e) {
                if (prod) {
                    throw new Refused("the SSE-KMS key of tenant " + tenant + " could not be read (" + e.getClass().getSimpleName() + ")");
                }
                LOG.warn("storage encryption: the SSE-KMS key of tenant {} could not be read; its puts are refused", tenant);
                continue;
            }
            if (key == null || key.isBlank()) {
                if (prod) {
                    throw new Refused("tenant " + tenant + " has no SSE-KMS key at kv/tenants/" + tenant + "/storage/kms");
                }
                LOG.warn("storage encryption: tenant {} has no SSE-KMS key; its puts are refused", tenant);
                continue;
            }
            keys.put(tenant, key);
        }
        if (prod) {
            KmsKeyVerifier kms = verifier.get();
            try {
                for (Map.Entry<UUID, String> e : keys.entrySet()) {
                    try {
                        kms.verify(e.getKey(), e.getValue());
                    } catch (Exception failure) {
                        throw new Refused("the SSE-KMS key of tenant " + e.getKey() + " cannot be used: " + safe(failure, e.getValue()));
                    }
                }
            } finally {
                if (kms instanceof AutoCloseable closeable) {
                    try {
                        closeable.close();
                    } catch (Exception ignored) {
                        // the verifier holds no state the process needs after startup
                    }
                }
            }
        }
        LOG.info("storage encryption: mode {}, key strategy {}, keys resolved for {} of {} tenants", settings.mode().value, settings.keyStrategy().value,
                keys.size(), tenants.size());
        return new TenantKeys(settings, keys);
    }
    /** The failure's message with the key id masked, in case a verifier puts it there. */
    private static String safe(Exception failure, String keyId) {
        String message = failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage();
        return message.replace(keyId, "<key>");
    }
}
