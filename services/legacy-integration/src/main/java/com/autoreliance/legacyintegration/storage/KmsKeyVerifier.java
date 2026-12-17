package com.autoreliance.legacyintegration.storage;

import java.util.UUID;
/**
 * Checks that an SSE-KMS key can be used (task 7.10): reachable within the configured timeout, and enabled. The Phase 1 implementation is
 * AWS KMS ({@link AwsKmsKeyVerifier}). Open item 6 (decided by the user on 2026-12-17) adds the Ceph RGW check through Vault Transit
 * ({@link VaultTransitKeyVerifier}), selected by {@code storage.encryption.kms.provider}; KMIP and Barbican are not implemented.
 */
@FunctionalInterface
public interface KmsKeyVerifier {
    /** Returns normally when the key is usable; throws when it is not, or when the check itself fails. */
    void verify(String keyId) throws Exception;

    /** The check for the key stored for a tenant; the default ignores the tenant. A verifier that binds a key to its tenant overrides it. */
    default void verify(UUID tenant, String keyId) throws Exception {
        verify(keyId);
    }
}
