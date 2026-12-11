package com.autoreliance.legacyintegration.storage;
/**
 * Checks that an SSE-KMS key can be used (task 7.10): reachable within the configured timeout, and enabled. The Phase 1 implementation is
 * AWS KMS ({@link AwsKmsKeyVerifier}). A Ceph RGW key check (Vault Transit or KMIP) is not implemented, so a {@code prod} start against
 * Ceph RGW with SSE-KMS is refused until it is (decided by the user on 2026-12-10).
 */
@FunctionalInterface
public interface KmsKeyVerifier {
    /** Returns normally when the key is usable; throws when it is not, or when the check itself fails. */
    void verify(String keyId) throws Exception;
}
