package com.autoreliance.legacyintegration.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Open item 6: the encryption guard with the Vault Transit provider (Ceph RGW). The guard hands each key to the verifier with the tenant it is
 * stored for, so a key of another tenant is refused under {@code prod}; the refusal names the tenant and never the key; and the verifier is
 * closed after the check. A verifier that ignores the tenant keeps working through the default method. Tenants and keys are fictional.
 */
class EncryptionGuardVaultTransitTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final EncryptionSettings TRANSIT = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null,
            null, Duration.ofSeconds(5), EncryptionSettings.Provider.VAULT_TRANSIT, null);

    final Map<UUID, String> stored = new HashMap<>();

    StorageSecrets secrets() {
        return new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return new StorageSettings(URI.create("http://127.0.0.1:9"), "ceph", true);
            }

            @Override
            public StorageCredentials credential(UUID tenantId) {
                return new StorageCredentials("FICTIONAL-KEY", "FICTIONAL-SECRET");
            }

            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return null;
            }

            @Override
            public String kmsKeyArn(UUID tenantId) {
                return stored.get(tenantId);
            }

            @Override
            public String sharedKmsKeyArn() {
                return null;
            }
        };
    }

    /** A verifier with the real tenant binding of the Vault Transit check, without Vault: the key must be autoreliance-<tenantId>. */
    static final class Recording implements KmsKeyVerifier, AutoCloseable {
        final List<String> calls = new ArrayList<>();
        boolean closed;

        @Override
        public void verify(String keyId) {
            throw new IllegalStateException("needs the tenant");
        }

        @Override
        public void verify(UUID tenant, String keyId) {
            calls.add(tenant + " " + keyId);
            if (!VaultTransitKeyVerifier.keyName(tenant).equals(keyId)) {
                throw new IllegalStateException("the stored key name is not autoreliance-<tenantId> of this tenant, got " + keyId);
            }
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    @Test
    void eachKeyIsVerifiedForTheTenantItIsStoredFor() {
        stored.put(A, VaultTransitKeyVerifier.keyName(A));
        stored.put(B, VaultTransitKeyVerifier.keyName(B));
        Recording verifier = new Recording();
        TenantKeys keys = EncryptionGuard.check(true, TRANSIT, List.of(A, B), secrets(), () -> verifier);
        assertThat(verifier.calls).containsExactly(A + " autoreliance-" + A, B + " autoreliance-" + B);
        assertThat(keys.keyFor(A)).isEqualTo("autoreliance-" + A);
        assertThat(verifier.closed).isTrue();
    }

    @Test
    void aKeyStoredForTheWrongTenantRefusesTheStartAndTheMessageNamesTheTenantNotTheKey() {
        stored.put(A, VaultTransitKeyVerifier.keyName(A));
        stored.put(B, VaultTransitKeyVerifier.keyName(A));
        Recording verifier = new Recording();
        assertThatThrownBy(() -> EncryptionGuard.check(true, TRANSIT, List.of(A, B), secrets(), () -> verifier)).isInstanceOf(EncryptionGuard.Refused.class)
                .hasMessageContaining("tenant " + B).satisfies(e -> assertThat(e.getMessage()).doesNotContain("autoreliance-" + A));
        assertThat(verifier.closed).isTrue();
    }

    @Test
    void aVerifierThatIgnoresTheTenantStillWorksThroughTheDefaultMethod() {
        stored.put(A, "any-key");
        List<String> seen = new ArrayList<>();
        KmsKeyVerifier plain = seen::add;
        assertThatCode(() -> EncryptionGuard.check(true, TRANSIT, List.of(A), secrets(), () -> plain)).doesNotThrowAnyException();
        assertThat(seen).containsExactly("any-key");
    }

    @Test
    void outsideProdNothingIsVerifiedAndTheVerifierIsNeverCreated() {
        stored.put(A, "autoreliance-wrong");
        EncryptionGuard.check(false, TRANSIT, List.of(A), secrets(), () -> {
            throw new AssertionError("the verifier is created only under prod");
        });
    }
}
