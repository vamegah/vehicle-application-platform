package com.autoreliance.legacyintegration.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.springframework.vault.core.VaultOperations;
import org.springframework.vault.support.VaultResponse;

/**
 * Open item 6: the Ceph RGW key check through Vault Transit, against a stub of the Vault read. The key must be named
 * {@code autoreliance-<tenantId>} of its own tenant, exist, support encryption and decryption, and be neither exportable nor allow plaintext
 * backup; a missing field, a read error, and a slow read are refusals; no failure carries the key name. Tenants and keys are fictional.
 */
class VaultTransitKeyVerifierTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final EncryptionSettings TRANSIT = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null,
            null, Duration.ofMillis(400), EncryptionSettings.Provider.VAULT_TRANSIT, null);

    final List<String> reads = new ArrayList<>();

    static Map<String, Object> goodKey() {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "aes256-gcm96");
        data.put("supports_encryption", true);
        data.put("supports_decryption", true);
        data.put("exportable", false);
        data.put("allow_plaintext_backup", false);
        return data;
    }

    VaultOperations vault(Function<String, VaultResponse> read) {
        return (VaultOperations) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {VaultOperations.class}, (proxy, method, args) -> {
            if (method.getName().equals("read") && args != null && args.length == 1 && args[0] instanceof String path) {
                reads.add(path);
                return read.apply(path);
            }
            throw new UnsupportedOperationException(method.getName());
        });
    }

    static VaultResponse response(Map<String, Object> data) {
        VaultResponse r = new VaultResponse();
        r.setData(data);
        return r;
    }

    VaultTransitKeyVerifier verifierOf(Map<String, Object> data) {
        return new VaultTransitKeyVerifier(vault(path -> response(data)), TRANSIT);
    }

    static String keyOf(UUID tenant) {
        return VaultTransitKeyVerifier.keyName(tenant);
    }

    @Test
    void aTenantsOwnUsableKeyPasses() {
        try (VaultTransitKeyVerifier verifier = verifierOf(goodKey())) {
            assertThatCode(() -> verifier.verify(A, keyOf(A))).doesNotThrowAnyException();
        }
        assertThat(reads).containsExactly("transit/keys/autoreliance-" + A);
    }

    @Test
    void theConfiguredMountIsRead() {
        EncryptionSettings custom = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null, null,
                Duration.ofSeconds(1), EncryptionSettings.Provider.VAULT_TRANSIT, "ceph/transit");
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(vault(path -> response(goodKey())), custom)) {
            verifier.verify(B, keyOf(B));
        }
        assertThat(reads).containsExactly("ceph/transit/keys/autoreliance-" + B);
    }

    @Test
    void anotherTenantsKeyIsRefusedWithoutAReadAndWithoutNamingTheKey() {
        try (VaultTransitKeyVerifier verifier = verifierOf(goodKey())) {
            assertThatThrownBy(() -> verifier.verify(A, keyOf(B))).isInstanceOf(IllegalStateException.class).hasMessageContaining("autoreliance-<tenantId>")
                    .satisfies(e -> assertThat(e.getMessage()).doesNotContain(B.toString()).doesNotContain(A.toString()));
            assertThatThrownBy(() -> verifier.verify(A, "tenant-" + A)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> verifier.verify(A, " " + keyOf(A))).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> verifier.verify(A, keyOf(A).toUpperCase())).isInstanceOf(IllegalStateException.class);
        }
        assertThat(reads).isEmpty();
    }

    @Test
    void theCheckWithoutATenantIsRefused() {
        try (VaultTransitKeyVerifier verifier = verifierOf(goodKey())) {
            assertThatThrownBy(() -> verifier.verify(keyOf(A))).isInstanceOf(IllegalStateException.class).hasMessageContaining("needs the tenant");
        }
        assertThat(reads).isEmpty();
    }

    @Test
    void aMissingKeyIsRefused() {
        try (VaultTransitKeyVerifier none = new VaultTransitKeyVerifier(vault(path -> null), TRANSIT);
                VaultTransitKeyVerifier empty = verifierOf(Map.of())) {
            assertThatThrownBy(() -> none.verify(A, keyOf(A))).hasMessageContaining("does not exist");
            assertThatThrownBy(() -> empty.verify(A, keyOf(A))).hasMessageContaining("does not exist");
        }
    }

    @Test
    void eachBadSettingOfTheKeyIsRefused() {
        record Case(String field, Object value, String message) {
        }
        List<Case> cases = List.of(new Case("supports_encryption", false, "does not support encryption"),
                new Case("supports_decryption", false, "does not support decryption"), new Case("exportable", true, "is exportable"),
                new Case("allow_plaintext_backup", true, "allows plaintext backup"), new Case("supports_encryption", "true", "does not support encryption"),
                new Case("exportable", "false", "is exportable or the field is missing"));
        for (Case c : cases) {
            Map<String, Object> data = goodKey();
            data.put(c.field(), c.value());
            try (VaultTransitKeyVerifier verifier = verifierOf(data)) {
                assertThatThrownBy(() -> verifier.verify(A, keyOf(A))).as(c.field() + "=" + c.value()).hasMessageContaining(c.message());
            }
        }
    }

    @Test
    void aFieldThatIsMissingIsRefused() {
        for (String field : List.of("supports_encryption", "supports_decryption", "exportable", "allow_plaintext_backup")) {
            Map<String, Object> data = goodKey();
            data.remove(field);
            try (VaultTransitKeyVerifier verifier = verifierOf(data)) {
                assertThatThrownBy(() -> verifier.verify(A, keyOf(A))).as("missing " + field).isInstanceOf(IllegalStateException.class);
            }
        }
    }

    @Test
    void aReadErrorIsRefusedByClassOnly() {
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(vault(path -> {
            throw new IllegalArgumentException("secret detail of " + path + " with token s.fictional");
        }), TRANSIT)) {
            assertThatThrownBy(() -> verifier.verify(A, keyOf(A))).isInstanceOf(IllegalStateException.class)
                    .hasMessage("the Transit key read failed (IllegalArgumentException)");
        }
    }

    @Test
    void aSlowReadIsRefusedWithinTheTimeout() {
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(vault(path -> {
            try {
                Thread.sleep(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return response(goodKey());
        }), TRANSIT)) {
            long start = System.nanoTime();
            assertThatThrownBy(() -> verifier.verify(A, keyOf(A))).hasMessageContaining("timed out");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }
}
