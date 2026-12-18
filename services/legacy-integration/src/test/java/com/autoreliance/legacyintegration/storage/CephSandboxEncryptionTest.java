package com.autoreliance.legacyintegration.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.core.VaultTemplate;

/**
 * The Ceph RGW half of the pre-production storage checklist for SSE-KMS (open items 6 and 7): the Vault Transit key check, the {@code prod}
 * guard with the {@code vault-transit} provider, and a put through the adapter to a real RGW configured with
 * {@code rgw_crypt_s3_kms_backend = vault} and the Transit engine. It is OFF unless {@code AUTORELIANCE_CEPH_SANDBOX=1}; CI never sets it.
 * It needs {@code AUTORELIANCE_CEPH_ENDPOINT} (https), {@code AUTORELIANCE_CEPH_VAULT_ADDR} and {@code AUTORELIANCE_CEPH_VAULT_TOKEN} (a
 * token with the legacy-integration policy), the RGW credential of tenant A's legacy-integration user in
 * {@code AUTORELIANCE_CEPH_LI_A_KEY} and {@code _SECRET}, the bucket {@code autoreliance-text-dev}, and Transit keys
 * {@code autoreliance-<tenantId>} for tenants A and B. It writes one small fictional object under tenant A's text prefix and deletes it.
 */
@EnabledIfEnvironmentVariable(named = "AUTORELIANCE_CEPH_SANDBOX", matches = "1")
class CephSandboxEncryptionTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");

    static String env(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is required when AUTORELIANCE_CEPH_SANDBOX=1");
        }
        return value;
    }

    static EncryptionSettings transit() {
        return new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null, null, Duration.ofSeconds(10),
                EncryptionSettings.Provider.VAULT_TRANSIT, null);
    }

    static VaultTemplate vault() {
        return new VaultTemplate(VaultEndpoint.from(URI.create(env("AUTORELIANCE_CEPH_VAULT_ADDR"))), new TokenAuthentication(env("AUTORELIANCE_CEPH_VAULT_TOKEN")));
    }

    StorageSecrets secrets(String keyForB) {
        return new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return new StorageSettings(URI.create(env("AUTORELIANCE_CEPH_ENDPOINT")), "us-east-1", true);
            }

            @Override
            public StorageCredentials credential(UUID tenantId) {
                return new StorageCredentials(env("AUTORELIANCE_CEPH_LI_A_KEY"), env("AUTORELIANCE_CEPH_LI_A_SECRET"));
            }

            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return null;
            }

            @Override
            public String kmsKeyArn(UUID tenantId) {
                return tenantId.equals(A) ? VaultTransitKeyVerifier.keyName(A) : keyForB;
            }

            @Override
            public String sharedKmsKeyArn() {
                return null;
            }
        };
    }

    @Test
    void theTransitKeyCheckAcceptsEachTenantsOwnKeyAndRefusesAnotherTenantsKey() {
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(vault(), transit())) {
            assertThatCode(() -> verifier.verify(A, VaultTransitKeyVerifier.keyName(A))).doesNotThrowAnyException();
            assertThatCode(() -> verifier.verify(B, VaultTransitKeyVerifier.keyName(B))).doesNotThrowAnyException();
            assertThatThrownBy(() -> verifier.verify(A, VaultTransitKeyVerifier.keyName(B))).isInstanceOf(IllegalStateException.class);
            UUID unknown = UUID.fromString("99999999-9999-4999-8999-999999999999");
            assertThatThrownBy(() -> verifier.verify(unknown, VaultTransitKeyVerifier.keyName(unknown))).hasMessageContaining("does not exist");
        }
    }

    @Test
    void theProdGuardStartsWithTheTransitKeysAndRefusesAKeyOfAnotherTenant() {
        assertThatCode(() -> EncryptionGuard.check(true, transit(), List.of(A, B), secrets(VaultTransitKeyVerifier.keyName(B)),
                () -> new VaultTransitKeyVerifier(vault(), transit()))).doesNotThrowAnyException();
        assertThatThrownBy(() -> EncryptionGuard.check(true, transit(), List.of(A, B), secrets(VaultTransitKeyVerifier.keyName(A)),
                () -> new VaultTransitKeyVerifier(vault(), transit()))).isInstanceOf(EncryptionGuard.Refused.class).hasMessageContaining("tenant " + B);
    }

    @Test
    void aPutToRgwIsEncryptedWithTheTenantsTransitKeyAndTheAdapterAcceptsRgwsAnswer(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("fictional.txt"), "FICTIONAL sandbox text. Not real data.");
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
        LayoutResolver layouts = new LayoutResolver("dev", List.of(A), t -> null, Clock.systemUTC());
        StorageSecrets secrets = secrets(VaultTransitKeyVerifier.keyName(B));
        TenantKeys keys = new TenantKeys(transit(), Map.of(A, VaultTransitKeyVerifier.keyName(A)));
        try (S3StorageProvider provider = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, secrets.settings(), layouts, secrets::credential, keys)) {
            ObjectLocation location = provider.locate(A, BucketRole.TEXT,
                    ObjectKeys.text(A, UUID.nameUUIDFromBytes("ceph-sandbox".getBytes(StandardCharsets.UTF_8)), sha));
            try {
                // The adapter deletes the object and fails the put unless RGW confirms aws:kms with this tenant's key.
                ObjectInfo info = provider.put(A, BucketRole.TEXT, location, file, sha);
                assertThat(info.sha256()).isEqualTo(sha);
                Path back = dir.resolve("back.txt");
                provider.get(A, BucketRole.TEXT, location, back, sha);
                assertThat(Files.readString(back)).isEqualTo("FICTIONAL sandbox text. Not real data.");
            } finally {
                provider.delete(A, BucketRole.TEXT, location);
            }
        }
    }
}
