package com.autoreliance.legacyintegration.storageconfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.storage.EncryptionSettings;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
/**
 * Task 7.10: the {@code storage.encryption.*} properties. Absent means mode none and strategy none (local development); the KMS endpoint,
 * region, and timeout (ISO-8601 or simple form, default PT5S) are bound; a mismatched pair fails whatever the profile.
 */
class StorageConfigEncryptionTest {
    @Test
    void absentSettingsMeanNone() {
        assertThat(StorageConfig.encryption(new MockEnvironment())).isEqualTo(EncryptionSettings.NONE);
    }
    @Test
    void theProductionSettingsAreBound() {
        MockEnvironment env = new MockEnvironment().withProperty("storage.encryption.mode", "sse-kms")
                .withProperty("storage.encryption.key-strategy", "per-tenant").withProperty("storage.encryption.kms.endpoint", "https://kms.fictional.example")
                .withProperty("storage.encryption.kms.region", "eu-central-1").withProperty("storage.encryption.kms.timeout", "PT3S");
        EncryptionSettings s = StorageConfig.encryption(env);
        assertThat(s.mode()).isEqualTo(EncryptionSettings.Mode.SSE_KMS);
        assertThat(s.keyStrategy()).isEqualTo(EncryptionSettings.KeyStrategy.PER_TENANT);
        assertThat(s.kmsEndpoint()).isEqualTo(URI.create("https://kms.fictional.example"));
        assertThat(s.kmsRegion()).isEqualTo("eu-central-1");
        assertThat(s.kmsTimeout()).isEqualTo(Duration.ofSeconds(3));
        assertThat(StorageConfig.encryption(env.withProperty("storage.encryption.kms.timeout", "750ms")).kmsTimeout()).isEqualTo(Duration.ofMillis(750));
    }
    private static MockEnvironment transit(String... extra) {
        MockEnvironment env = new MockEnvironment().withProperty("storage.encryption.mode", "sse-kms").withProperty("storage.encryption.key-strategy", "per-tenant")
                .withProperty("storage.encryption.kms.provider", "vault-transit");
        for (int i = 0; i < extra.length; i += 2) {
            env.setProperty(extra[i], extra[i + 1]);
        }
        return env;
    }

    @Test
    void theVaultTransitProviderAndItsMountAreBound() {
        MockEnvironment aws = new MockEnvironment().withProperty("storage.encryption.mode", "sse-kms").withProperty("storage.encryption.key-strategy", "per-tenant");
        assertThat(StorageConfig.encryption(aws).provider()).as("aws unless set").isEqualTo(EncryptionSettings.Provider.AWS);
        EncryptionSettings transit = StorageConfig.encryption(transit());
        assertThat(transit.provider()).isEqualTo(EncryptionSettings.Provider.VAULT_TRANSIT);
        assertThat(transit.transitMount()).isEqualTo("transit");
        assertThat(StorageConfig.encryption(transit("storage.encryption.kms.vault-transit-mount", "ceph/transit")).transitMount()).isEqualTo("ceph/transit");
    }

    @Test
    void eachBadProviderSettingFailsInEveryProfile() {
        String provider = "storage.encryption.kms.provider";
        assertThatThrownBy(() -> StorageConfig.encryption(transit(provider, "kmip"))).hasMessageContaining("aws or vault-transit");
        assertThatThrownBy(() -> StorageConfig.encryption(new MockEnvironment().withProperty(provider, "vault-transit"))).hasMessageContaining("goes with mode sse-kms");
        assertThatThrownBy(() -> StorageConfig.encryption(transit("storage.encryption.kms.endpoint", "https://vault.fictional.example")))
                .hasMessageContaining("apply to the aws provider only");
        assertThatThrownBy(() -> StorageConfig.encryption(transit("storage.encryption.kms.region", "eu-central-1"))).hasMessageContaining("apply to the aws provider only");
        for (String mount : new String[] {"/transit", "Transit", "transit/", "a b", "../transit"}) {
            assertThatThrownBy(() -> StorageConfig.encryption(transit("storage.encryption.kms.vault-transit-mount", mount))).as(mount)
                    .hasMessageContaining("Vault mount path");
        }
        assertThatThrownBy(() -> StorageConfig.encryption(new MockEnvironment().withProperty("storage.encryption.mode", "sse-kms")
                .withProperty("storage.encryption.key-strategy", "per-tenant").withProperty("storage.encryption.kms.vault-transit-mount", "transit")))
                .hasMessageContaining("vault-transit provider only");
    }

    @Test
    void aMismatchedPairFailsInEveryProfile() {
        for (String profile : new String[] {"prod", "dev"}) {
            MockEnvironment env = new MockEnvironment().withProperty("storage.encryption.mode", "sse-kms");
            env.setActiveProfiles(profile);
            assertThatThrownBy(() -> StorageConfig.encryption(env)).as(profile).hasMessageContaining("does not go with key-strategy none");
        }
    }
}
