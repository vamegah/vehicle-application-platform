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
    @Test
    void aMismatchedPairFailsInEveryProfile() {
        for (String profile : new String[] {"prod", "dev"}) {
            MockEnvironment env = new MockEnvironment().withProperty("storage.encryption.mode", "sse-kms");
            env.setActiveProfiles(profile);
            assertThatThrownBy(() -> StorageConfig.encryption(env)).as(profile).hasMessageContaining("does not go with key-strategy none");
        }
    }
}
