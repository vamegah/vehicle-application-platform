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

/**
 * The AWS half of the pre-production storage checklist (open item 7): the SSE-KMS path against a real AWS account and the real shared dev
 * buckets, with the default AWS credential chain. It is OFF unless {@code AUTORELIANCE_AWS_SANDBOX=1}; CI never sets it. It needs
 * {@code AUTORELIANCE_SANDBOX_KMS_KEY_A} and {@code _B} (ARNs of two enabled symmetric keys), {@code AUTORELIANCE_SANDBOX_KMS_KEY_PENDING}
 * (the ARN of a key scheduled for deletion), the buckets {@code autoreliance-raw-dev} and {@code autoreliance-text-dev}, and credentials
 * that may use them. It writes one small fictional object per tenant under that tenant's {@code text} prefix and deletes it. Never run it
 * against an account that holds real data. Region {@code AUTORELIANCE_SANDBOX_REGION} (default us-east-1).
 */
@EnabledIfEnvironmentVariable(named = "AUTORELIANCE_AWS_SANDBOX", matches = "1")
class AwsSandboxEncryptionTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final String REGION = System.getenv().getOrDefault("AUTORELIANCE_SANDBOX_REGION", "us-east-1");
    static String keyA() {
        return required("AUTORELIANCE_SANDBOX_KMS_KEY_A");
    }
    static String keyB() {
        return required("AUTORELIANCE_SANDBOX_KMS_KEY_B");
    }
    static String keyPending() {
        return required("AUTORELIANCE_SANDBOX_KMS_KEY_PENDING");
    }

    static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is required when AUTORELIANCE_AWS_SANDBOX=1");
        }
        return value;
    }

    static EncryptionSettings settings() {
        return new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null, REGION, Duration.ofSeconds(10));
    }

    static String bareKeyId(String arn) {
        return arn.substring(arn.lastIndexOf('/') + 1);
    }

    @Test
    void theAwsKeyCheckAcceptsTheEnabledKeysAndRefusesTheOthers() {
        try (AwsKmsKeyVerifier verifier = AwsKmsKeyVerifier.withDefaultCredentials(settings())) {
            assertThatCode(() -> verifier.verify(keyA())).doesNotThrowAnyException();
            assertThatCode(() -> verifier.verify(keyB())).doesNotThrowAnyException();
            assertThatThrownBy(() -> verifier.verify(bareKeyId(keyA()))).hasMessageContaining("not the key's ARN");
            assertThatThrownBy(() -> verifier.verify(keyPending())).hasMessageContaining("not enabled");
            String unknown = keyA().substring(0, keyA().lastIndexOf('/') + 1) + "ffffffff-ffff-4fff-8fff-ffffffffffff";
            assertThatThrownBy(() -> verifier.verify(unknown)).hasMessageContaining("DescribeKey failed");
        }
    }

    StorageSecrets secrets(String keyForB) {
        return new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return new StorageSettings(null, REGION, false);
            }

            @Override
            public StorageCredentials credential(UUID tenantId) {
                return new StorageCredentials(System.getenv("AWS_ACCESS_KEY_ID"), System.getenv("AWS_SECRET_ACCESS_KEY"));
            }

            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return null;
            }

            @Override
            public String kmsKeyArn(UUID tenantId) {
                return tenantId.equals(A) ? keyA() : keyForB;
            }

            @Override
            public String sharedKmsKeyArn() {
                return null;
            }
        };
    }

    @Test
    void theProdGuardStartsWithTheRealKeysAndRefusesAKeyThatIsNotEnabled() {
        assertThatCode(() -> EncryptionGuard.check(true, settings(), List.of(A, B), secrets(keyB()), () -> AwsKmsKeyVerifier.withDefaultCredentials(settings())))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> EncryptionGuard.check(true, settings(), List.of(A, B), secrets(keyPending()),
                () -> AwsKmsKeyVerifier.withDefaultCredentials(settings()))).isInstanceOf(EncryptionGuard.Refused.class)
                .hasMessageContaining("tenant " + B).satisfies(e -> assertThat(e.getMessage()).doesNotContain("arn:aws:kms"));
    }

    @Test
    void everyPutToTheRealBucketIsEncryptedWithTheTenantsOwnKeyAndTheAdapterAcceptsTheStoresAnswer(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("fictional.txt"), "FICTIONAL sandbox text. Not real data.");
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
        LayoutResolver layouts = new LayoutResolver("dev", List.of(A, B), t -> null, Clock.systemUTC());
        TenantKeys keys = new TenantKeys(settings(), Map.of(A, keyA(), B, keyB()));
        StorageSecrets secrets = secrets(keyB());
        try (S3StorageProvider provider = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, secrets.settings(), layouts, secrets::credential, keys)) {
            for (UUID tenant : List.of(A, B)) {
                ObjectLocation location = provider.locate(tenant, BucketRole.TEXT,
                        ObjectKeys.text(tenant, UUID.nameUUIDFromBytes(("sandbox-" + tenant).getBytes(StandardCharsets.UTF_8)), sha));
                try {
                    // A real S3 that did not apply aws:kms with this key makes the adapter delete the object and fail the put.
                    ObjectInfo info = provider.put(tenant, BucketRole.TEXT, location, file, sha);
                    assertThat(info.sha256()).isEqualTo(sha);
                    assertThat(provider.head(tenant, BucketRole.TEXT, location)).isPresent();
                    Path back = dir.resolve("back-" + tenant + ".txt");
                    provider.get(tenant, BucketRole.TEXT, location, back, sha);
                    assertThat(Files.readString(back)).isEqualTo("FICTIONAL sandbox text. Not real data.");
                    assertThat(location.bucket()).isEqualTo("autoreliance-text-dev");
                } finally {
                    provider.delete(tenant, BucketRole.TEXT, location);
                }
            }
        }
    }
}
