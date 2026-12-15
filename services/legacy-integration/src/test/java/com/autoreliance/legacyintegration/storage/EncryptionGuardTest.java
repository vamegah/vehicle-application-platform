package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
/**
 * Task 7.10: the encryption startup guard, alone and inside adapter initialization. Under {@code prod} it refuses to start when the mode
 * is not sse-kms, when the strategy is not per-tenant, when a tenant of the registry has no key, when a key cannot be read or verified
 * (unknown, not enabled, timeout), and when evaluating the guard throws; the refusal names the condition and the tenant and never the key.
 * A prod start with verified keys and a dev start with {@code none} succeed. A mismatched mode and strategy fails in every profile. No log
 * line or refusal carries a key ARN. All tenants and keys are fictional.
 */
class EncryptionGuardTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final List<UUID> TENANTS = List.of(A, B);
    KmsStub kms;
    String keyA;
    String keyB;
    final Map<UUID, String> stored = new HashMap<>();
    final AtomicInteger verifierCreated = new AtomicInteger();
    ListAppender<ILoggingEvent> logs;
    final List<String> refusals = new ArrayList<>();
    final StorageSecrets secrets = new StorageSecrets() {
        @Override
        public StorageSettings settings() {
            return new StorageSettings(URI.create("http://127.0.0.1:9"), "garage", true);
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
            return keyA;
        }
    };
    @BeforeEach
    void setUp() throws Exception {
        kms = new KmsStub();
        keyA = kms.enabled("aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa");
        keyB = kms.enabled("bbbbbbbb-2222-4222-8222-bbbbbbbbbbbb");
        stored.put(A, keyA);
        stored.put(B, keyB);
        logs = new ListAppender<>();
        logs.start();
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).addAppender(logs);
    }
    @AfterEach
    void tearDown() {
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).detachAppender(logs);
        kms.close();
        // The log scan: nothing logged during the test, and no refusal message, carries a key ARN or a key id.
        List<String> lines = new ArrayList<>(refusals);
        for (ILoggingEvent event : logs.list) {
            lines.add(event.getFormattedMessage());
            for (IThrowableProxy t = event.getThrowableProxy(); t != null; t = t.getCause()) {
                lines.add(t.getMessage());
            }
        }
        assertThat(lines).noneMatch(l -> l != null && (l.contains("arn:aws:kms") || l.contains("aaaaaaaa-1111") || l.contains("bbbbbbbb-2222")));
    }
    Supplier<KmsKeyVerifier> verifier(EncryptionSettings settings) {
        return () -> {
            verifierCreated.incrementAndGet();
            return new AwsKmsKeyVerifier(settings,
                    StaticCredentialsProvider.create(AwsBasicCredentials.create("FICTIONALACCESSKEY", "FICTIONALSECRETKEY")));
        };
    }
    EncryptionSettings prodSettings() {
        return kms.settings(Duration.ofSeconds(2));
    }
    void assertRefused(boolean prod, EncryptionSettings settings, String... contains) {
        assertThatThrownBy(() -> EncryptionGuard.check(prod, settings, TENANTS, secrets, verifier(settings)))
                .isInstanceOf(EncryptionGuard.Refused.class)
                .satisfies(e -> {
                    refusals.add(e.getMessage());
                    for (String c : contains) {
                        assertThat(e.getMessage()).contains(c);
                    }
                });
    }
    @Test
    void prodRefusesModeNone() {
        assertRefused(true, EncryptionSettings.NONE, "storage.encryption.mode is none", "requires sse-kms");
        assertThat(verifierCreated).hasValue(0);
    }
    @Test
    void prodRefusesTheSharedStrategy() {
        EncryptionSettings shared = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.SHARED, kms.endpoint(),
                "eu-central-1", Duration.ofSeconds(2));
        assertRefused(true, shared, "key-strategy is shared", "requires per-tenant");
        assertThat(kms.requests).isEmpty();
    }
    @Test
    void prodRefusesATenantWithoutAKey() {
        stored.remove(B);
        assertRefused(true, prodSettings(), "tenant " + B, "has no SSE-KMS key");
        stored.put(B, " ");
        assertRefused(true, prodSettings(), "tenant " + B, "has no SSE-KMS key");
        assertThat(kms.requests).isEmpty();
    }
    @Test
    void prodRefusesAKeyThatCannotBeRead() {
        StorageSecrets failing = new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return secrets.settings();
            }
            @Override
            public StorageCredentials credential(UUID tenantId) {
                return null;
            }
            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return null;
            }
            @Override
            public String kmsKeyArn(UUID tenantId) {
                throw new IllegalStateException("Vault is sealed (fictional)");
            }
        };
        assertThatThrownBy(() -> EncryptionGuard.check(true, prodSettings(), TENANTS, failing, verifier(prodSettings())))
                .isInstanceOf(EncryptionGuard.Refused.class).hasMessageContaining("tenant " + A).hasMessageContaining("could not be read");
    }
    @Test
    void prodRefusesAnUnknownKey() {
        kms.keys.remove(keyB);
        assertRefused(true, prodSettings(), "tenant " + B, "cannot be used", "DescribeKey failed");
    }
    @Test
    void prodRefusesAKeyThatIsNotEnabled() {
        kms.keys.put(keyA, new String[] {keyA, "Disabled"});
        assertRefused(true, prodSettings(), "tenant " + A, "not enabled (Disabled)");
    }
    @Test
    void prodRefusesAKeyCheckThatTimesOut() {
        // Tenant A's key is checked first (registry order), so the refusal names A whatever the client's warm-up time.
        kms.slow.put(keyA, Duration.ofSeconds(4));
        EncryptionSettings fast = kms.settings(Duration.ofSeconds(1));
        assertRefused(true, fast, "tenant " + A, "DescribeKey failed (ApiCallTimeoutException)");
    }
    @Test
    void prodRefusesWhenTheKmsEndpointIsUnreachable() {
        EncryptionSettings closed = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT,
                URI.create("http://127.0.0.1:9"), "eu-central-1", Duration.ofSeconds(2));
        assertRefused(true, closed, "tenant " + A, "DescribeKey failed");
    }
    @Test
    void prodFailsClosedWhenEvaluatingTheGuardThrows() {
        assertThatThrownBy(() -> EncryptionGuard.check(true, prodSettings(), TENANTS, secrets, () -> {
            throw new IllegalStateException("no region (fictional)");
        })).isInstanceOf(EncryptionGuard.Refused.class).hasMessageContaining("an error while evaluating the guard (IllegalStateException)");
        KmsKeyVerifier throwsRuntime = keyId -> {
            throw new NullPointerException();
        };
        assertThatThrownBy(() -> EncryptionGuard.check(true, prodSettings(), TENANTS, secrets, () -> throwsRuntime))
                .isInstanceOf(EncryptionGuard.Refused.class).hasMessageContaining("tenant " + A);
    }
    @Test
    void aRefusalMasksAKeyIdThatAVerifierPutInItsMessage() {
        assertThatThrownBy(() -> EncryptionGuard.check(true, prodSettings(), TENANTS, secrets, () -> keyId -> {
            throw new IllegalStateException("key " + keyId + " is gone");
        })).isInstanceOf(EncryptionGuard.Refused.class).satisfies(e -> {
            refusals.add(e.getMessage());
            assertThat(e.getMessage()).contains("key <key> is gone");
        });
    }
    @Test
    void prodStartsWithAVerifiedKeyForEveryTenant() {
        TenantKeys keys = EncryptionGuard.check(true, prodSettings(), TENANTS, secrets, verifier(prodSettings()));
        assertThat(keys.encrypts()).isTrue();
        assertThat(keys.keyFor(A)).isEqualTo(keyA);
        assertThat(keys.keyFor(B)).isEqualTo(keyB);
        assertThat(kms.requests).containsExactlyInAnyOrder("TrentService.DescribeKey " + keyA, "TrentService.DescribeKey " + keyB);
        assertThat(verifierCreated).hasValue(1);
    }
    @Test
    void devStartsWithNoneAndChecksNothing() {
        TenantKeys keys = EncryptionGuard.check(false, EncryptionSettings.NONE, TENANTS, secrets, () -> {
            throw new AssertionError("no key check outside prod");
        });
        assertThat(keys.encrypts()).isFalse();
        assertThat(kms.requests).isEmpty();
    }
    @Test
    void devWithSseKmsStartsAndATenantWithoutAKeyIsRefusedOnPut() {
        stored.remove(B);
        TenantKeys keys = EncryptionGuard.check(false, prodSettings(), TENANTS, secrets, () -> {
            throw new AssertionError("no key check outside prod");
        });
        assertThat(keys.keyFor(A)).isEqualTo(keyA);
        assertThatThrownBy(() -> keys.keyFor(B)).isInstanceOf(StorageException.Refused.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo("KMS_KEY_UNRESOLVED"));
        assertThat(kms.requests).isEmpty();
    }
    @Test
    void devWithTheSharedStrategyUsesTheSharedKey() {
        EncryptionSettings shared = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.SHARED, null, null,
                Duration.ofSeconds(5));
        stored.clear();
        TenantKeys keys = EncryptionGuard.check(false, shared, TENANTS, secrets, () -> null);
        assertThat(keys.keyFor(A)).isEqualTo(keyA);
        assertThat(keys.keyFor(B)).isEqualTo(keyA);
    }
    @Test
    void aMismatchedModeAndStrategyFailsInEveryProfile() {
        assertThatThrownBy(() -> EncryptionSettings.of("sse-kms", "none", null, null, null)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not go with key-strategy none");
        assertThatThrownBy(() -> EncryptionSettings.of("none", "per-tenant", null, null, null)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not go with key-strategy per-tenant");
        assertThatThrownBy(() -> EncryptionSettings.of(null, "shared", null, null, null)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> EncryptionSettings.of("sse-s3", "none", null, null, null)).hasMessageContaining("sse-kms or none");
        assertThatThrownBy(() -> EncryptionSettings.of("sse-kms", "per-tenant", null, null, Duration.ZERO)).hasMessageContaining("timeout");
        assertThatThrownBy(() -> EncryptionSettings.of("sse-kms", "per-tenant", "ftp://kms", null, null)).hasMessageContaining("endpoint");
        EncryptionSettings defaults = EncryptionSettings.of(null, null, " ", "", null);
        assertThat(defaults).isEqualTo(EncryptionSettings.NONE);
        assertThat(defaults.kmsTimeout()).isEqualTo(Duration.ofSeconds(5));
    }
    @Test
    void initializationRunsTheGuardBeforeTheAdapterExists() {
        StorageInitializer.Encryption refused = new StorageInitializer.Encryption(true, EncryptionSettings.NONE, verifier(prodSettings()));
        AtomicInteger settingsReads = new AtomicInteger();
        StorageSecrets counting = new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                settingsReads.incrementAndGet();
                return secrets.settings();
            }
            @Override
            public StorageCredentials credential(UUID tenantId) {
                return secrets.credential(tenantId);
            }
            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return null;
            }
        };
        assertThatThrownBy(() -> StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, "dev", TENANTS, counting, (t, r, x) -> false, (l, c, m) -> { }, Clock.systemUTC(),
                refused)).isInstanceOf(EncryptionGuard.Refused.class);
        assertThat(settingsReads).as("nothing else is read once the guard refuses").hasValue(0);
    }
    @Test
    void initializationUnderProdWithVerifiedKeysServesEveryTenant() {
        StorageInitializer.Encryption encryption = new StorageInitializer.Encryption(true, prodSettings(), verifier(prodSettings()));
        StorageInitializer.Initialized init = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, "dev", TENANTS, secrets, (t, r, x) -> false, (l, c, m) -> { },
                Clock.systemUTC(), encryption);
        try (S3StorageProvider provider = init.provider()) {
            assertThat(init.keys().keyFor(A)).isEqualTo(keyA);
            assertThat(init.keys().keyFor(B)).isEqualTo(keyB);
            assertThatCode(() -> provider.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), "ab".repeat(32))))
                    .doesNotThrowAnyException();
        }
    }
}
