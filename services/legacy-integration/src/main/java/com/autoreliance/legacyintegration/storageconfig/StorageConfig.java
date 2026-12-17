package com.autoreliance.legacyintegration.storageconfig;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.ConnectorFrameworkConfig;
import com.autoreliance.legacyintegration.connector.ConnectorRuntimeConfig;
import com.autoreliance.legacyintegration.storage.AwsKmsKeyVerifier;
import com.autoreliance.legacyintegration.storage.EncryptionSettings;
import com.autoreliance.legacyintegration.storage.KmsKeyVerifier;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageSecrets;
import com.autoreliance.legacyintegration.storage.VaultTransitKeyVerifier;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
/**
 * The StorageProvider bean (task 7.7b): present when {@code autoreliance.env} ({@code AUTORELIANCE_ENV}, 2 to 8 lowercase letters or
 * digits) is set, so the context still starts with only PostgreSQL (task 1.6). It is the {@code S3StorageProvider} in every profile and
 * under both layouts; only the Vault values differ. The settings, the layouts of the tenants of {@code autoreliance.connectors.tenants},
 * and their credentials are read from Vault ({@code VAULT_ADDR}, {@code AUTORELIANCE_VAULT_AUTH_FILE}) at initialization; startup fails
 * when Vault or the settings are missing or a dedicated entry is invalid. A layout change takes effect only after a restart or rollout.
 * The encryption settings (task 7.10) are {@code storage.encryption.mode}, {@code storage.encryption.key-strategy}, and for the KMS key
 * check {@code storage.encryption.kms.provider} ({@code aws}, or {@code vault-transit} for Ceph RGW, open item 6), {@code .endpoint}, {@code .region},
 * {@code .vault-transit-mount}, and {@code .timeout} (default PT5S); under the {@code prod} profile the
 * encryption guard refuses to start unless every tenant has a verified, enabled SSE-KMS key. The key check is AWS KMS with the default
 * credential chain unless a {@link KmsKeyVerifier} bean is present (tests). Task 7.17: the initialization is a bean of its own, so the
 * layouts it loaded (with their Vault version and load time) are a {@link LayoutResolver} bean beside the provider, read by the layout
 * cache endpoint and, in-process, by the aggregate read-back. The adapter is built for the registered process
 * {@code legacy-integration/storage-adapter}.
 */
@Configuration(proxyBeanMethods = false)
public class StorageConfig {
    @Bean
    @ConditionalOnProperty(name = "autoreliance.env")
    public StorageInitializer.Initialized storageInitialization(ObjectProvider<StorageSecrets> secrets, ObjectProvider<KmsKeyVerifier> verifier,
            @Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource, Environment env) {
        StorageSecrets source = secrets.getIfAvailable(() -> {
            try {
                return new VaultStorageSecrets(ConnectorRuntimeConfig.vault(env));
            } catch (IOException e) {
                throw new UncheckedIOException("the Vault token file could not be read", e);
            }
        });
        List<UUID> tenants = ConnectorFrameworkConfig.tenants(env).stream().map(UUID::fromString).toList();
        Clock clock = Clock.systemUTC();
        EncryptionSettings encryption = encryption(env);
        StorageInitializer.Encryption guard = new StorageInitializer.Encryption(env.acceptsProfiles(Profiles.of("prod")), encryption,
                () -> verifier.getIfAvailable(() -> keyVerifier(env, encryption)));
        return StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, env.getRequiredProperty("autoreliance.env"), tenants, source,
                new JdbcStoredMetadata(dataSource), new OutboxLayoutAudit(dataSource, clock), clock, guard);
    }
    @Bean
    @ConditionalOnProperty(name = "autoreliance.env")
    public StorageProvider storageProvider(StorageInitializer.Initialized initialization) {
        return initialization.provider();
    }
    /** The layouts loaded at initialization: the layout cache of this process (task 7.17). */
    @Bean
    @ConditionalOnProperty(name = "autoreliance.env")
    public LayoutResolver storageLayouts(StorageInitializer.Initialized initialization) {
        return initialization.layouts();
    }
    /** The key check of the configured provider: AWS KMS with the default credential chain, or Vault Transit for Ceph RGW (open item 6). */
    static KmsKeyVerifier keyVerifier(Environment env, EncryptionSettings encryption) {
        if (encryption.provider() != EncryptionSettings.Provider.VAULT_TRANSIT) {
            return AwsKmsKeyVerifier.withDefaultCredentials(encryption);
        }
        try {
            return new VaultTransitKeyVerifier(ConnectorRuntimeConfig.vault(env), encryption);
        } catch (IOException e) {
            throw new UncheckedIOException("the Vault token file could not be read", e);
        }
    }

    /** The {@code storage.encryption.*} settings; absent mode and strategy mean {@code none}, and a mismatched pair fails in every profile. */
    static EncryptionSettings encryption(Environment env) {
        Duration timeout = Binder.get(env).bind("storage.encryption.kms.timeout", Duration.class).orElse(null);
        return EncryptionSettings.of(env.getProperty("storage.encryption.mode"), env.getProperty("storage.encryption.key-strategy"),
                env.getProperty("storage.encryption.kms.endpoint"), env.getProperty("storage.encryption.kms.region"), timeout,
                env.getProperty("storage.encryption.kms.provider"), env.getProperty("storage.encryption.kms.vault-transit-mount"));
    }
}
