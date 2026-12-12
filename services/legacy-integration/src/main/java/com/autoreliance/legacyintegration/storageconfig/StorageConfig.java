package com.autoreliance.legacyintegration.storageconfig;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.ConnectorFrameworkConfig;
import com.autoreliance.legacyintegration.connector.ConnectorRuntimeConfig;
import com.autoreliance.legacyintegration.storage.AwsKmsKeyVerifier;
import com.autoreliance.legacyintegration.storage.EncryptionSettings;
import com.autoreliance.legacyintegration.storage.KmsKeyVerifier;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageSecrets;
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
 * check {@code storage.encryption.kms.endpoint}, {@code .region}, and {@code .timeout} (default PT5S); under the {@code prod} profile the
 * encryption guard refuses to start unless every tenant has a verified, enabled SSE-KMS key. The key check is AWS KMS with the default
 * credential chain unless a {@link KmsKeyVerifier} bean is present (tests).
 */
@Configuration(proxyBeanMethods = false)
public class StorageConfig {
    @Bean
    @ConditionalOnProperty(name = "autoreliance.env")
    public StorageProvider storageProvider(ObjectProvider<StorageSecrets> secrets, ObjectProvider<KmsKeyVerifier> verifier,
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
                () -> verifier.getIfAvailable(() -> AwsKmsKeyVerifier.withDefaultCredentials(encryption)));
        return StorageInitializer.initialize(env.getRequiredProperty("autoreliance.env"), tenants, source, new JdbcStoredMetadata(dataSource),
                new OutboxLayoutAudit(dataSource, clock), clock, guard).provider();
    }
    /** The {@code storage.encryption.*} settings; absent mode and strategy mean {@code none}, and a mismatched pair fails in every profile. */
    static EncryptionSettings encryption(Environment env) {
        Duration timeout = Binder.get(env).bind("storage.encryption.kms.timeout", Duration.class).orElse(null);
        return EncryptionSettings.of(env.getProperty("storage.encryption.mode"), env.getProperty("storage.encryption.key-strategy"),
                env.getProperty("storage.encryption.kms.endpoint"), env.getProperty("storage.encryption.kms.region"), timeout);
    }
}
