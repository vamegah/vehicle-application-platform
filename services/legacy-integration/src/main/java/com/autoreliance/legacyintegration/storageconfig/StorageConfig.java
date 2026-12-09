package com.autoreliance.legacyintegration.storageconfig;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.ConnectorFrameworkConfig;
import com.autoreliance.legacyintegration.connector.ConnectorRuntimeConfig;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageSecrets;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
/**
 * The StorageProvider bean (task 7.7b): present when {@code autoreliance.env} ({@code AUTORELIANCE_ENV}, 2 to 8 lowercase letters or
 * digits) is set, so the context still starts with only PostgreSQL (task 1.6). It is the {@code S3StorageProvider} in every profile and
 * under both layouts; only the Vault values differ. The settings, the layouts of the tenants of {@code autoreliance.connectors.tenants},
 * and their credentials are read from Vault ({@code VAULT_ADDR}, {@code AUTORELIANCE_VAULT_AUTH_FILE}) at initialization; startup fails
 * when Vault or the settings are missing or a dedicated entry is invalid. A layout change takes effect only after a restart or rollout.
 */
@Configuration(proxyBeanMethods = false)
public class StorageConfig {
    @Bean
    @ConditionalOnProperty(name = "autoreliance.env")
    public StorageProvider storageProvider(ObjectProvider<StorageSecrets> secrets,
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
        return StorageInitializer.initialize(env.getRequiredProperty("autoreliance.env"), tenants, source, new JdbcStoredMetadata(dataSource),
                new OutboxLayoutAudit(dataSource, clock), clock).provider();
    }
}
