package com.autoreliance.legacyintegration.connector;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.outbox.OutboxRelay;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.core.VaultTemplate;
/**
 * The connector runtime's external resources (task 7.2b), each present only when it is configured, so the context still starts with only
 * PostgreSQL (task 1.6):
 * <ul>
 * <li>Vault ({@code VAULT_ADDR} and the token file {@code AUTORELIANCE_VAULT_AUTH_FILE}, which vault-init writes with the read-only
 * legacy-integration policy): the {@link VaultCredentialSource}. Without it every connector run fails closed.</li>
 * <li>Kafka ({@code KAFKA_BOOTSTRAP_SERVERS}) and the relay role's credential ({@code AUTORELIANCE_DB_LEGACY_INTEGRATION_RELAY_PASSWORD}, the
 * same source as the context's own database credential): the {@link OutboxRelayJob}.</li>
 * </ul>
 * No credential is a default or appears in configuration files; the token is read from its file and never logged.
 */
@Configuration(proxyBeanMethods = false)
public class ConnectorRuntimeConfig {
    public static final String RELAY_ROLE = LegacyIntegrationPersistence.SCHEMA + "_relay";
    @Bean
    @ConditionalOnProperty(name = {"VAULT_ADDR", "AUTORELIANCE_VAULT_AUTH_FILE"})
    public VaultCredentialSource vaultCredentialSource(Environment env) throws IOException {
        return new VaultCredentialSource(vault(env));
    }
    /**
     * A Vault client for {@code VAULT_ADDR} with the token from {@code AUTORELIANCE_VAULT_AUTH_FILE} (the legacy-integration token and its
     * read-only policy); also used by the StorageProvider wiring (task 7.7b). The token is never logged.
     */
    public static VaultTemplate vault(Environment env) throws IOException {
        String token = Files.readString(Path.of(env.getRequiredProperty("AUTORELIANCE_VAULT_AUTH_FILE")), StandardCharsets.US_ASCII).strip();
        if (token.isEmpty()) {
            throw new IllegalStateException("the Vault token file is empty");
        }
        return new VaultTemplate(VaultEndpoint.from(URI.create(env.getRequiredProperty("VAULT_ADDR"))), new TokenAuthentication(token));
    }
    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", "AUTORELIANCE_DB_LEGACY_INTEGRATION_RELAY_PASSWORD"})
    public HikariDataSource legacyIntegrationRelayDataSource(Environment env) {
        HikariDataSource ds = new HikariDataSource();
        ds.setPoolName(RELAY_ROLE);
        ds.setJdbcUrl(env.getRequiredProperty("autoreliance.db." + LegacyIntegrationPersistence.SCHEMA + ".url"));
        ds.setUsername(RELAY_ROLE);
        ds.setPassword(env.getRequiredProperty("AUTORELIANCE_DB_LEGACY_INTEGRATION_RELAY_PASSWORD"));
        ds.setMaximumPoolSize(2);
        return ds;
    }
    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", "AUTORELIANCE_DB_LEGACY_INTEGRATION_RELAY_PASSWORD"})
    public KafkaProducer<String, byte[]> legacyIntegrationRelayProducer(Environment env) {
        return new KafkaProducer<>(OutboxRelay.producerProperties(env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS"), "legacy-integration-outbox-relay"));
    }
    @Bean
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", "AUTORELIANCE_DB_LEGACY_INTEGRATION_RELAY_PASSWORD"})
    public OutboxRelayJob outboxRelayJob(HikariDataSource legacyIntegrationRelayDataSource, KafkaProducer<String, byte[]> legacyIntegrationRelayProducer) {
        return new OutboxRelayJob(new OutboxRelay(legacyIntegrationRelayDataSource, LegacyIntegrationPersistence.SCHEMA, legacyIntegrationRelayProducer,
                100, Duration.ofSeconds(30)));
    }
}
