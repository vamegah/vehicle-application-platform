package com.autoreliance.legacyintegration.document;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.ConnectorFrameworkConfig;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import java.nio.file.Path;
import java.time.Clock;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
/**
 * Wiring of document discovery (task 7.5a), present only when a source is configured, so the context still starts without one:
 * <ul>
 * <li>{@code autoreliance.documents.source.directory.root}: the read-only directory with one subdirectory per tenant;</li>
 * <li>{@code autoreliance.documents.source.directory.source-system}: its source system name (required with the root);</li>
 * <li>{@code extraction.queue.capacity}: the waiting extraction jobs at which discovery pauses (default 50);</li>
 * <li>{@code autoreliance.documents.discovery.fixed-delay} and {@code initial-delay}: the schedule (default PT5M after PT1M).</li>
 * </ul>
 * The tenants are those of {@code autoreliance.connectors.tenants}. Discovery needs the StorageProvider ({@code AUTORELIANCE_ENV}); a
 * configured source without it fails startup rather than discovering into nowhere.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "autoreliance.documents.source.directory.root")
public class DocumentConfig {
    @Bean
    public DocumentSource directoryDocumentSource(Environment env) {
        return new DirectoryDocumentSource(Path.of(env.getRequiredProperty("autoreliance.documents.source.directory.root")),
                env.getRequiredProperty("autoreliance.documents.source.directory.source-system"));
    }
    @Bean
    public DocumentDiscovery documentDiscovery(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource,
            ObjectProvider<StorageProvider> storage, DocumentSource source, Environment env) {
        StorageProvider provider = storage.getIfAvailable(() -> {
            throw new IllegalStateException("document discovery needs the StorageProvider; set AUTORELIANCE_ENV");
        });
        return new DocumentDiscovery(dataSource, provider, source, ConnectorFrameworkConfig.tenants(env).stream().map(UUID::fromString).toList(),
                env.getProperty("extraction.queue.capacity", Integer.class, 50), Clock.systemUTC());
    }
    @Bean
    public DocumentDiscoveryJob documentDiscoveryJob(DocumentDiscovery discovery) {
        return new DocumentDiscoveryJob(discovery);
    }
}
