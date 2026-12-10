package com.autoreliance.legacyintegration.extraction;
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
 * Wiring of the extraction worker (task 7.5b), present with the StorageProvider ({@code AUTORELIANCE_ENV}). Its limits are the
 * {@code extraction.*} properties of {@link ExtractionSettings} (an {@code extraction.text.inline-max-bytes} above 65,536 fails startup);
 * its tenants are those of {@code autoreliance.connectors.tenants}; its temp files go to {@code extraction.temp-dir} (default
 * {@code java.io.tmpdir}, the pod's temp emptyDir). {@code extraction.worker.enabled=false} keeps the worker from starting.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "autoreliance.env")
public class ExtractionConfig {
    @Bean
    public ExtractionSettings extractionSettings(Environment env) {
        return ExtractionSettings.from(env);
    }
    @Bean
    @ConditionalOnProperty(name = "extraction.worker.enabled", havingValue = "true", matchIfMissing = true)
    public ExtractionWorker extractionWorker(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource,
            ObjectProvider<StorageProvider> storage, ExtractionSettings settings, Environment env) {
        StorageProvider provider = storage.getIfAvailable(() -> {
            throw new IllegalStateException("the extraction worker needs the StorageProvider");
        });
        return new ExtractionWorker(dataSource, provider, new PdfBoxTextExtractor(), settings,
                ConnectorFrameworkConfig.tenants(env).stream().map(UUID::fromString).toList(), Clock.systemUTC(),
                Path.of(env.getProperty("extraction.temp-dir", System.getProperty("java.io.tmpdir"))));
    }
}
