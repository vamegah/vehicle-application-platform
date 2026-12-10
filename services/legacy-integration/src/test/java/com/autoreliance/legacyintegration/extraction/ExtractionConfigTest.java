package com.autoreliance.legacyintegration.extraction;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.storage.InMemoryStorageProvider;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.SimpleDriverDataSource;
/**
 * Task 7.5b wiring tests (no Docker): the worker exists with the StorageProvider, reads the {@code extraction.*} limits, can be disabled,
 * and an {@code extraction.text.inline-max-bytes} above 65,536 fails startup.
 */
class ExtractionConfigTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    ApplicationContextRunner runner() {
        return new ApplicationContextRunner().withUserConfiguration(ExtractionConfig.class)
                .withBean(LegacyIntegrationPersistence.DATA_SOURCE, DataSource.class, SimpleDriverDataSource::new)
                .withBean(StorageProvider.class, () -> new InMemoryStorageProvider(new LayoutResolver("ci", List.of(A), t -> null, Clock.systemUTC()),
                        Clock.systemUTC()))
                .withPropertyValues("autoreliance.connectors.tenants=" + A);
    }
    @Test
    void withoutTheEnvironmentNameThereIsNoWorker() {
        runner().run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(ExtractionWorker.class));
    }
    @Test
    void theWorkerReadsItsLimitsAndCanBeDisabled() {
        runner().withPropertyValues("autoreliance.env=ci", "extraction.worker.enabled=false", "extraction.pool.max-size=3", "extraction.max-pages=7",
                "extraction.per-document-timeout=PT5S", "extraction.text.inline-max-bytes=1000").run(context -> {
                    assertThat(context).hasNotFailed().doesNotHaveBean(ExtractionWorker.class);
                    ExtractionSettings settings = context.getBean(ExtractionSettings.class);
                    assertThat(settings.poolMaxSize()).isEqualTo(3);
                    assertThat(settings.maxPages()).isEqualTo(7);
                    assertThat(settings.perDocumentTimeout()).isEqualTo(Duration.ofSeconds(5));
                    assertThat(settings.inlineMaxBytes()).isEqualTo(1000);
                    assertThat(settings.maxPdfBytes()).isEqualTo(26_214_400L);
                });
        runner().withPropertyValues("autoreliance.env=ci").run(context -> assertThat(context).hasNotFailed().hasSingleBean(ExtractionWorker.class));
    }
    @Test
    void anInlineThresholdAbove65536FailsStartup() {
        runner().withPropertyValues("autoreliance.env=ci", "extraction.text.inline-max-bytes=65537")
                .run(context -> assertThat(context).hasFailed().getFailure().rootCause().hasMessageContaining("65536"));
        runner().withPropertyValues("autoreliance.env=ci", "extraction.worker.enabled=false", "extraction.text.inline-max-bytes=65536")
                .run(context -> assertThat(context).hasNotFailed());
    }
}
