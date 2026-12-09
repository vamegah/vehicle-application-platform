package com.autoreliance.legacyintegration.document;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.storage.InMemoryStorageProvider;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.SimpleDriverDataSource;
/**
 * Task 7.5a wiring tests (no Docker): without a configured source there is no discovery bean; with one, discovery and its job exist when
 * the StorageProvider exists, and startup fails without it.
 */
class DocumentConfigTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    @TempDir
    Path root;
    ApplicationContextRunner runner() {
        return new ApplicationContextRunner().withUserConfiguration(DocumentConfig.class)
                .withBean(LegacyIntegrationPersistence.DATA_SOURCE, DataSource.class, SimpleDriverDataSource::new)
                .withPropertyValues("autoreliance.connectors.tenants=" + A);
    }
    @Test
    void withoutASourceThereIsNoDiscovery() {
        runner().run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(DocumentDiscovery.class).doesNotHaveBean(DocumentDiscoveryJob.class);
        });
    }
    @Test
    void aConfiguredSourceWithTheStorageProviderRegistersDiscoveryAndItsJob() {
        runner().withBean(StorageProvider.class, () -> new InMemoryStorageProvider(new LayoutResolver("ci", List.of(A), t -> null, Clock.systemUTC()),
                Clock.systemUTC()))
                .withPropertyValues("autoreliance.documents.source.directory.root=" + root, "autoreliance.documents.source.directory.source-system=fictional-dms")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(DocumentDiscovery.class).hasSingleBean(DocumentDiscoveryJob.class);
                    assertThat(context.getBean(DocumentSource.class).sourceSystem()).isEqualTo("fictional-dms");
                });
    }
    @Test
    void aConfiguredSourceWithoutTheStorageProviderFailsStartup() {
        runner().withPropertyValues("autoreliance.documents.source.directory.root=" + root, "autoreliance.documents.source.directory.source-system=fictional-dms")
                .run(context -> assertThat(context).hasFailed().getFailure().rootCause().hasMessageContaining("AUTORELIANCE_ENV"));
    }
    @Test
    void aQueueCapacityBelowOneFailsStartup() {
        runner().withBean(StorageProvider.class, () -> new InMemoryStorageProvider(new LayoutResolver("ci", List.of(A), t -> null, Clock.systemUTC()),
                Clock.systemUTC()))
                .withPropertyValues("autoreliance.documents.source.directory.root=" + root, "autoreliance.documents.source.directory.source-system=fictional-dms",
                        "extraction.queue.capacity=0")
                .run(context -> assertThat(context).hasFailed().getFailure().rootCause().hasMessageContaining("extraction.queue.capacity"));
    }
}
