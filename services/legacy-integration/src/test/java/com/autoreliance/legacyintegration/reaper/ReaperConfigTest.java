package com.autoreliance.legacyintegration.reaper;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.storage.InMemoryStorageProvider;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.SimpleDriverDataSource;
/** Task 7.8 wiring tests (no Docker): the reaper exists with the StorageProvider, reads its grace period, and can be disabled. */
class ReaperConfigTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    ApplicationContextRunner runner() {
        return new ApplicationContextRunner().withUserConfiguration(ReaperConfig.class)
                .withBean(LegacyIntegrationPersistence.DATA_SOURCE, DataSource.class, SimpleDriverDataSource::new)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withBean(StorageProvider.class, () -> new InMemoryStorageProvider(new LayoutResolver("ci", List.of(A), t -> null, Clock.systemUTC()),
                        Clock.systemUTC()))
                .withPropertyValues("autoreliance.connectors.tenants=" + A);
    }
    @Test
    void theReaperExistsWithTheStorageProviderAndReadsItsGracePeriod() {
        runner().withPropertyValues("autoreliance.env=ci").run(context -> {
            assertThat(context).hasNotFailed().hasSingleBean(OrphanReaper.class).hasSingleBean(ReaperConfig.ReaperJob.class);
            assertThat(context.getBean(OrphanReaper.class).gracePeriod()).isEqualTo(Duration.ofHours(24));
        });
        runner().withPropertyValues("autoreliance.env=ci", "storage.reaper.grace-period=PT1H")
                .run(context -> assertThat(context.getBean(OrphanReaper.class).gracePeriod()).isEqualTo(Duration.ofHours(1)));
    }
    @Test
    void withoutTheEnvironmentNameOrWhenDisabledThereIsNoReaper() {
        runner().run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(OrphanReaper.class).doesNotHaveBean(ReaperConfig.ReaperJob.class));
        runner().withPropertyValues("autoreliance.env=ci", "storage.reaper.enabled=false")
                .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(OrphanReaper.class).doesNotHaveBean(ReaperConfig.ReaperJob.class));
    }
}
