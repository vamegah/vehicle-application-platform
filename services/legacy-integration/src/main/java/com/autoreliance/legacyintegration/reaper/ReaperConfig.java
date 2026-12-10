package com.autoreliance.legacyintegration.reaper;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.ConnectorFrameworkConfig;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.Scheduled;
/**
 * Wiring of the orphaned-object reaper (task 7.8): present with the StorageProvider ({@code AUTORELIANCE_ENV}) unless
 * {@code storage.reaper.enabled=false}. {@code storage.reaper.grace-period} is an ISO-8601 duration (default {@code PT24H});
 * {@code storage.reaper.fixed-delay} and {@code initial-delay} set the schedule (default PT1H after PT10M). The tenants are those of
 * {@code autoreliance.connectors.tenants}. The job runs on Spring's single scheduler thread in the one replica (ADR-009): once per tick, no
 * distributed lock.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "autoreliance.env")
public class ReaperConfig {
    @Bean
    @ConditionalOnProperty(name = "storage.reaper.enabled", havingValue = "true", matchIfMissing = true)
    public OrphanReaper orphanReaper(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource, StorageProvider storage,
            MeterRegistry metrics, Environment env) {
        Duration grace = Binder.get(env).bind("storage.reaper.grace-period", Duration.class).orElse(Duration.ofHours(24));
        return new OrphanReaper(dataSource, storage, ConnectorFrameworkConfig.tenants(env).stream().map(UUID::fromString).toList(), grace,
                Clock.systemUTC(), metrics);
    }
    @Bean
    @ConditionalOnProperty(name = "storage.reaper.enabled", havingValue = "true", matchIfMissing = true)
    public ReaperJob reaperJob(OrphanReaper reaper) {
        return new ReaperJob(reaper);
    }
    /** The scheduled job: one reaper run per tick. */
    public static class ReaperJob {
        private final OrphanReaper reaper;
        public ReaperJob(OrphanReaper reaper) {
            this.reaper = reaper;
        }
        @Scheduled(fixedDelayString = "${storage.reaper.fixed-delay:PT1H}", initialDelayString = "${storage.reaper.initial-delay:PT10M}")
        public void tick() {
            reaper.run();
        }
    }
}
