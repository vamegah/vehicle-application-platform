package com.autoreliance.integrationintelligence.relay;

import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.outbox.OutboxRelay;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * The outbox relay of integration-intelligence (task 9.4, decided by the user on 2026-12-22; the job of task 4.2, as legacy-integration runs
 * it): publishes the pending rows of {@code integration.outbox} (firmware.change.committed, dependency.impact.computed, and audit events) to
 * Kafka with the shared {@link OutboxRelay}, as the {@value #RELAY_ROLE} login role (its policies read and mark every tenant's rows of this
 * one table), with an idempotent producer. Present only when {@code KAFKA_BOOTSTRAP_SERVERS} and
 * {@code AUTORELIANCE_DB_INTEGRATION_RELAY_PASSWORD} are set. A failed pass is logged and retried on the next tick; it never fails the
 * health check. Events leave the context only this way.
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class IntegrationOutboxRelayConfig {

    public static final String RELAY_ROLE = IntegrationIntelligencePersistence.SCHEMA + "_relay";
    public static final String RELAY_DATA_SOURCE = "integrationRelayDataSource";
    static final String PASSWORD = "AUTORELIANCE_DB_INTEGRATION_RELAY_PASSWORD";

    @Bean(name = RELAY_DATA_SOURCE, destroyMethod = "close")
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", PASSWORD})
    public HikariDataSource integrationRelayDataSource(Environment env) {
        HikariDataSource ds = new HikariDataSource();
        ds.setPoolName(RELAY_ROLE);
        ds.setJdbcUrl(env.getRequiredProperty("autoreliance.db." + IntegrationIntelligencePersistence.SCHEMA + ".url"));
        ds.setUsername(RELAY_ROLE);
        ds.setPassword(env.getRequiredProperty(PASSWORD));
        ds.setMaximumPoolSize(2);
        return ds;
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", PASSWORD})
    public KafkaProducer<String, byte[]> integrationRelayProducer(Environment env) {
        return new KafkaProducer<>(OutboxRelay.producerProperties(env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS"), "integration-intelligence-outbox-relay"));
    }

    @Bean
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", PASSWORD})
    public IntegrationOutboxRelayJob integrationOutboxRelayJob(@Qualifier(RELAY_DATA_SOURCE) HikariDataSource relayDataSource,
            @Qualifier("integrationRelayProducer") KafkaProducer<String, byte[]> producer) {
        return new IntegrationOutboxRelayJob(new OutboxRelay(relayDataSource, IntegrationIntelligencePersistence.SCHEMA, producer, 100, Duration.ofSeconds(30)));
    }

    /** One relay pass per tick. */
    public static final class IntegrationOutboxRelayJob {
        private static final Logger LOG = LoggerFactory.getLogger(IntegrationOutboxRelayJob.class);
        private final OutboxRelay relay;

        IntegrationOutboxRelayJob(OutboxRelay relay) {
            this.relay = relay;
        }

        @Scheduled(fixedDelayString = "${autoreliance.outbox.relay.fixed-delay:PT2S}")
        public void publish() {
            try {
                OutboxRelay.Result result = relay.publishPending();
                if (result.failed() > 0) {
                    LOG.warn("integration outbox relay: {} published, {} failed (retried next pass)", result.published(), result.failed());
                }
            } catch (Exception e) {
                LOG.warn("integration outbox relay pass failed ({}); retried next pass", e.getClass().getSimpleName());
            }
        }
    }
}
