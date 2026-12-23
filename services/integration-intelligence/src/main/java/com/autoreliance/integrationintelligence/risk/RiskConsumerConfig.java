package com.autoreliance.integrationintelligence.risk;

import com.autoreliance.inbox.InboxConsumer;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.identity.IdentityConsumerConfig;
import com.autoreliance.outbox.OutboxRelay;
import java.time.Duration;
import java.util.Arrays;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * The Risk_Predictor's dependency.impact.computed consumer (task 9.9): group integration-intelligence-impact, dead letters in
 * dlt.integration-intelligence-impact, through the shared inbox consumer on its own polling thread, only when {@code KAFKA_BOOTSTRAP_SERVERS}
 * is set. It reads PostgreSQL only (the impact event carries the affected entities), so it does not need the graph. The authorized tenants
 * are {@code autoreliance.integration.tenants}. A polling thread that dies ends the process.
 *
 * <p>The dev seed of the defect history ({@link DefectHistorySeeder}) exists only when {@value #SEED_FILE} names a file; compose sets it,
 * no other environment does.
 */
@Configuration(proxyBeanMethods = false)
public class RiskConsumerConfig {

    public static final String SEED_FILE = "autoreliance.integration.defect-history.seed-file";

    @Bean(initMethod = "seed")
    @ConditionalOnProperty(name = SEED_FILE)
    public DefectHistorySeeder defectHistorySeeder(@Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE) DataSource dataSource,
            @Qualifier(IntegrationIntelligencePersistence.FLYWAY) Flyway migrated, Environment env) {
        return new DefectHistorySeeder(dataSource, java.nio.file.Path.of(env.getRequiredProperty(SEED_FILE)), tenants(env));
    }

    @Bean
    @ConditionalOnProperty(name = "KAFKA_BOOTSTRAP_SERVERS")
    public RiskConsumerRunner riskConsumerRunner(@Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE) DataSource dataSource, Environment env) {
        String bootstrap = env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS");
        Set<UUID> tenants = tenants(env);
        InboxConsumer.Settings settings = InboxConsumer.Settings.of(IntegrationIntelligencePersistence.SCHEMA, RiskProjection.GROUP,
                "integration-intelligence", Set.of(RiskProjection.TOPIC));
        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(InboxConsumer.consumerProperties(bootstrap, RiskProjection.GROUP,
                RiskProjection.GROUP), new StringDeserializer(), new ByteArrayDeserializer());
        KafkaProducer<String, byte[]> deadLetters = new KafkaProducer<>(OutboxRelay.producerProperties(bootstrap, RiskProjection.GROUP + "-dlt"));
        InboxConsumer inbox = new InboxConsumer(dataSource, settings, () -> tenants, consumer, deadLetters, new RiskProjection());
        return new RiskConsumerRunner(inbox, consumer, deadLetters);
    }

    static Set<UUID> tenants(Environment env) {
        return Arrays.stream(env.getProperty(IdentityConsumerConfig.TENANTS, "").split("[,\\s]+")).filter(s -> !s.isBlank()).map(UUID::fromString)
                .collect(Collectors.toUnmodifiableSet());
    }

    /** Runs the inbox consumer's poll loop on its own thread between context start and stop. */
    public static final class RiskConsumerRunner implements SmartLifecycle {
        private static final Logger LOG = LoggerFactory.getLogger(RiskConsumerRunner.class);
        private final InboxConsumer inbox;
        private final KafkaConsumer<String, byte[]> consumer;
        private final KafkaProducer<String, byte[]> deadLetters;
        private volatile boolean running;
        private Thread thread;

        RiskConsumerRunner(InboxConsumer inbox, KafkaConsumer<String, byte[]> consumer, KafkaProducer<String, byte[]> deadLetters) {
            this.inbox = inbox;
            this.consumer = consumer;
            this.deadLetters = deadLetters;
        }

        @Override
        public void start() {
            running = true;
            thread = new Thread(this::run, RiskProjection.GROUP);
            thread.setDaemon(true);
            thread.start();
        }

        private void run() {
            try {
                inbox.subscribe();
                while (running) {
                    try {
                        inbox.pollOnce(Duration.ofSeconds(1));
                    } catch (InboxConsumer.DeliveryException e) {
                        LOG.warn("risk consumer: a record was not delivered and is redelivered ({})", e.getClass().getSimpleName());
                        Thread.sleep(2000);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                if (running) {
                    LOG.error("the risk consumer stopped ({}); ending the process", e.getClass().getSimpleName(), e);
                    Runtime.getRuntime().halt(1);
                }
            } finally {
                consumer.close(Duration.ofSeconds(5));
                deadLetters.close(Duration.ofSeconds(5));
            }
        }

        @Override
        public void stop() {
            running = false;
            consumer.wakeup();
            if (thread != null) {
                try {
                    thread.join(10_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        public boolean isRunning() {
            return running;
        }
    }
}
