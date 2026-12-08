package com.autoreliance.legacyintegration.identity;
import com.autoreliance.inbox.InboxConsumer;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
/**
 * The vehicle.identity.resolved consumer of legacy-integration (task 7.3b): group legacy-integration-identity, dead letters in
 * dlt.legacy-integration-identity, through the shared inbox consumer, on a polling thread of its own. Present only when
 * {@code KAFKA_BOOTSTRAP_SERVERS} is set. The authorized tenants are the connector tenants ({@code autoreliance.connectors.tenants}).
 * A polling thread that dies ends the process, so the context never looks healthy without its consumer. It is not a scheduled job.
 */
@Configuration(proxyBeanMethods = false)
public class IdentityConsumerConfig {
    @Bean
    @ConditionalOnProperty(name = "KAFKA_BOOTSTRAP_SERVERS")
    public IdentityConsumerRunner identityConsumerRunner(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource, Environment env) {
        String bootstrap = env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS");
        Set<UUID> tenants = Arrays.stream(env.getProperty("autoreliance.connectors.tenants", "").split("[,\\s]+")).filter(s -> !s.isBlank())
                .map(UUID::fromString).collect(Collectors.toUnmodifiableSet());
        InboxConsumer.Settings settings = InboxConsumer.Settings.of(LegacyIntegrationPersistence.SCHEMA, SoftwareArtifactProjection.GROUP,
                "legacy-integration", Set.of(SoftwareArtifactProjection.TOPIC));
        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(InboxConsumer.consumerProperties(bootstrap, SoftwareArtifactProjection.GROUP,
                SoftwareArtifactProjection.GROUP), new StringDeserializer(), new ByteArrayDeserializer());
        KafkaProducer<String, byte[]> deadLetters = new KafkaProducer<>(OutboxRelay.producerProperties(bootstrap, SoftwareArtifactProjection.GROUP + "-dlt"));
        InboxConsumer inbox = new InboxConsumer(dataSource, settings, () -> tenants, consumer, deadLetters, new SoftwareArtifactProjection());
        return new IdentityConsumerRunner(inbox, consumer, deadLetters);
    }
    /** Runs the inbox consumer's poll loop on its own thread between context start and stop. */
    public static final class IdentityConsumerRunner implements SmartLifecycle {
        private static final Logger LOG = LoggerFactory.getLogger(IdentityConsumerRunner.class);
        private final InboxConsumer inbox;
        private final KafkaConsumer<String, byte[]> consumer;
        private final KafkaProducer<String, byte[]> deadLetters;
        private volatile boolean running;
        private Thread thread;
        IdentityConsumerRunner(InboxConsumer inbox, KafkaConsumer<String, byte[]> consumer, KafkaProducer<String, byte[]> deadLetters) {
            this.inbox = inbox;
            this.consumer = consumer;
            this.deadLetters = deadLetters;
        }
        @Override
        public void start() {
            running = true;
            thread = new Thread(this::run, SoftwareArtifactProjection.GROUP);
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
                        LOG.warn("identity consumer: a record was not delivered and is redelivered ({})", e.getClass().getSimpleName());
                        Thread.sleep(2000);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                if (running) {
                    LOG.error("the identity consumer stopped ({}); ending the process", e.getClass().getSimpleName(), e);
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
