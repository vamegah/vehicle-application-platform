package com.autoreliance.integrationintelligence.identity;

import com.autoreliance.inbox.InboxConsumer;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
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
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * The vehicle.identity.resolved consumer of integration-intelligence (task 9.2): group integration-intelligence-identity, dead letters in
 * dlt.integration-intelligence-identity, through the shared inbox consumer, on a polling thread of its own, plus the retry sweeper of the
 * held events on a second thread. Present only when {@code KAFKA_BOOTSTRAP_SERVERS} is set; it needs the Neo4j graph, so a context with
 * Kafka but without {@code autoreliance.neo4j.integration.uri} fails to start rather than consume into nothing. The authorized tenants are
 * {@code autoreliance.integration.tenants}. A thread that dies ends the process, so the context never looks healthy without its consumer.
 *
 * <p>Settings: {@code autoreliance.integration.identity.retry.max-attempts} (default 5) and {@code .interval} (ISO-8601 duration, default
 * PT30S): a held event lives about {@code max-attempts x interval} before it is dead-lettered.
 */
@Configuration(proxyBeanMethods = false)
public class IdentityConsumerConfig {

    public static final String TENANTS = "autoreliance.integration.tenants";
    public static final String RETRY = "autoreliance.integration.identity.retry";

    @Bean
    @ConditionalOnProperty(name = "KAFKA_BOOTSTRAP_SERVERS")
    public IdentityConsumerRunner identityConsumerRunner(@Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE) DataSource dataSource,
            ObjectProvider<DependencyGraphRepository> graph, Environment env) {
        DependencyGraphRepository repository = graph.getIfAvailable();
        if (repository == null) {
            throw new IllegalStateException("the identity consumer needs the Dependency_Graph: set autoreliance.neo4j.integration.uri");
        }
        String bootstrap = env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS");
        Set<UUID> tenants = Arrays.stream(env.getProperty(TENANTS, "").split("[,\\s]+")).filter(s -> !s.isBlank())
                .map(UUID::fromString).collect(Collectors.toUnmodifiableSet());
        IdentityGraphProjection projection = new IdentityGraphProjection(repository);
        InboxConsumer.Settings settings = InboxConsumer.Settings.of(IntegrationIntelligencePersistence.SCHEMA, IdentityGraphProjection.GROUP,
                "integration-intelligence", Set.of(IdentityGraphProjection.TOPIC));
        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(InboxConsumer.consumerProperties(bootstrap, IdentityGraphProjection.GROUP,
                IdentityGraphProjection.GROUP), new StringDeserializer(), new ByteArrayDeserializer());
        KafkaProducer<String, byte[]> deadLetters = new KafkaProducer<>(OutboxRelay.producerProperties(bootstrap, IdentityGraphProjection.GROUP + "-dlt"));
        InboxConsumer inbox = new InboxConsumer(dataSource, settings, () -> tenants, consumer, deadLetters, projection);
        IdentityRetrySweeper sweeper = new IdentityRetrySweeper(dataSource, projection, () -> tenants, deadLetters,
                env.getProperty(RETRY + ".max-attempts", Integer.class, 5), settings.deadLetterTimeout());
        Duration interval = Duration.parse(env.getProperty(RETRY + ".interval", "PT30S"));
        return new IdentityConsumerRunner(inbox, consumer, deadLetters, sweeper, interval);
    }

    /** Runs the inbox consumer's poll loop and the retry sweeper, each on its own thread, between context start and stop. */
    public static final class IdentityConsumerRunner implements SmartLifecycle {
        private static final Logger LOG = LoggerFactory.getLogger(IdentityConsumerRunner.class);
        private final InboxConsumer inbox;
        private final KafkaConsumer<String, byte[]> consumer;
        private final KafkaProducer<String, byte[]> deadLetters;
        private final IdentityRetrySweeper sweeper;
        private final Duration interval;
        private volatile boolean running;
        private Thread poller;
        private Thread sweep;

        IdentityConsumerRunner(InboxConsumer inbox, KafkaConsumer<String, byte[]> consumer, KafkaProducer<String, byte[]> deadLetters,
                IdentityRetrySweeper sweeper, Duration interval) {
            this.inbox = inbox;
            this.consumer = consumer;
            this.deadLetters = deadLetters;
            this.sweeper = sweeper;
            this.interval = interval;
        }

        @Override
        public void start() {
            running = true;
            poller = new Thread(this::poll, IdentityGraphProjection.GROUP);
            poller.setDaemon(true);
            poller.start();
            sweep = new Thread(this::sweepLoop, IdentityGraphProjection.GROUP + "-retry");
            sweep.setDaemon(true);
            sweep.start();
        }

        private void poll() {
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
            }
        }

        private void sweepLoop() {
            try {
                while (running) {
                    Thread.sleep(interval.toMillis());
                    if (running) {
                        sweeper.sweep();
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void stop() {
            running = false;
            consumer.wakeup();
            if (sweep != null) {
                sweep.interrupt();
            }
            for (Thread t : new Thread[] {poller, sweep}) {
                if (t != null) {
                    try {
                        t.join(10_000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            deadLetters.close(Duration.ofSeconds(5));
        }

        @Override
        public boolean isRunning() {
            return running;
        }
    }
}
