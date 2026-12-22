package com.autoreliance.integrationintelligence.impact;

import com.autoreliance.inbox.InboxConsumer;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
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
 * The Impact_Analyzer and its firmware.change.committed consumer (task 9.4). The analyzer exists whenever the Dependency_Graph does (the
 * submission API checks the artifact with it); {@code autoreliance.integration.impact.max-depth} sets the depth limit (default
 * {@value #DEFAULT_MAX_DEPTH}, at most {@link ImpactAnalyzer#MAX_DEPTH_LIMIT}). The consumer (group integration-intelligence-change, dead
 * letters in dlt.integration-intelligence-change) runs through the shared inbox consumer on its own polling thread, only when
 * {@code KAFKA_BOOTSTRAP_SERVERS} is set; it needs the graph, so Kafka without the Neo4j URI fails the start. The authorized tenants are
 * {@code autoreliance.integration.tenants}. A polling thread that dies ends the process.
 */
@Configuration(proxyBeanMethods = false)
public class ImpactConsumerConfig {

    public static final String MAX_DEPTH = "autoreliance.integration.impact.max-depth";
    public static final int DEFAULT_MAX_DEPTH = 4;

    @Bean
    @ConditionalOnProperty(name = "autoreliance.neo4j.integration.uri")
    public ImpactAnalyzer impactAnalyzer(DependencyGraphRepository graph, Environment env) {
        return new ImpactAnalyzer(graph, env.getProperty(MAX_DEPTH, Integer.class, DEFAULT_MAX_DEPTH));
    }

    @Bean
    @ConditionalOnProperty(name = "KAFKA_BOOTSTRAP_SERVERS")
    public ImpactConsumerRunner impactConsumerRunner(@Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE) DataSource dataSource,
            ObjectProvider<ImpactAnalyzer> analyzer, ObjectProvider<DependencyGraphRepository> graph, Environment env) {
        ImpactAnalyzer impact = analyzer.getIfAvailable();
        if (impact == null || graph.getIfAvailable() == null) {
            throw new IllegalStateException("the impact consumer needs the Dependency_Graph: set autoreliance.neo4j.integration.uri");
        }
        String bootstrap = env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS");
        Set<UUID> tenants = Arrays.stream(env.getProperty(IdentityConsumerConfig.TENANTS, "").split("[,\\s]+")).filter(s -> !s.isBlank())
                .map(UUID::fromString).collect(Collectors.toUnmodifiableSet());
        InboxConsumer.Settings settings = InboxConsumer.Settings.of(IntegrationIntelligencePersistence.SCHEMA, ImpactProjection.GROUP,
                "integration-intelligence", Set.of(ImpactProjection.TOPIC));
        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(InboxConsumer.consumerProperties(bootstrap, ImpactProjection.GROUP,
                ImpactProjection.GROUP), new StringDeserializer(), new ByteArrayDeserializer());
        KafkaProducer<String, byte[]> deadLetters = new KafkaProducer<>(OutboxRelay.producerProperties(bootstrap, ImpactProjection.GROUP + "-dlt"));
        InboxConsumer inbox = new InboxConsumer(dataSource, settings, () -> tenants, consumer, deadLetters, new ImpactProjection(impact));
        return new ImpactConsumerRunner(inbox, consumer, deadLetters);
    }

    /** Runs the inbox consumer's poll loop on its own thread between context start and stop. */
    public static final class ImpactConsumerRunner implements SmartLifecycle {
        private static final Logger LOG = LoggerFactory.getLogger(ImpactConsumerRunner.class);
        private final InboxConsumer inbox;
        private final KafkaConsumer<String, byte[]> consumer;
        private final KafkaProducer<String, byte[]> deadLetters;
        private volatile boolean running;
        private Thread thread;

        ImpactConsumerRunner(InboxConsumer inbox, KafkaConsumer<String, byte[]> consumer, KafkaProducer<String, byte[]> deadLetters) {
            this.inbox = inbox;
            this.consumer = consumer;
            this.deadLetters = deadLetters;
        }

        @Override
        public void start() {
            running = true;
            thread = new Thread(this::run, ImpactProjection.GROUP);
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
                        LOG.warn("impact consumer: a record was not delivered and is redelivered ({})", e.getClass().getSimpleName());
                        Thread.sleep(2000);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                if (running) {
                    LOG.error("the impact consumer stopped ({}); ending the process", e.getClass().getSimpleName(), e);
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
