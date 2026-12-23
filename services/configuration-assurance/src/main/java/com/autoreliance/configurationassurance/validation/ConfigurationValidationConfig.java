package com.autoreliance.configurationassurance.validation;

import com.autoreliance.configurationassurance.ConfigurationAssurancePersistence;
import com.autoreliance.graphfacts.GraphFactsClient;
import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboxConsumer;
import com.autoreliance.outbox.OutboxRelay;
import com.zaxxer.hikari.HikariDataSource;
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
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Wiring of the Config_Rule_Engine (task 10.2). Bean names carry the context's name, because the integration-config deployable shares a JVM
 * with integration-intelligence.
 * <ul>
 * <li>{@value #GRAPH_FACTS}: the context's {@link GraphFactsClient}, the {@link UnavailableGraphFactsClient} until task 10.6 wires the real
 * binding. It is injected by name, never by type, so integration-intelligence's in-process binding in the same JVM is not picked up yet.</li>
 * <li>{@value #TENANTS}: the authorized tenants of both consumers. {@value #DISABLED_RULES}{@code .<tenantId>}: the rule IDs that tenant
 * disables (comma-separated); every other built-in rule is enabled.</li>
 * <li>The consumers of groups configuration-assurance-identity and configuration-assurance-impact run only with {@code KAFKA_BOOTSTRAP_SERVERS},
 * each on its own polling thread; one that dies ends the process. The outbox relay runs as the {@value #RELAY_ROLE} role only with Kafka and
 * {@value #RELAY_PASSWORD}.</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class ConfigurationValidationConfig {

    public static final String GRAPH_FACTS = "configurationGraphFactsClient";
    public static final String TENANTS = "autoreliance.configuration.tenants";
    public static final String DISABLED_RULES = "autoreliance.configuration.rules.disabled";
    public static final String RELAY_ROLE = ConfigurationAssurancePersistence.SCHEMA + "_relay";
    static final String RELAY_PASSWORD = "AUTORELIANCE_DB_CONFIGURATION_RELAY_PASSWORD";

    @Bean(name = GRAPH_FACTS)
    public GraphFactsClient configurationGraphFactsClient() {
        return new UnavailableGraphFactsClient();
    }

    @Bean
    public SnapshotValidator configurationSnapshotValidator(@Qualifier(GRAPH_FACTS) GraphFactsClient graphFacts, Environment env) {
        return new SnapshotValidator(graphFacts, tenant -> Arrays.stream(env.getProperty(DISABLED_RULES + "." + tenant, "").split("[,\\s]+"))
                .filter(s -> !s.isBlank()).collect(Collectors.toUnmodifiableSet()));
    }

    @Bean
    @ConditionalOnProperty(name = "KAFKA_BOOTSTRAP_SERVERS")
    public InboxRunner configurationIdentityConsumerRunner(@Qualifier(ConfigurationAssurancePersistence.DATA_SOURCE) DataSource dataSource,
            SnapshotValidator validator, Environment env) {
        return InboxRunner.create(dataSource, env, SnapshotIdentityHandler.GROUP, SnapshotIdentityHandler.TOPIC, new SnapshotIdentityHandler(validator));
    }

    @Bean
    @ConditionalOnProperty(name = "KAFKA_BOOTSTRAP_SERVERS")
    public InboxRunner configurationImpactConsumerRunner(@Qualifier(ConfigurationAssurancePersistence.DATA_SOURCE) DataSource dataSource,
            SnapshotValidator validator, Environment env) {
        return InboxRunner.create(dataSource, env, ImpactHandler.GROUP, ImpactHandler.TOPIC, new ImpactHandler(validator));
    }

    @Bean(name = "configurationRelayDataSource", destroyMethod = "close")
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", RELAY_PASSWORD})
    public HikariDataSource configurationRelayDataSource(Environment env) {
        HikariDataSource ds = new HikariDataSource();
        ds.setPoolName(RELAY_ROLE);
        ds.setJdbcUrl(env.getRequiredProperty("autoreliance.db." + ConfigurationAssurancePersistence.SCHEMA + ".url"));
        ds.setUsername(RELAY_ROLE);
        ds.setPassword(env.getRequiredProperty(RELAY_PASSWORD));
        ds.setMaximumPoolSize(2);
        return ds;
    }

    @Bean(name = "configurationRelayProducer", destroyMethod = "close")
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", RELAY_PASSWORD})
    public KafkaProducer<String, byte[]> configurationRelayProducer(Environment env) {
        return new KafkaProducer<>(OutboxRelay.producerProperties(env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS"), "configuration-assurance-outbox-relay"));
    }

    @Bean
    @ConditionalOnProperty(name = {"KAFKA_BOOTSTRAP_SERVERS", RELAY_PASSWORD})
    public ConfigurationOutboxRelayJob configurationOutboxRelayJob(@Qualifier("configurationRelayDataSource") HikariDataSource relay,
            @Qualifier("configurationRelayProducer") KafkaProducer<String, byte[]> producer) {
        return new ConfigurationOutboxRelayJob(new OutboxRelay(relay, ConfigurationAssurancePersistence.SCHEMA, producer, 100, Duration.ofSeconds(30)));
    }

    static Set<UUID> tenants(Environment env) {
        return Arrays.stream(env.getProperty(TENANTS, "").split("[,\\s]+")).filter(s -> !s.isBlank()).map(UUID::fromString)
                .collect(Collectors.toUnmodifiableSet());
    }

    /** One relay pass per tick; a failed pass is logged and retried. */
    public static final class ConfigurationOutboxRelayJob {
        private static final Logger LOG = LoggerFactory.getLogger(ConfigurationOutboxRelayJob.class);
        private final OutboxRelay relay;

        ConfigurationOutboxRelayJob(OutboxRelay relay) {
            this.relay = relay;
        }

        @Scheduled(fixedDelayString = "${autoreliance.outbox.relay.fixed-delay:PT2S}")
        public void publish() {
            try {
                OutboxRelay.Result result = relay.publishPending();
                if (result.failed() > 0) {
                    LOG.warn("configuration outbox relay: {} published, {} failed (retried next pass)", result.published(), result.failed());
                }
            } catch (Exception e) {
                LOG.warn("configuration outbox relay pass failed ({}); retried next pass", e.getClass().getSimpleName());
            }
        }
    }

    /** Runs one inbox consumer's poll loop on its own thread between context start and stop. */
    public static final class InboxRunner implements SmartLifecycle {
        private static final Logger LOG = LoggerFactory.getLogger(InboxRunner.class);
        private final String group;
        private final InboxConsumer inbox;
        private final KafkaConsumer<String, byte[]> consumer;
        private final KafkaProducer<String, byte[]> deadLetters;
        private volatile boolean running;
        private Thread thread;

        private InboxRunner(String group, InboxConsumer inbox, KafkaConsumer<String, byte[]> consumer, KafkaProducer<String, byte[]> deadLetters) {
            this.group = group;
            this.inbox = inbox;
            this.consumer = consumer;
            this.deadLetters = deadLetters;
        }

        static InboxRunner create(DataSource dataSource, Environment env, String group, String topic, EventHandler handler) {
            String bootstrap = env.getRequiredProperty("KAFKA_BOOTSTRAP_SERVERS");
            Set<UUID> tenants = tenants(env);
            InboxConsumer.Settings settings = InboxConsumer.Settings.of(ConfigurationAssurancePersistence.SCHEMA, group, "configuration-assurance",
                    Set.of(topic));
            KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(InboxConsumer.consumerProperties(bootstrap, group, group), new StringDeserializer(),
                    new ByteArrayDeserializer());
            KafkaProducer<String, byte[]> deadLetters = new KafkaProducer<>(OutboxRelay.producerProperties(bootstrap, group + "-dlt"));
            return new InboxRunner(group, new InboxConsumer(dataSource, settings, () -> tenants, consumer, deadLetters, handler), consumer, deadLetters);
        }

        @Override
        public void start() {
            running = true;
            thread = new Thread(this::run, group);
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
                        LOG.warn("{}: a record was not delivered and is redelivered ({})", group, e.getClass().getSimpleName());
                        Thread.sleep(2000);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                if (running) {
                    LOG.error("the {} consumer stopped ({}); ending the process", group, e.getClass().getSimpleName(), e);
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
