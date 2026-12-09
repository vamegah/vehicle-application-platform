package com.autoreliance.legacyintegration.connector;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AntiCorruptionLayer;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.EnableScheduling;
/**
 * Wiring of the Connector_Framework (task 7.2a). Configuration (no secret is ever configured here):
 * <ul>
 * <li>{@code autoreliance.connectors.tenants}: the tenant IDs the connectors run for (comma-separated; empty means no run);</li>
 * <li>{@code autoreliance.connectors.fixed-delay} and {@code initial-delay}: the schedule (default PT5M after PT1M);</li>
 * <li>{@code autoreliance.connectors.backoff.initial}, {@code .max}, {@code .max-attempts}: the connection retry (default PT1S, PT30S, 5);</li>
 * <li>{@code autoreliance.connectors.settings.<connectorName>.*}: the non-secret settings each connector's configure() receives.</li>
 * <li>{@code autoreliance.connectors.sample.enabled}: registers the Sample_Connector over the FICTIONAL seed tables (off by default).</li>
 * <li>{@code autoreliance.connectors.azure-devops.enabled}, {@code autoreliance.connectors.jenkins.enabled}: register the CI connectors
 * (off by default; an unconfigured connector does nothing). Their per-tenant base URL and token are in the tenant's connector secret.</li>
 * <li>{@code autoreliance.connectors.test-results.pending-max-age}: how long a test result waits for its software artifact (PT24H).</li>
 * </ul>
 * The credential source is the Vault one from task 7.2b; until a credential source bean exists, every run fails closed with
 * {@code credential-unavailable}.
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class ConnectorFrameworkConfig {
    @Bean
    public AntiCorruptionLayer antiCorruptionLayer() {
        return new AntiCorruptionLayer();
    }
    @Bean
    public ConnectorRunner connectorRunner(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource, AntiCorruptionLayer acl,
            ObjectProvider<ConnectorCredential.Source> credentials, Environment env) {
        Backoff backoff = new Backoff(env.getProperty("autoreliance.connectors.backoff.initial", Duration.class, Duration.ofSeconds(1)),
                env.getProperty("autoreliance.connectors.backoff.max", Duration.class, Duration.ofSeconds(30)),
                env.getProperty("autoreliance.connectors.backoff.max-attempts", Integer.class, 5), Backoff.Sleeper.REAL);
        ConnectorCredential.Source source = credentials.getIfAvailable(() -> (tenant, connector) -> {
            throw new ConnectorRunner.CredentialUnavailable("no credential source is configured");
        });
        return new ConnectorRunner(dataSource, acl, source, backoff, Clock.systemUTC())
                .withPendingMaxAge(env.getProperty("autoreliance.connectors.test-results.pending-max-age", Duration.class, Duration.ofHours(24)));
    }
    /** The Sample_Connector over the FICTIONAL seed source tables (task 7.3a); only when {@code autoreliance.connectors.sample.enabled=true}. */
    @Bean
    @ConditionalOnProperty(name = "autoreliance.connectors.sample.enabled", havingValue = "true")
    public SampleConnector sampleConnector(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource) {
        return new SampleConnector(dataSource);
    }
    /** The Azure DevOps CI connector (task 7.3c); only when {@code autoreliance.connectors.azure-devops.enabled=true}. */
    @Bean
    @ConditionalOnProperty(name = "autoreliance.connectors.azure-devops.enabled", havingValue = "true")
    public com.autoreliance.legacyintegration.connector.ci.AzureDevOpsConnector azureDevOpsConnector() {
        return new com.autoreliance.legacyintegration.connector.ci.AzureDevOpsConnector();
    }
    /** The Jenkins CI connector (task 7.3c); only when {@code autoreliance.connectors.jenkins.enabled=true}. */
    @Bean
    @ConditionalOnProperty(name = "autoreliance.connectors.jenkins.enabled", havingValue = "true")
    public com.autoreliance.legacyintegration.connector.ci.JenkinsConnector jenkinsConnector() {
        return new com.autoreliance.legacyintegration.connector.ci.JenkinsConnector();
    }
    @Bean
    public ConnectorScheduler connectorScheduler(ConnectorRunner runner, ObjectProvider<Connector> connectors, Environment env) {
        Binder binder = Binder.get(env);
        List<Connector> all = connectors.orderedStream().toList();
        for (Connector connector : all) {
            if (!connector.name().matches("^[a-z][a-z0-9-]{0,63}$")) {
                throw new IllegalStateException("not a connector name: " + connector.name());
            }
            connector.configure(binder.bind("autoreliance.connectors.settings." + connector.name(), Bindable.mapOf(String.class, String.class))
                    .orElse(Map.of()));
        }
        return new ConnectorScheduler(runner, all, tenants(env));
    }
    /** The tenant IDs of {@code autoreliance.connectors.tenants}, canonical and distinct; also the StorageProvider's tenants (task 7.7b). */
    public static List<String> tenants(Environment env) {
        return Arrays.stream(env.getProperty("autoreliance.connectors.tenants", "").split("[,\\s]+"))
                .filter(s -> !s.isBlank()).map(s -> UUID.fromString(s).toString()).distinct().toList();
    }
}
