package com.autoreliance.integrationintelligence.graph;

import com.autoreliance.tenancy.graph.TenantGraph;
import java.time.Duration;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * The context's Neo4j wiring (task 9.1, decided by the user on 2026-12-18). This context is the only holder of Neo4j credentials (Req 21.3):
 * the settings live under {@value #PREFIX} ({@code AUTORELIANCE_NEO4J_INTEGRATION_URI} and {@code _PASSWORD}; user {@code neo4j} unless
 * {@code .username} is set, because Neo4j 5 Community has no role-based access), and only this class reads them. No other context of the
 * shared deployable binds them.
 *
 * <p>The graph beans exist only when the URI is set, so the context still starts with PostgreSQL alone. When it is set, an unreachable
 * database or a failed constraint fails the start. The health indicator {@value #HEALTH} is always present in the context's health group:
 * {@code UNKNOWN} (configured: false) without a URI, which leaves the group's status to the database, and otherwise {@code UP} or
 * {@code DOWN}. The contracted health route still reports the context's database only.
 */
@Configuration(proxyBeanMethods = false)
public class IntegrationGraphConfig {
    public static final String PREFIX = "autoreliance.neo4j.integration";
    public static final String DRIVER = "integrationNeo4jDriver";
    public static final String HEALTH = "integrationGraph";

    @Bean(name = DRIVER, destroyMethod = "close")
    @ConditionalOnProperty(name = PREFIX + ".uri")
    public Driver integrationNeo4jDriver(Environment env) {
        Driver driver = GraphDatabase.driver(env.getRequiredProperty(PREFIX + ".uri"),
                AuthTokens.basic(env.getProperty(PREFIX + ".username", "neo4j"), env.getRequiredProperty(PREFIX + ".password")),
                Config.builder().withConnectionTimeout(Duration.ofSeconds(10).toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS).build());
        try {
            driver.verifyConnectivity();
        } catch (RuntimeException e) {
            driver.close();
            throw new IllegalStateException("integration-intelligence cannot reach its Neo4j database (" + e.getClass().getSimpleName() + ")");
        }
        return driver;
    }

    @Bean(initMethod = "apply")
    @ConditionalOnProperty(name = PREFIX + ".uri")
    public DependencyGraphSchema dependencyGraphSchema(@Qualifier(DRIVER) Driver driver) {
        return new DependencyGraphSchema(driver);
    }

    @Bean
    @ConditionalOnProperty(name = PREFIX + ".uri")
    public DependencyGraphRepository dependencyGraphRepository(@Qualifier(DRIVER) Driver driver, DependencyGraphSchema schema) {
        return new DependencyGraphRepository(new TenantGraph(driver));
    }

    @Bean(name = HEALTH)
    public HealthIndicator integrationGraph(@Qualifier(DRIVER) ObjectProvider<Driver> driver) {
        return () -> {
            Driver d = driver.getIfAvailable();
            if (d == null) {
                return Health.unknown().withDetail("configured", false).build();
            }
            try {
                d.verifyConnectivity();
                return Health.up().withDetail("configured", true).build();
            } catch (RuntimeException e) {
                return Health.down().withDetail("configured", true).withDetail("error", e.getClass().getSimpleName()).build();
            }
        };
    }
}
