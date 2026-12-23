package com.autoreliance.configurationassurance;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Task 10.1 tests (Req 21.3, 21.4): configuration-assurance starts alone with only its PostgreSQL datasource and reports healthy on its own
 * indicator; it holds no Neo4j connection settings (no bound property names Neo4j, and its application.yml and sources name none), so only
 * integration-intelligence can reach the Dependency_Graph. The repository check scripts/tests/test_repository_neo4j_credentials.py covers its
 * dependencies and the deployable.
 */
@SpringBootTest
class ConfigurationContextIsolationTest {

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        registry.add("autoreliance.db.configuration.url", pg::jdbcUrl);
        registry.add("autoreliance.db.configuration.password", () -> pg.credentialFor("configuration"));
    }

    @Autowired
    ApplicationContext context;

    @Autowired
    ConfigurableEnvironment environment;

    @Test
    void theContextStartsAloneAndReportsHealthyOnItsOwnIndicator() {
        HealthIndicator own = context.getBean(ConfigurationAssurancePersistence.HEALTH, HealthIndicator.class);
        assertThat(own.health().getStatus()).isEqualTo(Status.UP);
        assertThat(context.containsBean("integrationDatabase")).as("no integration-intelligence bean").isFalse();
        assertThat(context.containsBean("integrationGraph")).isFalse();
    }

    @Test
    void theContextHoldsNoNeo4jConnectionSettings() throws Exception {
        for (var source : environment.getPropertySources()) {
            if (source instanceof EnumerablePropertySource<?> e) {
                for (String name : e.getPropertyNames()) {
                    assertThat(name.toLowerCase()).as("property %s of %s", name, source.getName()).doesNotContain("neo4j");
                }
            }
        }
        // The driver's absence from this context's dependencies is rule 4 of scripts/tests/test_repository_neo4j_credentials.py.
        try (Stream<Path> files = Files.walk(Path.of("src", "main"))) {
            List<Path> offenders = files.filter(Files::isRegularFile).filter(f -> {
                try {
                    return Files.readString(f).toLowerCase().contains("neo4j");
                } catch (java.io.IOException ex) {
                    throw new java.io.UncheckedIOException(ex);
                }
            }).toList();
            assertThat(offenders).as("no source or configuration file names Neo4j").isEmpty();
        }
    }
}
