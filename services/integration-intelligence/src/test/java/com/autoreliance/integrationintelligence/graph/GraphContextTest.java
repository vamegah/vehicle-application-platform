package com.autoreliance.integrationintelligence.graph;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.Driver;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Task 9.1: the context with PostgreSQL and Neo4j configured starts, applies the graph constraints, exposes the tenant-scoped repository, and
 * reports integrationGraph UP. Fictional data only.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest
class GraphContextTest {
    @DynamicPropertySource
    static void stores(DynamicPropertyRegistry registry) throws Exception {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        registry.add("autoreliance.db.integration.url", pg::jdbcUrl);
        registry.add("autoreliance.db.integration.password", () -> pg.credentialFor("integration"));
        var neo4j = Neo4jTestGraph.shared();
        registry.add(IntegrationGraphConfig.PREFIX + ".uri", neo4j::getBoltUrl);
        registry.add(IntegrationGraphConfig.PREFIX + ".password", Neo4jTestGraph::password);
    }

    @Autowired
    ApplicationContext context;
    @Autowired
    @Qualifier(IntegrationGraphConfig.HEALTH)
    HealthIndicator graphHealth;
    @Autowired
    @Qualifier(IntegrationGraphConfig.DRIVER)
    Driver driver;
    @Autowired
    DependencyGraphRepository repository;

    @Test
    void theGraphIsWiredTheConstraintsExistAndTheHealthIsUp() {
        assertThat(graphHealth.health().getStatus()).isEqualTo(Status.UP);
        try (var s = driver.session()) {
            assertThat(s.run("SHOW CONSTRAINTS YIELD name").list()).hasSizeGreaterThanOrEqualTo(DependencyGraph.LABELS.size());
        }
        UUID tenant = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
        UUID ecu = UUID.randomUUID();
        repository.mergeNode(tenant, DependencyGraph.ECU, ecu, Map.of("name", "fictional"));
        assertThat(repository.find(tenant, DependencyGraph.ECU, ecu)).isPresent();
        assertThat(context.getBeansOfType(Driver.class)).hasSize(1);
    }
}
