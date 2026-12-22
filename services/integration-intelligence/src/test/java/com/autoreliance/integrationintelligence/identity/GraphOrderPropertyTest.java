package com.autoreliance.integrationintelligence.identity;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.tenancy.graph.TenantCypher;
import com.autoreliance.tenancy.graph.TenantGraph;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.Size;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;

/**
 * Task 9.3 property test (jqwik, 100 tries), Property 8: graph state is order- and duplicate-tolerant (Req 4.4). The real handler of task 9.2
 * runs on PostgreSQL and Neo4j Testcontainers (the images of platform/docker-compose.yml). A generated scenario is a few software artifacts
 * (each with versions) and a few configuration snapshots (each with versions, each version naming a non-empty subset of the artifacts). Its
 * events are applied once, in version order (artifacts first, then snapshots, each entity by ascending version), to one fresh tenant. Three
 * shuffled streams with duplicates of the same events are each applied to their own fresh tenant. The property: every stream ends in the
 * same graph (nodes with their versions, relationships) as the in-order run, and holds nothing in the retry buffer, because every artifact
 * eventually arrives. A software artifact's attributes are fixed per Canonical_ID (they are the triple the ID is resolved from), so its
 * versions re-assert the same ECU and calibration. All data is fictional.
 */
class GraphOrderPropertyTest {
    // Feature: autoreliance-phase1-foundation-release-wedge, Property 8: Graph state is order- and duplicate-tolerant

    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final List<String> ECUS = List.of("FIC-ECU-A", "FIC-ECU-B");
    static final List<String> CALIBRATIONS = List.of("FIC-CAL-1", "FIC-CAL-2", "FIC-CAL-3");

    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    static Driver driver;
    static IdentityGraphProjection projection;

    @BeforeContainer
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        dataSource.setMaximumPoolSize(2);
        new IntegrationIntelligencePersistence().integrationFlyway(dataSource).migrate();
        driver = GraphDatabase.driver(Neo4jTestGraph.shared().getBoltUrl(), AuthTokens.basic("neo4j", Neo4jTestGraph.password()));
        new DependencyGraphSchema(driver).apply();
        projection = new IdentityGraphProjection(new DependencyGraphRepository(new TenantGraph(driver)));
    }

    @AfterContainer
    static void stop() {
        if (driver != null) {
            driver.close();
        }
        if (dataSource != null) {
            dataSource.close();
        }
    }

    // ------------------------------------------------------------------ the property

    @Property(tries = 100)
    void anyOrderWithDuplicatesEndsInTheStateOfInOrderDelivery(@ForAll long scenarioSeed, @ForAll @Size(3) List<Long> streamSeeds) throws Exception {
        Scenario scenario = Scenario.generate(new Random(scenarioSeed));
        List<Step> inOrder = scenario.inOrder();

        UUID reference = UUID.randomUUID();
        for (Step s : inOrder) {
            apply(reference, s.event(scenario, reference));
        }
        Set<String> expected = signature(reference);
        assertThat(pending(reference)).as("the in-order run holds nothing").isZero();
        assertThat(expected).as("the in-order graph is not empty").isNotEmpty();

        for (long seed : streamSeeds) {
            UUID tenant = UUID.randomUUID();
            List<Step> stream = stream(inOrder, new Random(seed));
            for (Step s : stream) {
                apply(tenant, s.event(scenario, tenant));
            }
            assertThat(signature(tenant)).as("stream " + stream + " of " + scenario).isEqualTo(expected);
            assertThat(pending(tenant)).as("nothing stays held after every artifact arrived").isZero();
        }
    }

    /** The generator reorders and duplicates for real, so the property does not pass on streams that equal the in-order run. */
    @Example
    void theGeneratedStreamsReorderAndDuplicate() {
        boolean reordered = false;
        boolean duplicated = false;
        for (long seed = 0; seed < 50; seed++) {
            Scenario scenario = Scenario.generate(new Random(seed));
            List<Step> inOrder = scenario.inOrder();
            List<Step> stream = stream(inOrder, new Random(seed + 1000));
            duplicated |= stream.size() > inOrder.size();
            reordered |= !stream.subList(0, Math.min(stream.size(), inOrder.size())).equals(inOrder);
            assertThat(stream).containsAll(inOrder);
        }
        assertThat(reordered).isTrue();
        assertThat(duplicated).isTrue();
    }

    // ------------------------------------------------------------------ scenario and streams

    /** One event of the scenario: an artifact or a snapshot, by index, at a version. */
    record Step(boolean artifact, int index, int version) {
        InboundEvent event(Scenario scenario, UUID tenant) {
            if (artifact) {
                Artifact a = scenario.artifacts().get(index);
                return IdentityGraphProjectionTest.artifact(tenant, artifactId(index), version, a.ecu(), "fw" + index, a.calibration());
            }
            Snapshot s = scenario.snapshots().get(index);
            List<UUID> refs = new ArrayList<>();
            int mask = s.masks().get(version - 1);
            for (int i = 0; i < scenario.artifacts().size(); i++) {
                if ((mask & (1 << i)) != 0) {
                    refs.add(artifactId(i));
                }
            }
            return IdentityGraphProjectionTest.snapshot(tenant, snapshotId(index), version, "r" + index + "." + version, refs.toArray(UUID[]::new));
        }

        @Override
        public String toString() {
            return (artifact ? "A" : "S") + index + "v" + version;
        }
    }

    record Artifact(int versions, String ecu, String calibration) {
    }

    /** {@code masks.get(v - 1)} is the bit set of artifact indexes that version v of the snapshot lists; never empty. */
    record Snapshot(List<Integer> masks) {
    }

    record Scenario(List<Artifact> artifacts, List<Snapshot> snapshots) {
        static Scenario generate(Random r) {
            int artifactCount = 1 + r.nextInt(3);
            List<Artifact> artifacts = new ArrayList<>();
            for (int i = 0; i < artifactCount; i++) {
                artifacts.add(new Artifact(1 + r.nextInt(3), ECUS.get(r.nextInt(ECUS.size())), CALIBRATIONS.get(r.nextInt(CALIBRATIONS.size()))));
            }
            List<Snapshot> snapshots = new ArrayList<>();
            int snapshotCount = 1 + r.nextInt(2);
            for (int i = 0; i < snapshotCount; i++) {
                List<Integer> masks = new ArrayList<>();
                int versions = 1 + r.nextInt(4);
                for (int v = 0; v < versions; v++) {
                    masks.add(1 + r.nextInt((1 << artifactCount) - 1));
                }
                snapshots.add(new Snapshot(masks));
            }
            return new Scenario(artifacts, snapshots);
        }

        /** Every event once, in version order: the artifacts first, then the snapshots, each entity by ascending version. */
        List<Step> inOrder() {
            List<Step> out = new ArrayList<>();
            for (int i = 0; i < artifacts.size(); i++) {
                for (int v = 1; v <= artifacts.get(i).versions(); v++) {
                    out.add(new Step(true, i, v));
                }
            }
            for (int i = 0; i < snapshots.size(); i++) {
                for (int v = 1; v <= snapshots.get(i).masks().size(); v++) {
                    out.add(new Step(false, i, v));
                }
            }
            return out;
        }
    }

    /** Every event at least once and up to three times, in a random order. */
    static List<Step> stream(List<Step> inOrder, Random r) {
        List<Step> out = new ArrayList<>();
        for (Step s : inOrder) {
            int copies = 1 + (r.nextInt(3) == 0 ? r.nextInt(3) : 0);
            for (int i = 0; i < copies; i++) {
                out.add(s);
            }
        }
        Collections.shuffle(out, r);
        return out;
    }

    static UUID artifactId(int index) {
        return UUID.fromString(String.format("00000000-0000-4000-8000-%012d", index + 1));
    }

    static UUID snapshotId(int index) {
        return UUID.fromString(String.format("00000000-0000-4000-9000-%012d", index + 1));
    }

    // ------------------------------------------------------------------ database and graph

    /** Runs the handler the way the inbox consumer does: one transaction, the tenant bound. */
    static void apply(UUID tenant, InboundEvent event) throws Exception {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA))) {
            c.setAutoCommit(false);
            bind(c, tenant);
            projection.handle(c, event);
            c.commit();
        }
    }

    static long pending(UUID tenant) throws Exception {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA))) {
            c.setAutoCommit(false);
            bind(c, tenant);
            return new HeldIdentityEvents().count(c, tenant);
        }
    }

    static void bind(Connection c, UUID tenant) throws Exception {
        try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
            ps.setString(1, tenant.toString());
            ps.executeQuery().close();
        }
    }

    /** The tenant's graph as comparable lines: nodes by label, name (or region), and version; relationships by their end nodes. */
    static Set<String> signature(UUID tenant) {
        Set<String> out = new TreeSet<>();
        String label = TenantCypher.tenantLabel(tenant);
        try (Session s = driver.session()) {
            s.run("MATCH (n:`" + label + "`) RETURN [l IN labels(n) WHERE NOT l STARTS WITH 'Tenant_'][0] AS l, coalesce(n.name, n.region) AS k, n.version AS v")
                    .forEachRemaining(r -> out.add("N " + r.get("l").asString() + " " + r.get("k").asString() + " " + r.get("v").asLong()));
            s.run("MATCH (a:`" + label + "`)-[r]->(b:`" + label + "`) RETURN [l IN labels(a) WHERE NOT l STARTS WITH 'Tenant_'][0] AS al, "
                    + "coalesce(a.name, a.region) AS ak, type(r) AS t, [l IN labels(b) WHERE NOT l STARTS WITH 'Tenant_'][0] AS bl, "
                    + "coalesce(b.name, b.region) AS bk").forEachRemaining(r -> out.add("R " + r.get("al").asString() + " " + r.get("ak").asString() + " "
                            + r.get("t").asString() + " " + r.get("bl").asString() + " " + r.get("bk").asString()));
        }
        return out;
    }
}
