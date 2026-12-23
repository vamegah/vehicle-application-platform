package com.autoreliance.integrationintelligence.impact;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.api.ApiException;
import com.autoreliance.api.ProblemType;
import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphSchema;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.integrationintelligence.web.FirmwareChangeApi;
import com.autoreliance.integrationintelligence.web.IntegrationApiConfig;
import com.autoreliance.integrationintelligence.web.RejectionAudit;
import com.autoreliance.tenancy.PrincipalContext;
import com.autoreliance.tenancy.PrincipalVerifier;
import com.autoreliance.tenancy.PublicKeySource;
import com.autoreliance.tenancy.graph.TenantCypher;
import com.autoreliance.tenancy.graph.TenantGraph;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.mock.web.MockHttpServletRequest;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 9.6 property test (jqwik, 100 tries), Property 10: impact on a missing artifact is a no-op (Req 5.7). The real 9.4 code runs on
 * PostgreSQL and Neo4j Testcontainers (the images of platform/docker-compose.yml): the submission handler {@link FirmwareChangeApi}, called
 * with a verified principal, and the firmware.change.committed handler {@link ImpactProjection}, run the way the inbox consumer runs it.
 *
 * <p>A generated scenario is a random Dependency_Graph of one tenant and a changed artifact the tenant's graph does not hold as a firmware
 * version, of one of three kinds: a fresh random ID; the ID of one of the tenant's own non-firmware nodes (an ECU, a calibration file, or a
 * configuration snapshot); or the ID of a firmware version that exists only in another tenant's graph. The property, for every kind:
 * <ul>
 * <li>the Impact_Analyzer reports not found with no affected entities;</li>
 * <li>a submission through the API is a 404 and records no change and writes no event;</li>
 * <li>a firmware.change.committed event for it (a connector-detected change) marks the change {@code artifact-not-found}, stores no impact
 * result, and writes no dependency.impact.computed event, also on redelivery;</li>
 * <li>the tenant's graph is unchanged (same node and relationship counts).</li>
 * </ul>
 * A non-vacuity example checks that every kind is generated and that the same setup does publish an impact for an artifact that exists.
 * All data is fictional; each try uses fresh tenants.
 */
class MissingArtifactPropertyTest {
    // Feature: autoreliance-phase1-foundation-release-wedge, Property 10: Impact on a missing artifact is a no-op

    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Instant AT = Instant.parse("2026-12-22T12:00:00.000Z");

    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    static Driver driver;
    static DependencyGraphRepository graph;
    static ImpactAnalyzer analyzer;
    static ImpactProjection projection;
    static FirmwareChangeApi api;
    static KeyPair signer;
    static PrincipalVerifier verifier;

    @BeforeContainer
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        dataSource.setMaximumPoolSize(3);
        new IntegrationIntelligencePersistence().integrationFlyway(dataSource).migrate();
        driver = GraphDatabase.driver(Neo4jTestGraph.shared().getBoltUrl(), AuthTokens.basic("neo4j", Neo4jTestGraph.password()));
        new DependencyGraphSchema(driver).apply();
        graph = new DependencyGraphRepository(new TenantGraph(driver));
        analyzer = new ImpactAnalyzer(graph, 4);
        projection = new ImpactProjection(analyzer, () -> AT);
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        beans.registerSingleton("impactAnalyzer", analyzer);
        api = new FirmwareChangeApi(dataSource, new RejectionAudit(dataSource, Clock.systemUTC()), beans.getBeanProvider(ImpactAnalyzer.class));
        signer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        verifier = new PrincipalVerifier(PublicKeySource.of(Map.of("internal-principal:1", signer.getPublic())));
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
    void aMissingArtifactIsNotFoundAndNothingIsRecordedOrPublished(@ForAll long seed) throws Exception {
        Scenario s = Scenario.generate(new Random(seed));
        long[] before = counts(s.tenant());

        ImpactAnalyzer.Result result = analyzer.analyze(s.tenant(), s.missing());
        assertThat(result.found()).as(s.toString()).isFalse();
        assertThat(result.affected()).isEmpty();
        assertThat(analyzer.exists(s.tenant(), s.missing())).isFalse();

        assertThatThrownBy(() -> submit(s.tenant(), s.missing())).as(s.toString()).isInstanceOfSatisfying(ApiException.class,
                e -> assertThat(e.type()).isEqualTo(ProblemType.NOT_FOUND));
        assertThat(rows(s.tenant(), "firmware_change")).as("the API records nothing").isZero();
        assertThat(outbox(s.tenant())).as("the API publishes nothing").isZero();

        FirmwareChanges.Change change = new FirmwareChanges.Change(UUID.randomUUID(), s.missing(), "1.0", "1.1", "connector", AT.minusSeconds(1),
                null, null, "pending");
        InboundEvent event = inbound(s.tenant(), change);
        apply(s.tenant(), event);
        apply(s.tenant(), event);
        assertThat(status(s.tenant(), change.id())).isEqualTo("artifact-not-found");
        assertThat(rows(s.tenant(), "impact_result")).as("no impact result").isZero();
        assertThat(outbox(s.tenant())).as("no dependency.impact.computed, also on redelivery").isZero();

        assertThat(counts(s.tenant())).as("the graph is unchanged").containsExactly(before);
    }

    /** Every kind of missing artifact is generated, and the same setup does publish for an artifact that exists. */
    @Example
    void everyKindIsGeneratedAndAnExistingArtifactIsPublished() throws Exception {
        java.util.Set<Kind> seen = java.util.EnumSet.noneOf(Kind.class);
        Scenario last = null;
        for (long seed = 0; seed < 200 && seen.size() < Kind.values().length; seed++) {
            last = Scenario.generate(new Random(seed));
            seen.add(last.kind());
        }
        assertThat(seen).containsExactlyInAnyOrder(Kind.values());
        assertThat(counts(last.tenant())[1]).as("the generated graph has relationships").isPositive();

        FirmwareChanges.Change change = new FirmwareChanges.Change(UUID.randomUUID(), last.existing(), "1.0", "1.1", "connector",
                AT.minusSeconds(1), null, null, "pending");
        apply(last.tenant(), inbound(last.tenant(), change));
        assertThat(status(last.tenant(), change.id())).isEqualTo("computed");
        assertThat(outbox(last.tenant())).as("the control publishes one impact").isEqualTo(1);
    }

    // ------------------------------------------------------------------ scenario

    enum Kind { RANDOM, OTHER_LABEL, OTHER_TENANT }

    record Scenario(UUID tenant, UUID existing, UUID missing, Kind kind) {

        static Scenario generate(Random r) {
            UUID tenant = UUID.randomUUID();
            List<UUID> fws = ids(1 + r.nextInt(4), r);
            List<UUID> ecus = ids(1 + r.nextInt(3), r);
            List<UUID> cals = ids(1 + r.nextInt(2), r);
            List<UUID> snaps = ids(r.nextInt(3), r);
            write(tenant, fws, ecus, cals, snaps, r);
            Kind kind = Kind.values()[r.nextInt(Kind.values().length)];
            UUID missing = switch (kind) {
                case RANDOM -> new UUID(r.nextLong(), r.nextLong());
                case OTHER_LABEL -> {
                    List<UUID> others = new ArrayList<>(ecus);
                    others.addAll(cals);
                    others.addAll(snaps);
                    yield others.get(r.nextInt(others.size()));
                }
                case OTHER_TENANT -> {
                    UUID other = UUID.randomUUID();
                    UUID onlyThere = new UUID(r.nextLong(), r.nextLong());
                    write(other, List.of(onlyThere), ids(1, r), ids(1, r), List.of(), r);
                    yield onlyThere;
                }
            };
            return new Scenario(tenant, fws.get(0), missing, kind);
        }

        /** Every firmware version is installed on an ECU and usually calibrated; each snapshot depends on some of them. */
        private static void write(UUID tenant, List<UUID> fws, List<UUID> ecus, List<UUID> cals, List<UUID> snaps, Random r) {
            fws.forEach(id -> graph.mergeNode(tenant, DependencyGraph.FIRMWARE_VERSION, id, Map.of()));
            ecus.forEach(id -> graph.mergeNode(tenant, DependencyGraph.ECU, id, Map.of()));
            cals.forEach(id -> graph.mergeNode(tenant, DependencyGraph.CALIBRATION_FILE, id, Map.of()));
            snaps.forEach(id -> graph.mergeNode(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, id, Map.of()));
            for (UUID fw : fws) {
                graph.mergeRelationship(tenant, DependencyGraph.FIRMWARE_VERSION, fw, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU,
                        ecus.get(r.nextInt(ecus.size())));
                if (r.nextInt(4) != 0) {
                    graph.mergeRelationship(tenant, DependencyGraph.FIRMWARE_VERSION, fw, DependencyGraph.CALIBRATED_BY, DependencyGraph.CALIBRATION_FILE,
                            cals.get(r.nextInt(cals.size())));
                }
            }
            for (UUID snap : snaps) {
                graph.mergeRelationship(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, snap, DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION,
                        fws.get(r.nextInt(fws.size())));
            }
        }

        private static List<UUID> ids(int n, Random r) {
            List<UUID> out = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                out.add(new UUID(r.nextLong(), r.nextLong()));
            }
            return out;
        }
    }

    // ------------------------------------------------------------------ helpers

    /** Calls the submission handler as the gateway's verified firmware engineer of {@code tenant}. */
    static void submit(UUID tenant, UUID artifact) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", IntegrationApiConfig.BASE + "/firmware-changes");
        request.setContentType("application/json");
        request.setContent(("{\"artifactCanonicalId\":\"" + artifact + "\",\"previousVersion\":\"1.0\",\"newVersion\":\"1.1\"}")
                .getBytes(StandardCharsets.UTF_8));
        try (var scope = PrincipalContext.bind(verifier.verify(token(tenant), IntegrationApiConfig.AUDIENCE))) {
            api.submit(request);
        }
    }

    static String token(UUID tenant) throws Exception {
        long now = Instant.now().getEpochSecond();
        ObjectNode header = JSON.createObjectNode().put("alg", "EdDSA").put("typ", "JWT").put("kid", "internal-principal:1");
        ObjectNode claims = JSON.createObjectNode().put("iss", PrincipalVerifier.ISSUER).put("aud", IntegrationApiConfig.AUDIENCE)
                .put("sub", "fictional-user-" + UUID.randomUUID()).put("tenantId", tenant.toString())
                .put("traceId", UUID.randomUUID().toString().replace("-", "")).put("iat", now).put("exp", now + 120);
        claims.putArray("roles").add("firmware-engineer");
        Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
        String input = b64.encodeToString(JSON.writeValueAsBytes(header)) + "." + b64.encodeToString(JSON.writeValueAsBytes(claims));
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(signer.getPrivate());
        s.update(input.getBytes(StandardCharsets.US_ASCII));
        return input + "." + b64.encodeToString(s.sign());
    }

    @FunctionalInterface
    interface Work<T> {
        T run(Connection c) throws Exception;
    }

    static <T> T inTenant(UUID tenant, Work<T> work) throws Exception {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                ps.setString(1, tenant.toString());
                ps.executeQuery().close();
            }
            T out = work.run(c);
            c.commit();
            return out;
        }
    }

    static void apply(UUID tenant, InboundEvent event) throws Exception {
        inTenant(tenant, c -> {
            projection.handle(c, event);
            return null;
        });
    }

    static String status(UUID tenant, UUID id) throws Exception {
        return inTenant(tenant, c -> FirmwareChanges.find(c, tenant, id).orElseThrow().impactStatus());
    }

    static long rows(UUID tenant, String table) throws Exception {
        return inTenant(tenant, c -> count(c, "SELECT count(*) FROM " + SCHEMA + "." + table + " WHERE tenant_id = ?", tenant));
    }

    /** The tenant's outbox rows other than audit events (the only events 9.4 writes for a change). */
    static long outbox(UUID tenant) throws Exception {
        return inTenant(tenant, c -> count(c, "SELECT count(*) FROM " + SCHEMA + ".outbox WHERE tenant_id = ? AND event_type <> 'audit.event.recorded'",
                tenant));
    }

    static long count(Connection c, String sql, UUID tenant) throws Exception {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, tenant);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    /** The tenant's node and relationship counts. */
    static long[] counts(UUID tenant) {
        String label = TenantCypher.tenantLabel(tenant);
        try (Session s = driver.session()) {
            long nodes = s.run("MATCH (n:`" + label + "`) RETURN count(n) AS n").single().get("n").asLong();
            long rels = s.run("MATCH (:`" + label + "`)-[r]->(:`" + label + "`) RETURN count(r) AS n").single().get("n").asLong();
            return new long[] {nodes, rels};
        }
    }

    static InboundEvent inbound(UUID tenant, FirmwareChanges.Change change) {
        ObjectNode envelope = FirmwareChanges.committedEvent(tenant, change);
        EventValidator.validateOutbound(envelope);
        return new InboundEvent(envelope, UUID.fromString(envelope.get("eventId").asString()), tenant, "firmware.change.committed", 1,
                ImpactProjection.TOPIC, 0, 0L, tenant + ":" + change.artifactCanonicalId(),
                new TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null), Map.of());
    }
}
