package com.autoreliance.integrationintelligence.facts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphNode;
import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.graphfacts.GraphFactsClient;
import com.autoreliance.graphfacts.GrpcGraphFactsClient;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.IntegrationGraphConfig;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.integrationintelligence.web.IntegrationApiConfig;
import com.autoreliance.tenancy.PrincipalContext;
import com.autoreliance.tenancy.PrincipalVerifier;
import com.autoreliance.tenancy.PublicKeySource;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 9.11b tests of the graph facts bindings with the application running against PostgreSQL and Neo4j and the network gRPC server on a
 * free port (no Kafka, no Vault): the gRPC binding and the in-process binding return identical facts for the same snapshot, and both match
 * the REST route; a {@code tenant_id} that matches is served, one that differs is {@code PERMISSION_DENIED} with an audit event, and a
 * missing principal is {@code UNAUTHENTICATED}, on both bindings; a missing snapshot and another tenant's are the same {@code NOT_FOUND}; a
 * malformed ID is {@code INVALID_ARGUMENT}; and the context starts alone with the server and reports healthy. Principals are signed with a
 * local Ed25519 test key in the gateway's format. All data is fictional; each test uses fresh tenant IDs.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = GraphFactsGrpcConfig.PORT + "=0")
@Import(GraphFactsGrpcTest.TestKeys.class)
class GraphFactsGrpcTest {

    static final JsonMapper JSON = JsonMapper.builder().build();
    static final KeyPair SIGNER;

    static {
        try {
            SIGNER = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @TestConfiguration
    static class TestKeys {
        @Bean
        PublicKeySource testPrincipalKeys() {
            return PublicKeySource.of(Map.of("internal-principal:1", SIGNER.getPublic()));
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) throws Exception {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        registry.add("autoreliance.db.integration.url", pg::jdbcUrl);
        registry.add("autoreliance.db.integration.password", () -> pg.credentialFor("integration"));
        var neo4j = Neo4jTestGraph.shared();
        registry.add(IntegrationGraphConfig.PREFIX + ".uri", neo4j::getBoltUrl);
        registry.add(IntegrationGraphConfig.PREFIX + ".password", Neo4jTestGraph::password);
    }

    @Value("${local.server.port}")
    int httpPort;

    @Autowired
    GraphFactsGrpcConfig.GraphFactsGrpcServer server;

    @Autowired
    GraphFactsClient inProcess;

    @Autowired
    @Qualifier(IntegrationApiConfig.VERIFIER)
    PrincipalVerifier verifier;

    @Autowired
    DependencyGraphRepository graph;

    @Autowired
    @Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE)
    DataSource dataSource;

    @Autowired
    @Qualifier("integrationGraph")
    HealthIndicator graphHealth;

    final List<ManagedChannel> channels = new ArrayList<>();

    @AfterEach
    void close() {
        channels.forEach(ManagedChannel::shutdownNow);
    }

    // ------------------------------------------------------------------ identical facts

    @Test
    void bothBindingsReturnIdenticalFactsAndMatchTheRestRoute() throws Exception {
        UUID tenant = UUID.randomUUID();
        Ids g = snapshotGraph(tenant);
        String token = token(tenant, "configuration-engineer");
        for (int depth : new int[] {0, 1, 2, 5, 20}) {
            GetSnapshotGraphFactsRequest request = request(tenant, g.snapshot(), depth);
            GetSnapshotGraphFactsResponse network = network(() -> token).getSnapshotGraphFacts(request);
            GetSnapshotGraphFactsResponse local = inProcess(token, request);
            assertThat(local).as("depth %d", depth).isEqualTo(network);
        }
        GetSnapshotGraphFactsResponse facts = network(() -> token).getSnapshotGraphFacts(request(tenant, g.snapshot(), 0));
        assertThat(facts.getSnapshotCanonicalId()).isEqualTo(g.snapshot().toString());
        assertThat(facts.getGraphVersion()).isEqualTo(3);
        assertThat(facts.getTruncated()).isFalse();
        assertThat(facts.getNodesList()).extracting(GraphNode::getCanonicalId).doesNotContain(g.snapshot().toString(), g.otherSnapshot().toString());
        assertThat(facts.getNodesList()).filteredOn(n -> n.getCanonicalId().equals(g.fw1().toString())).singleElement().satisfies(n -> {
            assertThat(n.getNodeType()).isEqualTo(NodeType.NODE_TYPE_SOFTWARE_ARTIFACT);
            assertThat(n.getAttributesMap()).containsEntry("firmwareVersion", "4.2.1");
        });
        assertThat(network(() -> token).getSnapshotGraphFacts(request(tenant, g.snapshot(), 1)).getTruncated()).isTrue();

        JsonNode rest = rest("/configuration-snapshots/" + g.snapshot() + "/graph-facts", token).get("data");
        assertThat(rest.get("graphVersion").asLong()).isEqualTo(facts.getGraphVersion());
        assertThat(rest.get("truncated").asBoolean()).isEqualTo(facts.getTruncated());
        List<String> restNodes = new ArrayList<>();
        rest.get("nodes").forEach(n -> {
            Map<String, String> restAttributes = new java.util.HashMap<>();
            n.get("attributes").properties().forEach(e -> restAttributes.put(e.getKey(), e.getValue().asString()));
            restNodes.add(n.get("canonicalId").asString() + " " + n.get("nodeType").asString() + " " + n.get("entityVersion").asLong() + " "
                    + attributes(restAttributes));
        });
        // The reader lists attributes sorted by key, so the REST response's order is fixed too.
        rest.get("nodes").forEach(n -> {
            List<String> keys = new ArrayList<>();
            n.get("attributes").properties().forEach(e -> keys.add(e.getKey()));
            assertThat(keys).as("attribute order of %s", n.get("canonicalId")).isSorted();
        });
        List<String> grpcNodes = facts.getNodesList().stream().map(n -> n.getCanonicalId() + " " + restType(n.getNodeType()) + " " + n.getEntityVersion()
                + " " + attributes(n.getAttributesMap())).toList();
        assertThat(grpcNodes).containsExactlyElementsOf(restNodes);
        List<String> restRels = new ArrayList<>();
        rest.get("relationships").forEach(r -> restRels.add(r.get("fromCanonicalId").asString() + " " + r.get("relationshipType").asString() + " "
                + r.get("toCanonicalId").asString()));
        assertThat(facts.getRelationshipsList().stream().map(r -> r.getFromCanonicalId() + " "
                + r.getRelationshipType().name().substring("RELATIONSHIP_TYPE_".length()).toLowerCase().replace('_', '-') + " " + r.getToCanonicalId()).toList())
                .containsExactlyElementsOf(restRels);
    }

    // ------------------------------------------------------------------ tenant_id and principal

    @Test
    void aMatchingTenantIsServedAMismatchIsDeniedAndAuditedAndNoPrincipalIsUnauthenticated() throws Exception {
        UUID tenant = UUID.randomUUID();
        Ids g = snapshotGraph(tenant);
        String token = token(tenant, "configuration-engineer");
        UUID other = UUID.randomUUID();
        GetSnapshotGraphFactsRequest mismatched = request(other, g.snapshot(), 0);

        assertThat(network(() -> token).getSnapshotGraphFacts(request(tenant, g.snapshot(), 0)).getNodesCount()).isPositive();
        assertThat(inProcess(token, request(tenant, g.snapshot(), 0)).getNodesCount()).isPositive();

        long before = audits(tenant);
        assertStatus(() -> network(() -> token).getSnapshotGraphFacts(mismatched), io.grpc.Status.Code.PERMISSION_DENIED);
        assertStatus(() -> inProcess(token, mismatched), io.grpc.Status.Code.PERMISSION_DENIED);
        assertThat(audits(tenant)).as("one audit event per rejected call, in the principal's tenant").isEqualTo(before + 2);
        assertThat(audits(other)).as("nothing is written for the claimed tenant").isZero();

        GetSnapshotGraphFactsRequest noTenant = GetSnapshotGraphFactsRequest.newBuilder().setSnapshotCanonicalId(g.snapshot().toString()).build();
        assertStatus(() -> network(() -> token).getSnapshotGraphFacts(noTenant), io.grpc.Status.Code.PERMISSION_DENIED);
        assertStatus(() -> inProcess(token, noTenant), io.grpc.Status.Code.PERMISSION_DENIED);

        assertStatus(() -> network(() -> null).getSnapshotGraphFacts(request(tenant, g.snapshot(), 0)), io.grpc.Status.Code.UNAUTHENTICATED);
        assertStatus(() -> inProcess.getSnapshotGraphFacts(request(tenant, g.snapshot(), 0)), io.grpc.Status.Code.UNAUTHENTICATED);
        String wrongAudience = tokenFor(tenant, "configuration-assurance", "configuration-engineer");
        assertStatus(() -> network(() -> wrongAudience).getSnapshotGraphFacts(request(tenant, g.snapshot(), 0)), io.grpc.Status.Code.UNAUTHENTICATED);
    }

    @Test
    void aMissingSnapshotAndAnotherTenantsAreTheSameNotFoundAndAMalformedIdIsInvalid() throws Exception {
        UUID a = UUID.randomUUID();
        Ids g = snapshotGraph(a);
        UUID b = UUID.randomUUID();
        String tokenB = token(b, "firmware-engineer");
        StatusRuntimeException other = catchStatus(() -> network(() -> tokenB).getSnapshotGraphFacts(request(b, g.snapshot(), 0)));
        StatusRuntimeException missing = catchStatus(() -> network(() -> tokenB).getSnapshotGraphFacts(request(b, UUID.randomUUID(), 0)));
        assertThat(other.getStatus().getCode()).isEqualTo(io.grpc.Status.Code.NOT_FOUND);
        assertThat(other.getStatus().getDescription()).isEqualTo(missing.getStatus().getDescription()).isEqualTo(GraphFactsCore.NOT_FOUND);
        assertStatus(() -> inProcess(tokenB, request(b, g.snapshot(), 0)), io.grpc.Status.Code.NOT_FOUND);
        GetSnapshotGraphFactsRequest malformed = GetSnapshotGraphFactsRequest.newBuilder().setTenantId(b.toString()).setSnapshotCanonicalId("SNAP-1").build();
        assertStatus(() -> network(() -> tokenB).getSnapshotGraphFacts(malformed), io.grpc.Status.Code.INVALID_ARGUMENT);
        assertStatus(() -> inProcess(tokenB, malformed), io.grpc.Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void theContextStartsAloneWithTheServerAndReportsHealthy() {
        assertThat(server.isRunning()).isTrue();
        assertThat(server.port()).isPositive();
        assertThat(graphHealth.health().getStatus()).isEqualTo(Status.UP);
    }

    // ------------------------------------------------------------------ helpers

    record Ids(UUID snapshot, UUID otherSnapshot, UUID fw1, UUID fw2, UUID ecu, UUID sensor) {
    }

    /** SNAP (version 3) DEPENDS_ON FW1, FW2; FW1 INSTALLED_ON ECU; ECU COMMUNICATES_WITH SENSOR; OTHER DEPENDS_ON FW1. */
    Ids snapshotGraph(UUID t) {
        Ids g = new Ids(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        graph.mergeNode(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), Map.of(DependencyGraph.VERSION, 3L));
        graph.mergeNode(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.otherSnapshot(), Map.of(DependencyGraph.VERSION, 1L));
        graph.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, g.fw1(), Map.of("name", "4.2.1", "ecu", "FICT-ECU-A", DependencyGraph.VERSION, 2L));
        graph.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, g.fw2(), Map.of("name", "1.0.0"));
        graph.mergeNode(t, DependencyGraph.ECU, g.ecu(), Map.of("name", "FICT-ECU-A"));
        graph.mergeNode(t, DependencyGraph.SENSOR, g.sensor(), Map.of("name", "FICT-SENSOR-1"));
        graph.mergeRelationship(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, g.fw1());
        graph.mergeRelationship(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, g.fw2());
        graph.mergeRelationship(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.otherSnapshot(), DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION,
                g.fw1());
        graph.mergeRelationship(t, DependencyGraph.FIRMWARE_VERSION, g.fw1(), DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, g.ecu());
        graph.mergeRelationship(t, DependencyGraph.ECU, g.ecu(), DependencyGraph.COMMUNICATES_WITH, DependencyGraph.SENSOR, g.sensor());
        return g;
    }

    static GetSnapshotGraphFactsRequest request(UUID tenant, UUID snapshot, int depth) {
        return GetSnapshotGraphFactsRequest.newBuilder().setTenantId(tenant.toString()).setSnapshotCanonicalId(snapshot.toString()).setMaxDepth(depth).build();
    }

    GraphFactsClient network(Supplier<String> token) {
        ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", server.port()).usePlaintext().build();
        channels.add(channel);
        return new GrpcGraphFactsClient(channel, token);
    }

    /** The in-process binding as the deployable uses it: the caller's verified principal bound to the thread. */
    GetSnapshotGraphFactsResponse inProcess(String token, GetSnapshotGraphFactsRequest request) throws Exception {
        try (var scope = PrincipalContext.bind(verifier.verify(token, IntegrationApiConfig.AUDIENCE))) {
            return inProcess.getSnapshotGraphFacts(request);
        }
    }

    @FunctionalInterface
    interface Call {
        Object run() throws Exception;
    }

    static StatusRuntimeException catchStatus(Call call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            return e;
        } catch (Exception e) {
            throw new AssertionError("not a gRPC status: " + e, e);
        }
        throw new AssertionError("the call succeeded");
    }

    static void assertStatus(Call call, io.grpc.Status.Code code) {
        assertThat(catchStatus(call).getStatus().getCode()).isEqualTo(code);
    }

    long audits(UUID tenant) throws Exception {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                ps.setString(1, tenant.toString());
                ps.executeQuery().close();
            }
            try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM integration.outbox WHERE tenant_id = ? AND event_type = 'audit.event.recorded'")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    long n = rs.getLong(1);
                    c.rollback();
                    return n;
                }
            }
        }
    }

    static String restType(NodeType type) {
        return type.name().substring("NODE_TYPE_".length()).toLowerCase().replace('_', '-');
    }

    static String attributes(Map<String, String> attributes) {
        ObjectNode o = JSON.createObjectNode();
        new java.util.TreeMap<>(attributes).forEach(o::put);
        return o.toString();
    }

    JsonNode rest(String path, String token) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + httpPort + IntegrationApiConfig.BASE + path))
                .header("Authorization", "Bearer " + token).GET().build();
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            return JSON.readTree(response.body());
        }
    }

    static String token(UUID tenant, String... roles) {
        return tokenFor(tenant, IntegrationApiConfig.AUDIENCE, roles);
    }

    static String tokenFor(UUID tenant, String audience, String... roles) {
        long now = Instant.now().getEpochSecond();
        ObjectNode header = JSON.createObjectNode().put("alg", "EdDSA").put("typ", "JWT").put("kid", "internal-principal:1");
        ObjectNode claims = JSON.createObjectNode().put("iss", PrincipalVerifier.ISSUER).put("aud", audience)
                .put("sub", "fictional-user-" + UUID.randomUUID()).put("tenantId", tenant.toString())
                .put("traceId", UUID.randomUUID().toString().replace("-", "")).put("iat", now).put("exp", now + 120);
        var array = claims.putArray("roles");
        for (String role : roles) {
            array.add(role);
        }
        Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
        String input = b64.encodeToString(JSON.writeValueAsBytes(header)) + "." + b64.encodeToString(JSON.writeValueAsBytes(claims));
        try {
            Signature s = Signature.getInstance("Ed25519");
            s.initSign(SIGNER.getPrivate());
            s.update(input.getBytes(StandardCharsets.US_ASCII));
            return input + "." + b64.encodeToString(s.sign());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
