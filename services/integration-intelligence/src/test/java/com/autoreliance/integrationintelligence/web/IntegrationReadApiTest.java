package com.autoreliance.integrationintelligence.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.api.ApiException;
import com.autoreliance.api.PaginationHarness;
import com.autoreliance.api.ProblemType;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.IntegrationGraphConfig;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.integrationintelligence.impact.FirmwareChanges;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel;
import com.autoreliance.integrationintelligence.risk.RiskScores;
import com.autoreliance.tenancy.PrincipalVerifier;
import com.autoreliance.tenancy.PublicKeySource;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.networknt.schema.Schema;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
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
 * Task 9.11a tests of the REST routes with the application running against PostgreSQL and Neo4j (no Kafka, no Vault): OpenAPI conformance of
 * every operation of contracts/openapi/integration-intelligence.yaml against the contract's own schemas (envelope, problem+json, and the
 * pagination walk of the shared harness), the list's order, filter, and cursor rules, tenant isolation (another tenant's change, score, or
 * snapshot is the same 404 as a missing one), the contract's roles, query and path validation, the bare X-Tenant-Id rejection, and the graph
 * facts content (node types, excluded snapshots, relationships, truncation, graphVersion). Principals are signed with a local Ed25519 test key
 * in the gateway's format. All data is fictional; each test uses fresh tenant IDs.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(IntegrationReadApiTest.TestKeys.class)
class IntegrationReadApiTest {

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
    int port;

    @Autowired
    @Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE)
    DataSource dataSource;

    @Autowired
    DependencyGraphRepository graph;

    // ------------------------------------------------------------------ list and get

    @Test
    void theListWalksEveryChangeOnceNewestFirstAndConforms() throws Exception {
        UUID tenant = UUID.randomUUID();
        UUID artifact = UUID.randomUUID();
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(change(tenant, i % 2 == 0 ? artifact : UUID.randomUUID(), Instant.parse("2026-12-20T10:00:00.000Z").plusSeconds(i)));
        }
        String token = token(tenant, "auditor");
        Schema schema = ContractSchemas.schema("FirmwareChangeListEnvelope");
        PaginationHarness.Walk walk = PaginationHarness.walk(endpoint("/firmware-changes", token, schema), 2, 10);
        assertThat(walk.pages()).isEqualTo(3);
        assertThat(walk.items()).extracting(i -> UUID.fromString(i.get("firmwareChangeId").asString()))
                .as("newest first").containsExactly(ids.get(4), ids.get(3), ids.get(2), ids.get(1), ids.get(0));

        PaginationHarness.Walk filtered = PaginationHarness.walk(endpoint("/firmware-changes?artifactCanonicalId=" + artifact, token, schema), 1, 10);
        assertThat(filtered.items()).extracting(i -> i.get("artifactCanonicalId").asString()).containsOnly(artifact.toString()).hasSize(3);

        PaginationHarness.assertRejectedForOtherTenant(endpoint("/firmware-changes", token(UUID.randomUUID(), "auditor"), schema), walk.cursors().get(0));
        Reply other = get("/firmware-changes?artifactCanonicalId=" + artifact + "&cursor=" + enc(walk.cursors().get(0)), token);
        assertThat(other.status()).as("a cursor is bound to its filter").isEqualTo(400);
        conformsProblem(other);
    }

    @Test
    void theListValidatesItsQuery() throws Exception {
        String token = token(UUID.randomUUID(), "release-manager");
        for (String q : List.of("?offset=1", "?page=2", "?limit=0", "?limit=201", "?limit=x", "?artifactCanonicalId=NOT-A-UUID", "?unknown=1",
                "?cursor=forged")) {
            Reply r = get("/firmware-changes" + q, token);
            assertThat(r.status()).as(q).isEqualTo(400);
            conformsProblem(r);
        }
        Reply empty = get("/firmware-changes", token);
        assertThat(empty.status()).isEqualTo(200);
        conforms(ContractSchemas.schema("FirmwareChangeListEnvelope"), empty);
        assertThat(empty.body().get("data")).isEmpty();
        assertThat(empty.body().get("meta").get("nextCursor").isNull()).isTrue();
    }

    @Test
    void oneChangeConformsAndAnotherTenantsIsTheSame404() throws Exception {
        UUID a = UUID.randomUUID();
        UUID id = change(a, UUID.randomUUID(), Instant.parse("2026-12-21T10:00:00.000Z"));
        Reply r = get("/firmware-changes/" + id, token(a, "configuration-engineer"));
        assertThat(r.status()).isEqualTo(200);
        conforms(ContractSchemas.schema("FirmwareChangeEnvelope"), r);
        assertThat(r.body().get("data").get("firmwareChangeId").asString()).isEqualTo(id.toString());
        String b = token(UUID.randomUUID(), "configuration-engineer");
        Reply other = get("/firmware-changes/" + id, b);
        Reply missing = get("/firmware-changes/" + UUID.randomUUID(), b);
        assertThat(other.status()).isEqualTo(404);
        conformsProblem(other);
        assertThat(other.body().get("detail")).isEqualTo(missing.body().get("detail"));
        assertThat(get("/firmware-changes/NOT-A-UUID", b).status()).isEqualTo(400);
        assertThat(get("/firmware-changes/" + id + "?x=1", token(a, "auditor")).status()).isEqualTo(400);
        assertThat(get("/firmware-changes/" + id + "?offset=1", token(a, "auditor")).status()).as("offset is unknown on a route without pagination")
                .isEqualTo(400);
    }

    // ------------------------------------------------------------------ risk score

    @Test
    void theRiskScoreConformsCarriesTheLabelsAndIsTenantScoped() throws Exception {
        UUID tenant = UUID.randomUUID();
        UUID artifact = UUID.randomUUID();
        UUID ecu = UUID.randomUUID();
        UUID id = change(tenant, artifact, Instant.parse("2026-12-22T10:00:00.000Z"));
        String token = token(tenant, "release-manager");
        assertThat(get("/firmware-changes/" + id + "/risk-score", token).status()).as("not scored yet").isEqualTo(404);
        IntegrationRiskModel.Score score = IntegrationRiskModel.score(new IntegrationRiskModel.Input(artifact,
                List.of(new IntegrationRiskModel.Affected(ecu, "ecu", 1)), Optional.empty()));
        inTenant(tenant, c -> RiskScores.store(c, tenant, id, artifact, score, Instant.parse("2026-12-22T10:00:05.000Z")));

        Reply r = get("/firmware-changes/" + id + "/risk-score", token);
        assertThat(r.status()).isEqualTo(200);
        conforms(ContractSchemas.schema("IntegrationRiskScoreEnvelope"), r);
        JsonNode data = r.body().get("data");
        assertThat(data.get("aiGenerated").asBoolean()).isTrue();
        assertThat(data.get("estimate").asBoolean()).isTrue();
        assertThat(data.get("requiresHumanReview").asBoolean()).isTrue();
        assertThat(data.get("modelVersion").asString()).isEqualTo(IntegrationRiskModel.MODEL_VERSION);
        assertThat(data.get("score").asDouble()).isEqualTo(score.score());
        assertThat(data.get("citations").get(0).get("id").asString()).isEqualTo(artifact.toString());
        JsonNode defects = data.get("factors").get(2);
        assertThat(defects.get("available").asBoolean()).isFalse();
        assertThat(defects.get("contribution").isNull()).isTrue();
        assertThat(data.get("factors").get(1).get("citations").get(0).get("id").asString()).isEqualTo(ecu.toString());

        assertThat(get("/firmware-changes/" + id + "/risk-score", token(UUID.randomUUID(), "release-manager")).status()).isEqualTo(404);
        Reply denied = get("/firmware-changes/" + id + "/risk-score", token(tenant, "configuration-engineer"));
        assertThat(denied.status()).as("configuration-engineer is not a role of this operation").isEqualTo(403);
        conformsProblem(denied);
    }

    // ------------------------------------------------------------------ graph facts

    @Test
    void theGraphFactsConformAndFollowTheAgreedShape() throws Exception {
        UUID tenant = UUID.randomUUID();
        Ids g = snapshotGraph(tenant);
        String token = token(tenant, "configuration-engineer");
        Reply r = get("/configuration-snapshots/" + g.snapshot() + "/graph-facts", token);
        assertThat(r.status()).isEqualTo(200);
        conforms(ContractSchemas.schema("GraphFactsEnvelope"), r);
        JsonNode data = r.body().get("data");
        assertThat(data.get("snapshotCanonicalId").asString()).isEqualTo(g.snapshot().toString());
        assertThat(data.get("graphVersion").asLong()).as("the snapshot node's version").isEqualTo(3);
        assertThat(data.get("truncated").asBoolean()).isFalse();
        Map<String, String> types = new java.util.HashMap<>();
        data.get("nodes").forEach(n -> types.put(n.get("canonicalId").asString(), n.get("nodeType").asString()));
        assertThat(types).containsOnlyKeys(g.fw1().toString(), g.fw2().toString(), g.fw3().toString(), g.ecu().toString(), g.cal().toString(),
                g.sensor().toString());
        assertThat(types.get(g.fw1().toString())).isEqualTo("software-artifact");
        assertThat(types).doesNotContainKey(g.otherSnapshot().toString()).doesNotContainKey(g.snapshot().toString());
        JsonNode fw1 = null;
        for (JsonNode n : data.get("nodes")) {
            if (n.get("canonicalId").asString().equals(g.fw1().toString())) {
                fw1 = n;
            }
        }
        assertThat(fw1.get("attributes").get("firmwareVersion").asString()).isEqualTo("4.2.1");
        assertThat(fw1.get("attributes").get("ecu").asString()).isEqualTo("FICT-ECU-A");
        List<String> rels = new ArrayList<>();
        data.get("relationships").forEach(x -> rels.add(x.get("fromCanonicalId").asString() + " " + x.get("relationshipType").asString() + " "
                + x.get("toCanonicalId").asString()));
        assertThat(rels).contains(g.snapshot() + " depends-on " + g.fw1(), g.snapshot() + " depends-on " + g.fw2(), g.fw1() + " installed-on " + g.ecu(),
                g.fw3() + " installed-on " + g.ecu(), g.fw1() + " calibrated-by " + g.cal(), g.ecu() + " communicates-with " + g.sensor())
                .noneMatch(x -> x.contains(g.otherSnapshot().toString())).doesNotHaveDuplicates();

        Reply one = get("/configuration-snapshots/" + g.snapshot() + "/graph-facts?maxDepth=1", token);
        assertThat(one.body().get("data").get("truncated").asBoolean()).as("fw3 and the sensor are two levels from the artifacts").isTrue();
        assertThat(one.body().get("data").get("nodes")).extracting(n -> n.get("canonicalId").asString()).doesNotContain(g.fw3().toString());
        Reply deep = get("/configuration-snapshots/" + g.snapshot() + "/graph-facts?maxDepth=20", token);
        assertThat(deep.status()).as("20 is in the contract's range and capped by the reader").isEqualTo(200);
        assertThat(deep.body().get("data").get("truncated").asBoolean()).isFalse();
    }

    @Test
    void theGraphFactsValidateRolesTenantAndQuery() throws Exception {
        UUID tenant = UUID.randomUUID();
        Ids g = snapshotGraph(tenant);
        String path = "/configuration-snapshots/" + g.snapshot() + "/graph-facts";
        for (String q : List.of("?maxDepth=0", "?maxDepth=21", "?maxDepth=x", "?depth=2")) {
            Reply r = get(path + q, token(tenant, "firmware-engineer"));
            assertThat(r.status()).as(q).isEqualTo(400);
            conformsProblem(r);
        }
        assertThat(get("/configuration-snapshots/NOT-A-UUID/graph-facts", token(tenant, "firmware-engineer")).status()).isEqualTo(400);
        assertThat(get(path, token(tenant, "auditor")).status()).as("auditor is not a role of this operation").isEqualTo(403);
        Reply other = get(path, token(UUID.randomUUID(), "firmware-engineer"));
        assertThat(other.status()).isEqualTo(404);
        conformsProblem(other);
        assertThat(get("/configuration-snapshots/" + g.fw1() + "/graph-facts", token(tenant, "firmware-engineer")).status())
                .as("an artifact is not a snapshot").isEqualTo(404);
    }

    // ------------------------------------------------------------------ the 9.4 routes and the principal

    @Test
    void theSubmissionAndImpactRoutesConform() throws Exception {
        UUID tenant = UUID.randomUUID();
        UUID fw = UUID.randomUUID();
        graph.mergeNode(tenant, DependencyGraph.FIRMWARE_VERSION, fw, Map.of("name", "fictional"));
        Reply submitted = send("POST", "/firmware-changes", token(tenant, "firmware-engineer"),
                "{\"artifactCanonicalId\":\"" + fw + "\",\"previousVersion\":\"1\",\"newVersion\":\"2\"}");
        assertThat(submitted.status()).isEqualTo(201);
        conforms(ContractSchemas.schema("FirmwareChangeEnvelope"), submitted);
        String id = submitted.body().get("data").get("firmwareChangeId").asString();
        Reply pending = get("/firmware-changes/" + id + "/impact", token(tenant, "auditor"));
        assertThat(pending.status()).isEqualTo(404);
        conformsProblem(pending);
        Reply bad = send("POST", "/firmware-changes", token(tenant, "firmware-engineer"), "{}");
        assertThat(bad.status()).isEqualTo(400);
        conformsProblem(bad);
    }

    @Test
    void aBareTenantHeaderIsNotAPrincipalOnAnyRoute() throws Exception {
        UUID tenant = UUID.randomUUID();
        for (String path : List.of("/firmware-changes", "/firmware-changes/" + UUID.randomUUID(), "/firmware-changes/" + UUID.randomUUID() + "/risk-score",
                "/configuration-snapshots/" + UUID.randomUUID() + "/graph-facts")) {
            Reply r = send("GET", path, null, null, Map.of("X-Tenant-Id", tenant.toString()));
            assertThat(r.status()).as(path).isEqualTo(401);
            conformsProblem(r);
        }
    }

    // ------------------------------------------------------------------ graph and data helpers

    record Ids(UUID snapshot, UUID otherSnapshot, UUID fw1, UUID fw2, UUID fw3, UUID ecu, UUID cal, UUID sensor) {
    }

    /**
     * SNAP (version 3) DEPENDS_ON FW1, FW2; FW1 INSTALLED_ON ECU, CALIBRATED_BY CAL; FW3 INSTALLED_ON ECU; ECU COMMUNICATES_WITH SENSOR;
     * OTHER DEPENDS_ON FW1. From the artifacts: depth 1 ECU, CAL; depth 2 FW3, SENSOR.
     */
    Ids snapshotGraph(UUID t) {
        Ids g = new Ids(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), UUID.randomUUID());
        graph.mergeNode(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), Map.of("region", "FIC-EU", DependencyGraph.VERSION, 3L));
        graph.mergeNode(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.otherSnapshot(), Map.of("region", "FIC-US", DependencyGraph.VERSION, 1L));
        graph.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, g.fw1(), Map.of("name", "4.2.1", "ecu", "FICT-ECU-A", "calibrationId", "FICT-CAL-1",
                DependencyGraph.VERSION, 2L));
        graph.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, g.fw2(), Map.of("name", "1.0.0", DependencyGraph.VERSION, 1L));
        graph.mergeNode(t, DependencyGraph.FIRMWARE_VERSION, g.fw3(), Map.of("name", "4.3.0", DependencyGraph.VERSION, 1L));
        graph.mergeNode(t, DependencyGraph.ECU, g.ecu(), Map.of("name", "FICT-ECU-A", DependencyGraph.VERSION, 1L));
        graph.mergeNode(t, DependencyGraph.CALIBRATION_FILE, g.cal(), Map.of("name", "FICT-CAL-1", DependencyGraph.VERSION, 1L));
        graph.mergeNode(t, DependencyGraph.SENSOR, g.sensor(), Map.of("name", "FICT-SENSOR-1"));
        link(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, g.fw1());
        link(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.snapshot(), DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, g.fw2());
        link(t, DependencyGraph.CONFIGURATION_SNAPSHOT, g.otherSnapshot(), DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, g.fw1());
        link(t, DependencyGraph.FIRMWARE_VERSION, g.fw1(), DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, g.ecu());
        link(t, DependencyGraph.FIRMWARE_VERSION, g.fw1(), DependencyGraph.CALIBRATED_BY, DependencyGraph.CALIBRATION_FILE, g.cal());
        link(t, DependencyGraph.FIRMWARE_VERSION, g.fw3(), DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, g.ecu());
        link(t, DependencyGraph.ECU, g.ecu(), DependencyGraph.COMMUNICATES_WITH, DependencyGraph.SENSOR, g.sensor());
        return g;
    }

    void link(UUID t, String fromLabel, UUID from, String type, String toLabel, UUID to) {
        assertThat(graph.mergeRelationship(t, fromLabel, from, type, toLabel, to)).isTrue();
    }

    @FunctionalInterface
    interface Work<T> {
        T run(Connection c) throws Exception;
    }

    <T> T inTenant(UUID tenant, Work<T> work) throws Exception {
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

    UUID change(UUID tenant, UUID artifact, Instant at) throws Exception {
        UUID id = UUID.randomUUID();
        inTenant(tenant, c -> FirmwareChanges.insert(c, tenant, new FirmwareChanges.Change(id, artifact, "1.0", "1.1", "gateway", at, null, null,
                "pending"), false));
        return id;
    }

    // ------------------------------------------------------------------ HTTP helpers

    static String token(UUID tenant, String... roles) {
        long now = Instant.now().getEpochSecond();
        ObjectNode header = JSON.createObjectNode().put("alg", "EdDSA").put("typ", "JWT").put("kid", "internal-principal:1");
        ObjectNode claims = JSON.createObjectNode().put("iss", PrincipalVerifier.ISSUER).put("aud", IntegrationApiConfig.AUDIENCE)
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

    static String enc(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    record Reply(int status, String contentType, JsonNode body) {
    }

    Reply get(String path, String token) throws Exception {
        return send("GET", path, token, null, Map.of());
    }

    Reply send(String method, String path, String token, String body) throws Exception {
        return send(method, path, token, body, Map.of());
    }

    Reply send(String method, String path, String token, String body, Map<String, String> headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + IntegrationApiConfig.BASE + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        headers.forEach(request::header);
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
            return new Reply(response.statusCode(), response.headers().firstValue("Content-Type").orElse(""),
                    response.body().isEmpty() ? null : JSON.readTree(response.body()));
        }
    }

    /**
     * The list endpoint as the pagination harness calls it: the query parameters to the envelope body. A 200 must conform to {@code schema};
     * a problem becomes the ApiException it describes, so the harness can check the other-tenant rejection.
     */
    Function<Map<String, List<String>>, JsonNode> endpoint(String path, String token, Schema schema) {
        return query -> {
            String q = query.entrySet().stream().flatMap(e -> e.getValue().stream().map(v -> enc(e.getKey()) + "=" + enc(v))).collect(Collectors.joining("&"));
            try {
                Reply r = get(path + (q.isEmpty() ? "" : (path.contains("?") ? "&" : "?") + q), token);
                if (r.status() == 200) {
                    conforms(schema, r);
                    return r.body();
                }
                conformsProblem(r);
                List<ApiException.FieldError> errors = new ArrayList<>();
                if (r.body().has("errors")) {
                    r.body().get("errors").forEach(e -> errors.add(new ApiException.FieldError(e.get("pointer").asString(), e.get("message").asString())));
                }
                ProblemType type = r.status() == 400 ? ProblemType.BAD_REQUEST : r.status() == 404 ? ProblemType.NOT_FOUND : ProblemType.INTERNAL_ERROR;
                throw new ApiException(type, r.body().path("detail").asString(""), null, errors);
            } catch (ApiException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };
    }

    static void conforms(Schema schema, Reply reply) {
        assertThat(reply.contentType()).startsWith("application/json");
        assertThat(ContractSchemas.errors(schema, reply.body())).as(reply.body().toString()).isEmpty();
    }

    static void conformsProblem(Reply reply) {
        assertThat(reply.contentType()).startsWith("application/problem+json");
        assertThat(ContractSchemas.errors(ContractSchemas.problem(), reply.body())).as(reply.body().toString()).isEmpty();
    }
}
