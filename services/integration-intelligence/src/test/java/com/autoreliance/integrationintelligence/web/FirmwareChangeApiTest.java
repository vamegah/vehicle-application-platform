package com.autoreliance.integrationintelligence.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.events.EventValidator;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.IntegrationGraphConfig;
import com.autoreliance.integrationintelligence.graph.Neo4jTestGraph;
import com.autoreliance.integrationintelligence.impact.ImpactAnalyzer;
import com.autoreliance.integrationintelligence.impact.ImpactProjection;
import com.autoreliance.tenancy.PrincipalVerifier;
import com.autoreliance.tenancy.PublicKeySource;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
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
 * Task 9.4 tests of the two firmware change routes with the application running against PostgreSQL and Neo4j (no Kafka, so the impact
 * handler is run by the test): submission records the change and writes firmware.change.committed in one transaction; an unknown artifact
 * is a 404 with no row and no event; body, path, and query validation; a body over the limit is a 413; a role the operation does not allow
 * is a 403 with an audit event; a bare X-Tenant-Id is a 401; the impact is a 404 while pending and the contract's Impact once computed;
 * tenant B gets the same 404 for tenant A's change and cannot submit against tenant A's artifact. Principals are signed with a local Ed25519
 * test key in the gateway's format. All data is fictional; each test uses fresh tenant IDs.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(FirmwareChangeApiTest.TestKeys.class)
class FirmwareChangeApiTest {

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

    @Autowired
    ImpactAnalyzer analyzer;

    // ------------------------------------------------------------------ submission

    @Test
    void aSubmissionRecordsTheChangeAndItsEventTogether() throws Exception {
        UUID tenant = UUID.randomUUID();
        UUID fw = artifact(tenant);
        Reply r = post(token(tenant, "firmware-engineer"), "{\"artifactCanonicalId\":\"" + fw + "\",\"previousVersion\":\"4.2.0\","
                + "\"newVersion\":\"4.2.1\",\"commitId\":\"fic-commit-1\"}");
        assertThat(r.status()).isEqualTo(201);
        assertThat(r.contentType()).startsWith("application/json");
        JsonNode data = r.body().get("data");
        String id = data.get("firmwareChangeId").asString();
        assertThat(r.location()).endsWith("/api/v1/integration-intelligence/firmware-changes/" + id);
        assertThat(data.get("artifactCanonicalId").asString()).isEqualTo(fw.toString());
        assertThat(data.get("origin").asString()).isEqualTo("gateway");
        assertThat(data.get("impactStatus").asString()).isEqualTo("pending");
        assertThat(data.get("commitId").asString()).isEqualTo("fic-commit-1");
        assertThat(data.get("firmwareBuildId").isNull()).isTrue();
        assertThat(r.body().get("meta").get("tenantId").asString()).isEqualTo(tenant.toString());

        List<JsonNode> events = outbox(tenant, "firmware.change.committed");
        assertThat(events).singleElement().satisfies(e -> {
            EventValidator.validateOutbound(e);
            assertThat(e.get("tenantId").asString()).isEqualTo(tenant.toString());
            assertThat(e.get("payload").get("firmwareChangeId").asString()).isEqualTo(id);
            assertThat(e.get("payload").get("artifactCanonicalId").asString()).isEqualTo(fw.toString());
            assertThat(e.get("payload").get("previousVersion").asString()).isEqualTo("4.2.0");
            assertThat(e.get("payload").get("newVersion").asString()).isEqualTo("4.2.1");
            assertThat(e.get("payload").has("firmwareBuildId")).isFalse();
        });
        assertThat(partitionKeys(tenant, "firmware.change.committed")).containsExactly(tenant + ":" + fw);
    }

    @Test
    void anUnknownArtifactIsA404WithNothingRecordedOrPublished() throws Exception {
        UUID tenant = UUID.randomUUID();
        Reply r = post(token(tenant, "release-manager"), "{\"artifactCanonicalId\":\"" + UUID.randomUUID() + "\",\"previousVersion\":\"1\",\"newVersion\":\"2\"}");
        assertThat(r.status()).isEqualTo(404);
        assertThat(r.contentType()).startsWith("application/problem+json");
        assertThat(count(tenant, "firmware_change")).isZero();
        assertThat(outbox(tenant, "firmware.change.committed")).isEmpty();
    }

    @Test
    void anInvalidSubmissionIsA400WithEveryViolation() throws Exception {
        UUID tenant = UUID.randomUUID();
        String token = token(tenant, "firmware-engineer");
        Reply r = post(token, "{\"artifactCanonicalId\":\"NOT-A-UUID\",\"newVersion\":\"\",\"extra\":1,\"commitId\":\"" + "x".repeat(129) + "\"}");
        assertThat(r.status()).isEqualTo(400);
        List<String> pointers = new ArrayList<>();
        r.body().get("errors").forEach(e -> pointers.add(e.get("pointer").asString()));
        assertThat(pointers).containsExactlyInAnyOrder("/extra", "/artifactCanonicalId", "/previousVersion", "/newVersion", "/commitId");
        assertThat(post(token, "not json").status()).isEqualTo(400);
        assertThat(post(token, "[1]").status()).isEqualTo(400);
        assertThat(send("POST", "/firmware-changes?x=1", token, "{}", Map.of()).status()).isEqualTo(400);
        assertThat(count(tenant, "firmware_change")).isZero();
    }

    @Test
    void aBodyOverTheLimitIsA413() throws Exception {
        UUID tenant = UUID.randomUUID();
        Reply r = post(token(tenant, "firmware-engineer"), "{\"commitId\":\"" + "x".repeat(FirmwareChangeApi.MAX_BODY_BYTES) + "\"}");
        assertThat(r.status()).isEqualTo(413);
    }

    @Test
    void aRoleTheOperationDoesNotAllowIsA403WithAnAuditEvent() throws Exception {
        UUID tenant = UUID.randomUUID();
        UUID fw = artifact(tenant);
        Reply r = post(token(tenant, "auditor"), "{\"artifactCanonicalId\":\"" + fw + "\",\"previousVersion\":\"1\",\"newVersion\":\"2\"}");
        assertThat(r.status()).isEqualTo(403);
        assertThat(count(tenant, "firmware_change")).isZero();
        assertThat(outbox(tenant, "audit.event.recorded")).singleElement().satisfies(e -> {
            EventValidator.validateOutbound(e);
            assertThat(e.get("payload").get("action").asString()).isEqualTo("authorization.denied");
            assertThat(e.get("payload").get("sourceContext").asString()).isEqualTo("integration-intelligence");
        });
    }

    @Test
    void aBareTenantHeaderIsNotAPrincipal() throws Exception {
        UUID tenant = UUID.randomUUID();
        Reply r = send("POST", "/firmware-changes", null, "{}", Map.of("X-Tenant-Id", tenant.toString()));
        assertThat(r.status()).isEqualTo(401);
        assertThat(send("GET", "/firmware-changes/" + UUID.randomUUID() + "/impact", null, null, Map.of("X-Tenant-Id", tenant.toString())).status())
                .isEqualTo(401);
    }

    // ------------------------------------------------------------------ impact

    @Test
    void theImpactIsA404WhilePendingAndTheContractsImpactOnceComputed() throws Exception {
        UUID tenant = UUID.randomUUID();
        UUID fw = artifact(tenant);
        UUID ecu = UUID.randomUUID();
        graph.mergeNode(tenant, DependencyGraph.ECU, ecu, Map.of());
        graph.mergeRelationship(tenant, DependencyGraph.FIRMWARE_VERSION, fw, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, ecu);
        String id = submit(tenant, fw);
        String reader = token(tenant, "configuration-engineer");
        assertThat(get("/firmware-changes/" + id + "/impact", reader).status()).as("pending").isEqualTo(404);

        runImpact(tenant);
        Reply r = get("/firmware-changes/" + id + "/impact", reader);
        assertThat(r.status()).isEqualTo(200);
        JsonNode impact = r.body().get("data");
        assertThat(impact.get("firmwareChangeId").asString()).isEqualTo(id);
        assertThat(impact.get("changedArtifactCanonicalId").asString()).isEqualTo(fw.toString());
        assertThat(impact.get("truncated").asBoolean()).isFalse();
        assertThat(impact.get("maxDepth").asInt()).isEqualTo(analyzer.maxDepth());
        assertThat(impact.get("affected")).singleElement().satisfies(a -> {
            assertThat(a.get("canonicalId").asString()).isEqualTo(ecu.toString());
            assertThat(a.get("entityType").asString()).isEqualTo("ecu");
            assertThat(a.get("depth").asInt()).isEqualTo(1);
            assertThat(a.get("path").get(0).get("relationship").asString()).isEqualTo("installed-on");
        });
        assertThat(r.body().get("meta").get("tenantId").asString()).isEqualTo(tenant.toString());
    }

    @Test
    void tenantBGetsTheSame404AndCannotUseTenantAsArtifact() throws Exception {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID fw = artifact(a);
        String id = submit(a, fw);
        runImpact(a);
        assertThat(get("/firmware-changes/" + id + "/impact", token(a, "auditor")).status()).isEqualTo(200);
        Reply other = get("/firmware-changes/" + id + "/impact", token(b, "auditor"));
        Reply missing = get("/firmware-changes/" + UUID.randomUUID() + "/impact", token(b, "auditor"));
        assertThat(other.status()).isEqualTo(404);
        assertThat(other.body().get("detail")).isEqualTo(missing.body().get("detail"));
        assertThat(other.body().get("type")).isEqualTo(missing.body().get("type"));
        Reply submitted = post(token(b, "firmware-engineer"), "{\"artifactCanonicalId\":\"" + fw + "\",\"previousVersion\":\"1\",\"newVersion\":\"2\"}");
        assertThat(submitted.status()).as("tenant A's artifact is not in tenant B's graph").isEqualTo(404);
        assertThat(count(b, "firmware_change")).isZero();
    }

    @Test
    void theImpactPathAndQueryAreValidated() throws Exception {
        String token = token(UUID.randomUUID(), "auditor");
        assertThat(get("/firmware-changes/NOT-A-UUID/impact", token).status()).isEqualTo(400);
        assertThat(get("/firmware-changes/" + UUID.randomUUID() + "/impact?cursor=x", token).status()).isEqualTo(400);
    }

    // ------------------------------------------------------------------ helpers

    UUID artifact(UUID tenant) {
        UUID fw = UUID.randomUUID();
        graph.mergeNode(tenant, DependencyGraph.FIRMWARE_VERSION, fw, Map.of("name", "fictional"));
        return fw;
    }

    String submit(UUID tenant, UUID fw) throws Exception {
        Reply r = post(token(tenant, "firmware-engineer"), "{\"artifactCanonicalId\":\"" + fw + "\",\"previousVersion\":\"1.0\",\"newVersion\":\"1.1\"}");
        assertThat(r.status()).isEqualTo(201);
        return r.body().get("data").get("firmwareChangeId").asString();
    }

    /** Delivers the tenant's pending firmware.change.committed events to the impact handler, as the consumer would. */
    void runImpact(UUID tenant) throws Exception {
        ImpactProjection projection = new ImpactProjection(analyzer);
        for (JsonNode e : outbox(tenant, "firmware.change.committed")) {
            try (Connection c = dataSource.getConnection()) {
                c.setAutoCommit(false);
                bind(c, tenant);
                projection.handle(c, new InboundEvent(e, UUID.fromString(e.get("eventId").asString()), tenant, "firmware.change.committed", 1,
                        ImpactProjection.TOPIC, 0, 0L, tenant + ":" + e.get("payload").get("artifactCanonicalId").asString(),
                        new TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null), Map.of()));
                c.commit();
            }
        }
    }

    static void bind(Connection c, UUID tenant) throws Exception {
        try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
            ps.setString(1, tenant.toString());
            ps.executeQuery().close();
        }
    }

    List<JsonNode> outbox(UUID tenant, String eventType) throws Exception {
        List<JsonNode> out = new ArrayList<>();
        for (String[] row : rows(tenant, eventType)) {
            out.add(JSON.readTree(row[1]));
        }
        return out;
    }

    List<String> partitionKeys(UUID tenant, String eventType) throws Exception {
        return rows(tenant, eventType).stream().map(r -> r[0]).toList();
    }

    private List<String[]> rows(UUID tenant, String eventType) throws Exception {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            bind(c, tenant);
            List<String[]> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT partition_key, payload::text FROM integration.outbox WHERE tenant_id = ? AND event_type = ? "
                    + "ORDER BY created_at")) {
                ps.setObject(1, tenant);
                ps.setString(2, eventType);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(new String[] {rs.getString(1), rs.getString(2)});
                    }
                }
            }
            c.rollback();
            return out;
        }
    }

    long count(UUID tenant, String table) throws Exception {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            bind(c, tenant);
            try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM integration." + table + " WHERE tenant_id = ?")) {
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
        String input = b64(JSON.writeValueAsBytes(header)) + "." + b64(JSON.writeValueAsBytes(claims));
        try {
            Signature s = Signature.getInstance("Ed25519");
            s.initSign(SIGNER.getPrivate());
            s.update(input.getBytes(StandardCharsets.US_ASCII));
            return input + "." + b64(s.sign());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static String b64(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    record Reply(int status, String contentType, String location, JsonNode body) {
    }

    Reply post(String token, String body) throws Exception {
        return send("POST", "/firmware-changes", token, body, Map.of());
    }

    Reply get(String path, String token) throws Exception {
        return send("GET", path, token, null, Map.of());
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
            JsonNode parsed = null;
            if (!response.body().isEmpty()) {
                try {
                    parsed = JSON.readTree(response.body());
                } catch (RuntimeException e) {
                    parsed = null;
                }
            }
            return new Reply(response.statusCode(), response.headers().firstValue("Content-Type").orElse(""),
                    response.headers().firstValue("Location").orElse(null), parsed);
        }
    }
}
