package com.autoreliance.legacyintegration.web;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.api.PaginationHarness;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.InMemoryStorageProvider;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageProvider;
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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.actuate.endpoint.HealthEndpointGroups;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Task 7.6 tests of the REST API with the application running against PostgreSQL only (no Vault, broker, or other context): OpenAPI
 * conformance of every operation against the contract's own schemas (envelope, problem+json, pagination with the shared harness), the bare
 * X-Tenant-Id rejection, the role check with its audit event, tenant isolation (another tenant's run or document is a 404), query and path
 * validation, document responses without bytes, text, or locations, and the per-context health group. Principals are signed with a local
 * Ed25519 test key in the gateway's format. All data is fictional; each test uses fresh tenant IDs.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(LegacyIntegrationApiTest.TestKeys.class)
class LegacyIntegrationApiTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final KeyPair SIGNER;
    static final UUID SERVED = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static {
        try {
            SIGNER = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
    @TempDir
    static java.nio.file.Path documents;
    @TestConfiguration
    static class TestKeys {
        @Bean
        PublicKeySource testPrincipalKeys() {
            return PublicKeySource.of(Map.of("internal-principal:1", SIGNER.getPublic()));
        }
        @Bean
        StorageProvider testStorage() {
            return new InMemoryStorageProvider(new LayoutResolver("ci", List.of(SERVED), t -> null, Clock.systemUTC()), Clock.systemUTC());
        }
    }
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        registry.add("autoreliance.db.legacy_integration.url", pg::jdbcUrl);
        registry.add("autoreliance.db.legacy_integration.password", () -> pg.credentialFor("legacy_integration"));
        registry.add("autoreliance.connectors.tenants", SERVED::toString);
        registry.add("autoreliance.connectors.sample.enabled", () -> "true");
        registry.add("autoreliance.connectors.initial-delay", () -> "PT1H");
        registry.add("autoreliance.documents.source.directory.root", documents::toString);
        registry.add("autoreliance.documents.source.directory.source-system", () -> "fictional-dms");
        registry.add("autoreliance.documents.discovery.initial-delay", () -> "PT1H");
        registry.add("autoreliance.documents.discovery.fixed-delay", () -> "PT20S");
    }
    @Value("${local.server.port}")
    int port;
    @Autowired
    @Qualifier(LegacyIntegrationPersistence.DATA_SOURCE)
    DataSource dataSource;
    @Autowired
    HealthEndpointGroups healthGroups;
    // ------------------------------------------------------------------ helpers
    static String token(UUID tenant, String... roles) {
        long now = Instant.now().getEpochSecond();
        ObjectNode header = JSON.createObjectNode().put("alg", "EdDSA").put("typ", "JWT").put("kid", "internal-principal:1");
        ObjectNode claims = JSON.createObjectNode().put("iss", PrincipalVerifier.ISSUER).put("aud", ApiConfig.AUDIENCE)
                .put("sub", "fictional-user-" + UUID.randomUUID()).put("tenantId", tenant.toString())
                .put("traceId", UUID.randomUUID().toString().replace("-", ""))
                .put("iat", now).put("exp", now + 120);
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
    record Reply(int status, String contentType, JsonNode body) {
    }
    Reply get(String path, String token, Map<String, String> headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET();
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
    Reply get(String path, String token) throws Exception {
        return get(path, token, Map.of());
    }
    static void conforms(Schema schema, Reply reply) {
        assertThat(reply.contentType()).startsWith("application/json");
        assertThat(ContractSchemas.errors(schema, reply.body())).as(reply.body().toString()).isEmpty();
    }
    static void problem(Reply reply, int status) {
        assertThat(reply.status()).as(String.valueOf(reply.body())).isEqualTo(status);
        assertThat(reply.contentType()).startsWith("application/problem+json");
        assertThat(ContractSchemas.errors(ContractSchemas.problem(), reply.body())).as(reply.body().toString()).isEmpty();
        assertThat(reply.body().get("status").asInt()).isEqualTo(status);
    }
    void sql(UUID tenant, String statement, Object... values) throws Exception {
        new TenantTransactions(dataSource).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement(statement)) {
                for (int i = 0; i < values.length; i++) {
                    ps.setObject(i + 1, values[i]);
                }
                return ps.executeUpdate();
            }
        });
    }
    UUID run(UUID tenant, String connector, Instant started, String outcome, String reason, boolean resumed) throws Exception {
        UUID id = UUID.randomUUID();
        sql(tenant, "INSERT INTO legacy_integration.connector_run (id, tenant_id, connector_name, started_at, finished_at, outcome, record_counts, "
                + "failure_reason, resumed_from_checkpoint) VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?)", id, tenant, connector, Timestamp.from(started),
                outcome.equals("running") ? null : Timestamp.from(started.plusSeconds(5)), outcome,
                "{\"read\":7,\"published\":5,\"unchanged\":1,\"rejected\":1,\"failed\":0,\"deferred\":0,\"expired\":0}", reason, resumed);
        return id;
    }
    UUID document(UUID tenant, String sha, Instant discovered, String status, String failure) throws Exception {
        UUID id = UUID.nameUUIDFromBytes(("doc" + tenant).getBytes(StandardCharsets.UTF_8));
        sql(tenant, "INSERT INTO legacy_integration.document (tenant_id, document_id, content_sha256, object_bucket, object_key, content_type, "
                + "size_bytes, source_system, source_document_key, discovered_at) VALUES (?, ?, ?, 'autoreliance-raw-ci', ?, 'application/pdf', 2048, "
                + "'fictional-dms', 'FICTIONAL/doc.pdf', ?)", tenant, id, sha, tenant + "/raw/documents/" + id + "/" + sha + ".pdf", Timestamp.from(discovered));
        sql(tenant, "INSERT INTO legacy_integration.document_extraction (id, tenant_id, document_id, content_sha256, status, failure_reason, attempts, "
                + "started_at, finished_at) VALUES (?, ?, ?, ?, ?, ?, 2, ?, ?)", UUID.randomUUID(), tenant, id, sha, status, failure,
                Timestamp.from(discovered), status.equals("failed") ? Timestamp.from(discovered.plusSeconds(1)) : null);
        return id;
    }
    List<String> audits(UUID tenant) throws Exception {
        return new TenantTransactions(dataSource).inTenant(tenant.toString(), c -> {
            List<String> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM legacy_integration.outbox WHERE tenant_id = ? "
                    + "AND payload->'payload'->>'action' = 'authorization.denied'")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(rs.getString(1));
                    }
                }
            }
            return out;
        });
    }
    static String query(Map<String, List<String>> query) {
        return query.isEmpty() ? "" : "?" + query.entrySet().stream().flatMap(e -> e.getValue().stream()
                .map(v -> e.getKey() + "=" + URLEncoder.encode(v, StandardCharsets.UTF_8))).collect(Collectors.joining("&"));
    }
    Function<Map<String, List<String>>, JsonNode> endpoint(String path, String token, Schema schema) {
        return q -> {
            try {
                Reply reply = get(path + query(q), token);
                assertThat(reply.status()).as(String.valueOf(reply.body())).isEqualTo(200);
                conforms(schema, reply);
                return reply.body();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };
    }
    // ------------------------------------------------------------------ tests
    @Test
    void theConnectorListConformsAndReportsKindScheduleEnablementAndTheLastFinishedRun() throws Exception {
        Instant t = Instant.parse("2026-12-01T08:00:00Z");
        run(SERVED, "sample", t, "partial", null, false);
        run(SERVED, "sample", t.plusSeconds(600), "running", null, false);
        Reply reply = get("/api/v1/legacy-integration/connectors", token(SERVED, "data-engineer"));
        assertThat(reply.status()).isEqualTo(200);
        conforms(ContractSchemas.schema("ConnectorListEnvelope"), reply);
        JsonNode data = reply.body().get("data");
        assertThat(data).extracting(n -> n.get("connectorName").asString()).containsExactly("document-discovery", "sample");
        JsonNode sample = data.get(1);
        assertThat(sample.get("kind").asString()).isEqualTo("sample");
        assertThat(sample.get("enabled").asBoolean()).isTrue();
        assertThat(sample.get("schedule").asString()).isEqualTo("PT5M");
        assertThat(sample.get("lastOutcome").asString()).isEqualTo("partially-succeeded");
        assertThat(sample.get("lastRunAt").asString()).startsWith("2026-12-01T08:00:00");
        assertThat(data.get(0).get("kind").asString()).isEqualTo("document");
        assertThat(data.get(0).get("schedule").asString()).isEqualTo("PT20S");
        assertThat(reply.body().get("meta").get("tenantId").asString()).isEqualTo(SERVED.toString());
        // A tenant the connectors do not run for sees them disabled and without runs.
        UUID other = UUID.randomUUID();
        JsonNode others = get("/api/v1/legacy-integration/connectors?limit=1", token(other, "tenant-administrator")).body();
        assertThat(others.get("data")).singleElement().satisfies(n -> {
            assertThat(n.get("enabled").asBoolean()).isFalse();
            assertThat(n.get("lastRunAt").isNull()).isTrue();
        });
        assertThat(others.get("meta").get("nextCursor").isString()).isTrue();
        PaginationHarness.Walk walk = PaginationHarness.walk(endpoint("/api/v1/legacy-integration/connectors", token(other, "data-engineer"),
                ContractSchemas.schema("ConnectorListEnvelope")), 1, 10);
        assertThat(walk.items()).hasSize(2);
    }
    @Test
    void connectorRunsPageNewestFirstExactlyOnceAndACursorIsBoundToItsTenant() throws Exception {
        UUID tenant = UUID.randomUUID();
        Instant t = Instant.parse("2026-12-02T10:00:00Z");
        List<UUID> ids = new ArrayList<>();
        ids.add(run(tenant, "sample", t, "succeeded", null, false));
        ids.add(run(tenant, "jenkins", t.plusSeconds(60), "failed", "connection-failed", false));
        ids.add(run(tenant, "jenkins", t.plusSeconds(120), "partial", null, true));
        ids.add(run(tenant, "sample", t.plusSeconds(180), "running", null, false));
        ids.add(run(tenant, "azure-devops", t.plusSeconds(180), "succeeded", null, false));
        String token = token(tenant, "auditor");
        PaginationHarness.Walk walk = PaginationHarness.walk(endpoint("/api/v1/legacy-integration/connector-runs", token,
                ContractSchemas.schema("ConnectorRunListEnvelope")), 2, 10);
        assertThat(walk.items()).hasSize(5);
        assertThat(walk.pages()).isEqualTo(3);
        assertThat(walk.items().get(4).get("runId").asString()).isEqualTo(ids.get(0).toString());
        JsonNode failed = walk.items().stream().filter(n -> n.get("outcome").asString().equals("failed")).findFirst().orElseThrow();
        assertThat(failed.get("failureReason").asString()).isEqualTo("connection-failed");
        assertThat(walk.items()).anySatisfy(n -> {
            assertThat(n.get("outcome").asString()).isEqualTo("partially-succeeded");
            assertThat(n.get("resumedFromCheckpoint").asBoolean()).isTrue();
        });
        assertThat(walk.items()).anySatisfy(n -> {
            assertThat(n.get("outcome").asString()).isEqualTo("running");
            assertThat(n.get("finishedAt").isNull()).isTrue();
        });
        assertThat(walk.items().get(0).get("counts").toString()).isEqualTo("{\"read\":7,\"published\":5,\"unchanged\":1,\"rejected\":1}");
        UUID other = UUID.randomUUID();
        Reply crossTenantCursor = get("/api/v1/legacy-integration/connector-runs?cursor=" + URLEncoder.encode(walk.cursors().get(0), StandardCharsets.UTF_8),
                token(other, "auditor"));
        problem(crossTenantCursor, 400);
        assertThat(crossTenantCursor.body().get("errors").get(0).get("pointer").asString()).isEqualTo("/cursor");
    }
    @Test
    void oneConnectorRunConformsAndAnotherTenantsRunIsTheSame404AsAMissingOne() throws Exception {
        UUID tenant = UUID.randomUUID();
        UUID id = run(tenant, "sample", Instant.parse("2026-12-03T09:00:00Z"), "succeeded", null, false);
        Reply found = get("/api/v1/legacy-integration/connector-runs/" + id, token(tenant, "data-engineer"));
        assertThat(found.status()).isEqualTo(200);
        conforms(ContractSchemas.schema("ConnectorRunEnvelope"), found);
        assertThat(found.body().get("data").get("runId").asString()).isEqualTo(id.toString());
        Reply foreign = get("/api/v1/legacy-integration/connector-runs/" + id, token(UUID.randomUUID(), "data-engineer"));
        Reply missing = get("/api/v1/legacy-integration/connector-runs/" + UUID.randomUUID(), token(tenant, "data-engineer"));
        problem(foreign, 404);
        problem(missing, 404);
        assertThat(foreign.body().get("detail")).isEqualTo(missing.body().get("detail"));
        assertThat(foreign.body().has("instance")).isFalse();
        problem(get("/api/v1/legacy-integration/connector-runs/NOT-A-UUID", token(tenant, "data-engineer")), 400);
        problem(get("/api/v1/legacy-integration/connector-runs/" + id.toString().toUpperCase(), token(tenant, "data-engineer")), 400);
    }
    @Test
    void documentsShowMetadataAndExtractionStatusOnlyAndGetReturnsTheLatestVersion() throws Exception {
        UUID tenant = UUID.randomUUID();
        Instant t = Instant.parse("2026-12-04T07:00:00Z");
        UUID id = document(tenant, "a".repeat(64), t, "failed", "encrypted");
        document(tenant, "b".repeat(64), t.plusSeconds(60), "queued", null);
        String token = token(tenant, "tenant-administrator");
        PaginationHarness.Walk walk = PaginationHarness.walk(endpoint("/api/v1/legacy-integration/documents", token,
                ContractSchemas.schema("DocumentListEnvelope")), 1, 10);
        assertThat(walk.items()).extracting(n -> n.get("contentSha256").asString()).containsExactly("b".repeat(64), "a".repeat(64));
        assertThat(walk.items().get(1).get("extraction").get("failureReason").asString()).isEqualTo("encrypted");
        Reply latest = get("/api/v1/legacy-integration/documents/" + id, token);
        assertThat(latest.status()).isEqualTo(200);
        conforms(ContractSchemas.schema("DocumentEnvelope"), latest);
        assertThat(latest.body().get("data").get("contentSha256").asString()).isEqualTo("b".repeat(64));
        assertThat(latest.body().get("data").get("extraction").get("status").asString()).isEqualTo("queued");
        String text = latest.body().toString() + walk.items();
        assertThat(text).doesNotContain("s3://").doesNotContain("/raw/").doesNotContain("objectKey").doesNotContain("extractedText");
        problem(get("/api/v1/legacy-integration/documents/" + id, token(UUID.randomUUID(), "auditor")), 404);
    }
    @Test
    void aBareTenantHeaderWithoutAVerifiedPrincipalIsRejected() throws Exception {
        for (String path : List.of("/api/v1/legacy-integration/connectors", "/api/v1/legacy-integration/connector-runs",
                "/api/v1/legacy-integration/documents")) {
            problem(get(path, null, Map.of("X-Tenant-Id", SERVED.toString())), 401);
            problem(get(path, "not.a.token", Map.of("X-Tenant-Id", SERVED.toString())), 401);
        }
        // A token whose signature was altered is not a principal either. A character in the middle of the signature is changed (the last
        // base64url character of an Ed25519 signature holds only 2 data bits, so changing it can leave the signature bytes as they were).
        String valid = token(SERVED, "data-engineer");
        int at = valid.lastIndexOf('.') + 10;
        String forged = valid.substring(0, at) + (valid.charAt(at) == 'A' ? 'B' : 'A') + valid.substring(at + 1);
        problem(get("/api/v1/legacy-integration/connectors", forged), 401);
        // A verified principal whose X-Tenant-Id names another tenant: 403, audited in the principal's tenant.
        UUID tenant = UUID.randomUUID();
        problem(get("/api/v1/legacy-integration/connectors", token(tenant, "data-engineer"), Map.of("X-Tenant-Id", UUID.randomUUID().toString())), 403);
        assertThat(audits(tenant)).hasSize(1).allSatisfy(e -> assertThat(EventValidator.validateInbound(e).status().name()).isEqualTo("VALID"));
        // The internal health probe stays open.
        assertThat(get("/api/v1/legacy-integration/health", null).status()).isEqualTo(200);
    }
    @Test
    void aRoleTheOperationDoesNotAllowIs403AndAudited() throws Exception {
        UUID tenant = UUID.randomUUID();
        problem(get("/api/v1/legacy-integration/connectors", token(tenant, "auditor")), 403);
        problem(get("/api/v1/legacy-integration/documents", token(tenant, "release-manager", "firmware-engineer")), 403);
        List<String> audits = audits(tenant);
        assertThat(audits).hasSize(2);
        for (String audit : audits) {
            assertThat(EventValidator.validateInbound(audit).status().name()).isEqualTo("VALID");
            JsonNode event = JSON.readTree(audit);
            assertThat(event.get("tenantId").asString()).isEqualTo(tenant.toString());
            assertThat(event.get("payload").get("result").asString()).isEqualTo("denied");
            assertThat(event.get("payload").get("details").get("kind").asString()).isEqualTo("role-not-allowed");
            assertThat(audit).doesNotContain("Bearer");
        }
        assertThat(get("/api/v1/legacy-integration/connector-runs", token(tenant, "auditor")).status()).isEqualTo(200);
    }
    @Test
    void onlyCursorAndLimitAreAcceptedAsQueryParameters() throws Exception {
        String token = token(UUID.randomUUID(), "data-engineer");
        for (String q : List.of("?offset=10", "?page=2", "?limit=0", "?limit=201", "?limit=abc", "?sort=startedAt", "?cursor=forged")) {
            Reply reply = get("/api/v1/legacy-integration/connector-runs" + q, token);
            problem(reply, 400);
            assertThat(reply.body().get("errors").get(0).get("pointer").asString()).startsWith("/");
        }
        problem(get("/api/v1/legacy-integration/documents/" + UUID.randomUUID() + "?expand=text", token), 400);
        assertThat(get("/api/v1/legacy-integration/connector-runs?limit=200", token).status()).isEqualTo(200);
    }
    @Test
    void thisContextsHealthGroupHasOnlyItsOwnDatabase() {
        var group = healthGroups.get("legacy-integration");
        assertThat(group).isNotNull();
        assertThat(group.isMember(LegacyIntegrationPersistence.HEALTH)).isTrue();
        assertThat(group.isMember("db")).isFalse();
        assertThat(Set.of(LegacyIntegrationPersistence.HEALTH)).contains("legacyIntegrationDatabase");
    }
}
