package com.autoreliance.legacyintegration.web;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.admincache.AdminCacheAudit;
import com.autoreliance.legacyintegration.admincache.AdminCacheConfig;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.InMemoryStorageProvider;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import com.autoreliance.tenancy.OperatorPrincipal;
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
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Task 7.17: {@code GET /admin/v1/layout-cache/{tenantId}} of legacy-integration, the test set of task 6.15 for this process. The cached
 * layout of a shared and a dedicated tenant, with one valid operator audit event per call; no credential, key, or payload field; no
 * layout read after initialization; 403 for a tenant principal, another tenant's operator, and a tenant header, each audited under the
 * path tenant; 401 for no or an invalid principal (audited as unauthenticated) and the wrong audience; 400 for a malformed tenant before
 * any principal check; 404 for a tenant this process did not load; 503 for a tenant refused at initialization and for a call that cannot
 * be audited; 405 for any method but GET; the route only on the admin-cache port and nothing else on it; every answer valid against
 * admin.yaml. All tenants and principals are fictional.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(LayoutCacheEndpointTest.Fixture.class)
class LayoutCacheEndpointTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final KeyPair SIGNER;
    static final UUID SHARED = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID DEDICATED = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final UUID REFUSED = UUID.fromString("11111111-2222-4333-8444-555555555555");
    static final UUID UNKNOWN = UUID.fromString("99999999-8888-4777-8666-555555555555");
    static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    static final Map<UUID, LayoutResolver.Entry> VAULT = new HashMap<>();
    static final AtomicInteger VAULT_READS = new AtomicInteger();
    static final AtomicBoolean AUDIT_DOWN = new AtomicBoolean();
    static {
        try {
            SIGNER = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        VAULT.put(DEDICATED, new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason", "physical-isolation",
                "storage.layout.approval-ref", "DEC-2026-11-30-fictional-7", "storage.layout.approved-at", "2026-11-30T12:00:00Z"), 7));
        VAULT.put(SHARED, new LayoutResolver.Entry(Map.of("storage.layout", "shared"), 3));
    }
    static LayoutResolver.Entry read(UUID tenant) {
        VAULT_READS.incrementAndGet();
        return VAULT.get(tenant);
    }
    @TestConfiguration
    static class Fixture {
        @Bean
        PublicKeySource testPrincipalKeys() {
            return PublicKeySource.of(Map.of("internal-principal:1", SIGNER.getPublic()));
        }
        @Bean
        StorageProvider testStorage() {
            return new InMemoryStorageProvider(new LayoutResolver("ci", List.of(SHARED), t -> null, Clock.systemUTC()), Clock.systemUTC());
        }
        /** The cache of this process, as StorageConfig publishes it: loaded once, with one tenant refused at initialization. */
        @Bean
        LayoutResolver testLayouts() {
            return new LayoutResolver("ci", List.of(SHARED, DEDICATED, REFUSED), LayoutCacheEndpointTest::read, Clock.systemUTC())
                    .refusing(Map.of(REFUSED, StorageInitializer.MIGRATION_MESSAGE));
        }
        /** The audit writer over a data source whose connections can be made to fail. */
        @Bean
        @Primary
        AdminCacheAudit failableAdminCacheAudit(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource) {
            return new AdminCacheAudit(new DelegatingDataSource(dataSource) {
                @Override
                public Connection getConnection() throws SQLException {
                    if (AUDIT_DOWN.get()) {
                        throw new SQLException("the outbox is down (fictional)");
                    }
                    return super.getConnection();
                }
            }, Clock.systemUTC());
        }
    }
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        registry.add("autoreliance.db.legacy_integration.url", pg::jdbcUrl);
        registry.add("autoreliance.db.legacy_integration.password", () -> pg.credentialFor("legacy_integration"));
        registry.add("autoreliance.connectors.tenants", SHARED::toString);
        registry.add("autoreliance.connectors.initial-delay", () -> "PT1H");
        registry.add("autoreliance.documents.discovery.initial-delay", () -> "PT1H");
    }
    @Value("${local.server.port}")
    int primaryPort;
    @Autowired
    AdminCacheConfig.AdminCachePort adminPort;
    @Autowired
    @Qualifier(LegacyIntegrationPersistence.DATA_SOURCE)
    DataSource dataSource;
    // ------------------------------------------------------------------ helpers
    static String sign(ObjectNode claims) {
        ObjectNode header = JSON.createObjectNode().put("alg", "EdDSA").put("typ", "JWT").put("kid", "internal-principal:1");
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
    static ObjectNode claims(String audience) {
        long now = Instant.now().getEpochSecond();
        return JSON.createObjectNode().put("iss", PrincipalVerifier.ISSUER).put("aud", audience).put("traceId", UUID.randomUUID().toString()
                .replace("-", "")).put("iat", now).put("exp", now + 120);
    }
    static String operator(UUID target) {
        return operator(target, ApiConfig.AUDIENCE);
    }
    static String operator(UUID target, String audience) {
        ObjectNode c = claims(audience).put("sub", "fictional-operator-" + UUID.randomUUID());
        c.putArray("roles").add(OperatorPrincipal.ROLE);
        if (target != null) {
            c.put("targetTenantId", target.toString());
        }
        return sign(c);
    }
    static String tenantToken(UUID tenant) {
        ObjectNode c = claims(ApiConfig.AUDIENCE).put("sub", "fictional-user-" + UUID.randomUUID()).put("tenantId", tenant.toString());
        c.putArray("roles").add("data-engineer");
        return sign(c);
    }
    static String b64(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
    record Reply(int status, String contentType, JsonNode body, HttpResponse<String> raw) {
    }
    Reply call(int port, String method, String path, String bearer, Map<String, String> headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .method(method, HttpRequest.BodyPublishers.noBody()).header("traceparent", TRACEPARENT);
        if (bearer != null) {
            request.header("Authorization", "Bearer " + bearer);
        }
        headers.forEach(request::header);
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
            return new Reply(response.statusCode(), response.headers().firstValue("Content-Type").orElse(""),
                    response.body().isEmpty() ? null : JSON.readTree(response.body()), response);
        }
    }
    Reply get(UUID tenant, String bearer) throws Exception {
        return call(adminPort.localPort(), "GET", "/admin/v1/layout-cache/" + tenant, bearer, Map.of());
    }
    static void problem(Reply reply, int status) {
        assertThat(reply.status()).as(String.valueOf(reply.body())).isEqualTo(status);
        assertThat(reply.contentType()).startsWith("application/problem+json");
        assertThat(ContractSchemas.errors(ContractSchemas.admin("AdminProblem"), reply.body())).as(reply.body().toString()).isEmpty();
        assertThat(reply.body().has("data")).isFalse();
        assertThat(reply.body().has("value")).isFalse();
    }
    List<JsonNode> audits(UUID tenant) throws Exception {
        return new TenantTransactions(dataSource).inTenant(tenant.toString(), c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM legacy_integration.outbox WHERE tenant_id = ? AND event_type = "
                    + "'audit.event.recorded' AND payload->'payload'->>'action' = 'layout-cache.read' ORDER BY created_at, id")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(JSON.readTree(rs.getString(1)));
                    }
                }
            }
            return out;
        });
    }
    List<JsonNode> newAudits(UUID tenant, int before) throws Exception {
        List<JsonNode> all = audits(tenant);
        return all.subList(before, all.size());
    }
    // ------------------------------------------------------------------ the cached layout
    @Test
    void aSharedTenantGetsItsCachedLayoutAndOneValidAuditEvent() throws Exception {
        int before = audits(SHARED).size();
        Reply r = get(SHARED, operator(SHARED));
        assertThat(r.status()).as(String.valueOf(r.body())).isEqualTo(200);
        assertThat(r.contentType()).startsWith("application/json");
        assertThat(ContractSchemas.errors(ContractSchemas.admin("LayoutCacheEnvelope"), r.body())).isEmpty();
        JsonNode data = r.body().get("data");
        assertThat(data.get("process").asString()).isEqualTo("legacy-integration/storage-adapter");
        assertThat(data.get("value").asString()).isEqualTo("shared");
        assertThat(data.get("vaultVersion").asInt()).isEqualTo(3);
        assertThat(data.get("reason").isNull()).isTrue();
        assertThat(Instant.parse(data.get("loadedAt").asString())).isBefore(Instant.now());
        assertThat(r.body().get("meta").get("tenantId").isNull()).isTrue();
        assertThat(r.body().get("meta").get("targetTenantId").asString()).isEqualTo(SHARED.toString());
        assertThat(r.body().get("meta").get("traceId").asString()).isEqualTo("0af7651916cd43dd8448eb211c80319c");
        List<JsonNode> events = newAudits(SHARED, before);
        assertThat(events).hasSize(1);
        JsonNode event = events.get(0);
        EventValidator.validateOutbound(event);
        assertThat(event.get("tenantId").asString()).isEqualTo(SHARED.toString());
        JsonNode p = event.get("payload");
        assertThat(List.of(p.get("action").asString(), p.get("result").asString(), p.get("route").asString(), p.get("targetTenantId").asString(),
                p.get("sourceContext").asString(), p.get("traceId").asString())).containsExactly("layout-cache.read", "allowed",
                        "/admin/v1/layout-cache/{tenantId}", SHARED.toString(), "legacy-integration", "0af7651916cd43dd8448eb211c80319c");
        assertThat(p.get("operatorPrincipal").asString()).startsWith("fictional-operator-");
    }
    @Test
    void aDedicatedTenantGetsItsLayoutWithTheReasonApprovalAndVaultVersion() throws Exception {
        JsonNode data = get(DEDICATED, operator(DEDICATED)).body().get("data");
        assertThat(List.of(data.get("value").asString(), data.get("reason").asString(), data.get("approvalRef").asString(),
                data.get("approvedAt").asString(), String.valueOf(data.get("vaultVersion").asInt()))).containsExactly("dedicated",
                        "physical-isolation", "DEC-2026-11-30-fictional-7", "2026-11-30T12:00:00Z", "7");
    }
    @Test
    void theAnswerHoldsNoCredentialKeyOrPayloadField() throws Exception {
        Reply r = get(DEDICATED, operator(DEDICATED));
        Set<String> fields = new HashSet<>();
        r.body().get("data").properties().forEach(e -> fields.add(e.getKey()));
        assertThat(fields).containsExactlyInAnyOrder("process", "value", "reason", "approvalRef", "approvedAt", "vaultVersion", "loadedAt");
        assertThat(r.raw().body()).doesNotContainIgnoringCase("secret").doesNotContainIgnoringCase("accessKey").doesNotContain("arn:")
                .doesNotContainIgnoringCase("keyArn").doesNotContainIgnoringCase("password").doesNotContain("autoreliance-raw")
                .doesNotContain("autoreliance-text").doesNotContainIgnoringCase("extractedText");
    }
    @Test
    void theCachedLayoutIsServedUntilReinitializationAndVaultIsNotRead() throws Exception {
        int reads = VAULT_READS.get();
        LayoutResolver.Entry original = VAULT.get(SHARED);
        VAULT.put(SHARED, new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason", "cost-allocation",
                "storage.layout.approval-ref", "DEC-2026-12-15-fictional-changed", "storage.layout.approved-at", "2026-12-15"), 9));
        try {
            for (int i = 0; i < 25; i++) {
                JsonNode data = get(SHARED, operator(SHARED)).body().get("data");
                assertThat(data.get("value").asString()).isEqualTo("shared");
                assertThat(data.get("vaultVersion").asInt()).isEqualTo(3);
            }
            assertThat(VAULT_READS.get()).as("no Vault read on any call").isEqualTo(reads);
            // A re-initialized adapter loads the changed entry.
            LayoutResolver reinitialized = new LayoutResolver("ci", List.of(SHARED), LayoutCacheEndpointTest::read, Clock.systemUTC());
            assertThat(reinitialized.layout(SHARED).vaultVersion()).isEqualTo(9);
        } finally {
            VAULT.put(SHARED, original);
        }
    }
    // ------------------------------------------------------------------ denied, refused, failed
    @Test
    void aTenantPrincipalIsForbiddenAndAuditedUnderThePathTenant() throws Exception {
        int before = audits(SHARED).size();
        problem(get(SHARED, tenantToken(SHARED)), 403);
        List<JsonNode> events = newAudits(SHARED, before);
        assertThat(events).hasSize(1);
        EventValidator.validateOutbound(events.get(0));
        assertThat(events.get(0).get("payload").get("result").asString()).isEqualTo("denied");
        assertThat(events.get(0).get("payload").get("operatorPrincipal").asString()).startsWith("fictional-user-");
    }
    @Test
    void anOperatorForAnotherTenantIsForbiddenAndAuditedUnderThePathTenant() throws Exception {
        int before = audits(SHARED).size();
        problem(get(SHARED, operator(DEDICATED)), 403);
        problem(get(SHARED, operator(null)), 403);
        assertThat(newAudits(SHARED, before)).hasSize(2).allMatch(e -> e.get("payload").get("result").asString().equals("denied"));
    }
    @Test
    void aTenantHeaderOnAnOperatorCallIsForbiddenAndAudited() throws Exception {
        int before = audits(SHARED).size();
        problem(call(adminPort.localPort(), "GET", "/admin/v1/layout-cache/" + SHARED, operator(SHARED), Map.of("X-Tenant-Id", SHARED.toString())), 403);
        assertThat(newAudits(SHARED, before)).hasSize(1);
    }
    @Test
    void noOrAnInvalidPrincipalIs401AndAuditedAsUnauthenticated() throws Exception {
        for (String bearer : new String[] {null, "not-a-token", operator(SHARED).replace('a', 'b')}) {
            int before = audits(SHARED).size();
            Reply r = get(SHARED, bearer);
            problem(r, 401);
            assertThat(r.raw().headers().firstValue("WWW-Authenticate")).hasValue("Bearer");
            List<JsonNode> events = newAudits(SHARED, before);
            assertThat(events).hasSize(1);
            assertThat(events.get(0).get("payload").get("operatorPrincipal").asString()).isEqualTo("unauthenticated");
        }
    }
    @Test
    void theWrongAudienceIs401() throws Exception {
        problem(get(SHARED, operator(SHARED, "data-readiness")), 401);
    }
    @Test
    void aMalformedTenantIs400BeforeAnyPrincipalCheckAndIsNotAudited() throws Exception {
        for (String tenant : new String[] {"not-a-uuid", SHARED.toString().toUpperCase(), SHARED + "x"}) {
            Reply r = call(adminPort.localPort(), "GET", "/admin/v1/layout-cache/" + tenant, null, Map.of());
            problem(r, 400);
        }
    }
    @Test
    void aTenantThisProcessDidNotLoadIs404AndAudited() throws Exception {
        int before = audits(UNKNOWN).size();
        Reply r = get(UNKNOWN, operator(UNKNOWN));
        problem(r, 404);
        assertThat(r.body().get("type").asString()).isEqualTo("https://errors.autoreliance.example/not-found");
        assertThat(newAudits(UNKNOWN, before)).hasSize(1).allMatch(e -> e.get("payload").get("result").asString().equals("denied"));
    }
    @Test
    void aTenantRefusedAtInitializationIs503WithNoValueAndAuditedAsAnError() throws Exception {
        int before = audits(REFUSED).size();
        Reply r = get(REFUSED, operator(REFUSED));
        problem(r, 503);
        assertThat(r.body().get("detail").asString()).contains("legacy-integration/storage-adapter").contains("refused");
        assertThat(newAudits(REFUSED, before)).hasSize(1).allMatch(e -> e.get("payload").get("result").asString().equals("error"));
    }
    @Test
    void onlyGetIsAllowedWhoeverCalls() throws Exception {
        for (String bearer : new String[] {operator(SHARED), null}) {
            int before = audits(SHARED).size();
            for (String method : new String[] {"POST", "PUT", "PATCH", "DELETE"}) {
                Reply r = call(adminPort.localPort(), method, "/admin/v1/layout-cache/" + SHARED, bearer, Map.of());
                assertThat(r.status()).as(method).isEqualTo(405);
                assertThat(r.contentType()).startsWith("application/problem+json");
                assertThat(r.raw().headers().firstValue("Allow")).hasValue("GET");
            }
            assertThat(newAudits(SHARED, before)).as("answered before any principal check").isEmpty();
        }
    }
    @Test
    void aCallThatCannotBeAuditedIs503WithNoValue() throws Exception {
        AUDIT_DOWN.set(true);
        try {
            for (String bearer : new String[] {operator(SHARED), tenantToken(SHARED), null}) {
                Reply r = get(SHARED, bearer);
                problem(r, 503);
                assertThat(r.body().get("detail").asString()).isEqualTo("the audit record could not be written");
            }
        } finally {
            AUDIT_DOWN.set(false);
        }
    }
    @Test
    void theRouteIsServedOnlyOnTheAdminCachePortAndNothingElseIsServedThere() throws Exception {
        assertThat(adminPort.localPort()).isPositive().isNotEqualTo(primaryPort);
        problem(call(primaryPort, "GET", "/admin/v1/layout-cache/" + SHARED, operator(SHARED), Map.of()), 404);
        for (String path : new String[] {ApiConfig.HEALTH_PATH, "/admin/v1/layout/" + SHARED, "/api/v1/legacy-integration/connectors",
                "/admin/v1/layout-cache/" + SHARED + "/refresh", "/admin/v1/layout-cache"}) {
            Reply r = call(adminPort.localPort(), "GET", path, operator(SHARED), Map.of());
            assertThat(r.status()).as(path).isEqualTo(404);
        }
        assertThat(call(primaryPort, "GET", ApiConfig.HEALTH_PATH, null, Map.of()).status()).isEqualTo(200);
    }
    @Test
    void everyAnswerConformsAndEveryContractedStatusIsAnswered() throws Exception {
        List<Reply> answers = new ArrayList<>(List.of(get(SHARED, operator(SHARED)), call(adminPort.localPort(), "GET",
                "/admin/v1/layout-cache/not-a-uuid", operator(SHARED), Map.of()), get(SHARED, null), get(SHARED, tenantToken(SHARED)),
                get(UNKNOWN, operator(UNKNOWN)), get(REFUSED, operator(REFUSED))));
        Set<Integer> seen = new HashSet<>();
        for (Reply r : answers) {
            seen.add(r.status());
            if (r.status() == 200) {
                assertThat(ContractSchemas.errors(ContractSchemas.admin("LayoutCacheEnvelope"), r.body())).isEmpty();
            } else {
                problem(r, r.status());
            }
        }
        assertThat(seen).containsExactlyInAnyOrder(200, 400, 401, 403, 404, 503);
    }
}
