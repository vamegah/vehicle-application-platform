package com.autoreliance.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.tenancy.PrincipalVerificationException;
import com.autoreliance.tenancy.PrincipalVerifier;
import com.autoreliance.tenancy.PublicKeySource;
import com.autoreliance.tenancy.TenantMismatchException;
import com.autoreliance.tenancy.TenantPrincipal;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** Task 4.8 unit tests: envelope shape, every problem status, identical 404 bodies, cursors, limit, offset/page, Jackson 3. */
class ApiLibraryTest {

    static final String TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    static final String TRACE = "0af7651916cd43dd8448eb211c80319c";
    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final KeyPair SIGNER = keyPair();
    static final Instant NOW = Instant.parse("2026-12-02T12:00:00Z");
    static final byte[] KEY_1 = "fictional-cursor-key-one-32-bytes!!".getBytes(StandardCharsets.US_ASCII);
    static final byte[] KEY_2 = "fictional-cursor-key-two-32-bytes!!".getBytes(StandardCharsets.US_ASCII);

    static KeyPair keyPair() {
        try {
            return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** A verified tenant principal from a token signed with the test key. */
    static TenantPrincipal principal(String tenant) throws PrincipalVerificationException {
        long now = Instant.now().getEpochSecond();
        ObjectNode c = MAPPER.createObjectNode();
        c.put("iss", PrincipalVerifier.ISSUER);
        c.put("aud", "release-assurance");
        c.put("sub", "fictional-user");
        c.putArray("roles").add("release-manager");
        c.put("tenantId", tenant);
        c.put("traceId", TRACE);
        c.put("iat", now);
        c.put("exp", now + 60);
        String header = b64("{\"alg\":\"EdDSA\",\"typ\":\"JWT\",\"kid\":\"internal-principal:1\"}".getBytes(StandardCharsets.UTF_8));
        String input = header + "." + b64(MAPPER.writeValueAsBytes(c));
        try {
            Signature s = Signature.getInstance("Ed25519");
            s.initSign(SIGNER.getPrivate());
            s.update(input.getBytes(StandardCharsets.US_ASCII));
            String token = input + "." + b64(s.sign());
            return (TenantPrincipal) new PrincipalVerifier(PublicKeySource.of(Map.of("internal-principal:1", SIGNER.getPublic())))
                    .verify(token, "release-assurance");
        } catch (PrincipalVerificationException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static String b64(byte[] b) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(b);
    }

    static CursorCodec codec(Instant now) {
        return new CursorCodec(Map.of("k1", KEY_1), "k1", Duration.ofHours(1), Clock.fixed(now, ZoneOffset.UTC));
    }

    static void badRequest(Runnable r, String pointer) {
        assertThatThrownBy(r::run).isInstanceOfSatisfying(ApiException.class, e -> {
            assertThat(e.type()).isEqualTo(ProblemType.BAD_REQUEST);
            assertThat(e.errors()).extracting(FieldError::pointer).contains(pointer);
        });
    }

    // ------------------------------------------------------------------ envelope

    @Test
    void theEnvelopeCarriesDataAndTheVerifiedTenant() throws Exception {
        ObjectNode data = MAPPER.createObjectNode().put("verdict", "fictional");
        JsonNode body = MAPPER.readTree(ApiEnvelope.write(ApiEnvelope.of(data, principal(TENANT_A), TRACE)));
        assertThat(body.propertyNames()).containsExactlyInAnyOrder("data", "meta");
        assertThat(body.get("data")).isEqualTo(data);
        assertThat(body.get("meta").propertyNames()).containsExactlyInAnyOrder("traceId", "tenantId");
        assertThat(body.get("meta").get("tenantId").asString()).isEqualTo(TENANT_A);
        assertThat(body.get("meta").get("traceId").asString()).isEqualTo(TRACE);
    }

    @Test
    void aPageCarriesNextCursorOrNullOnTheLastPage() throws Exception {
        var items = MAPPER.createArrayNode().add(1).add(2);
        JsonNode more = ApiEnvelope.page(items, principal(TENANT_A), TRACE, "next");
        assertThat(more.get("meta").get("nextCursor").asString()).isEqualTo("next");
        JsonNode last = ApiEnvelope.page(items, principal(TENANT_A), TRACE, null);
        assertThat(last.get("meta").has("nextCursor")).isTrue();
        assertThat(last.get("meta").get("nextCursor").isNull()).isTrue();
        assertThat(last.get("meta").propertyNames()).containsExactlyInAnyOrder("traceId", "tenantId", "nextCursor");
    }

    @Test
    void theEnvelopeRefusesAMissingPrincipalOrABadTraceId() throws Exception {
        assertThatThrownBy(() -> ApiEnvelope.of(MAPPER.nullNode(), null, TRACE)).isInstanceOf(IllegalArgumentException.class);
        TenantPrincipal p = principal(TENANT_A);
        assertThatThrownBy(() -> ApiEnvelope.of(MAPPER.nullNode(), p, "not-a-trace")).isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------------ problems

    @ParameterizedTest
    @EnumSource(ProblemType.class)
    void everyProblemStatusHasTheContractShape(ProblemType type) {
        Problems.Response r = Problems.of(type, "fictional detail", null, List.of(), TRACE);
        JsonNode body = r.body();
        assertThat(r.status()).isEqualTo(type.status());
        assertThat(body.get("type").asString()).isEqualTo("https://errors.autoreliance.example/" + type.uri().substring(ProblemType.BASE.length()));
        assertThat(body.get("status").asInt()).isEqualTo(type.status());
        assertThat(body.get("title").asString()).isNotBlank();
        assertThat(body.get("correlationId").asString()).matches("[0-9a-f-]{36}");
        assertThat(body.get("traceId").asString()).isEqualTo(TRACE);
        assertThat(body.has("instance")).isFalse();
    }

    @Test
    void theRequiredStatusesAreMapped() {
        assertThat(List.of(ProblemType.values())).extracting(ProblemType::status).contains(400, 401, 403, 404, 413, 504);
        assertThat(Problems.from(ApiException.badRequest("bad"), TRACE).status()).isEqualTo(400);
        assertThat(Problems.from(new PrincipalVerificationException(PrincipalVerificationException.Reason.EXPIRED, "x"), TRACE).status()).isEqualTo(401);
        assertThat(Problems.from(new TenantMismatchException("x"), TRACE).status()).isEqualTo(403);
        assertThat(Problems.from(ApiException.notFound(), TRACE).status()).isEqualTo(404);
        assertThat(Problems.from(new ApiException(ProblemType.PAYLOAD_TOO_LARGE, "too large", null, List.of()), TRACE).status()).isEqualTo(413);
        assertThat(Problems.from(new RuntimeException(new HttpTimeoutException("fictional timeout")), TRACE).status()).isEqualTo(504);
        Problems.Response internal = Problems.from(new IllegalStateException("secret internal detail"), TRACE);
        assertThat(internal.status()).isEqualTo(500);
        assertThat(ApiEnvelope.write(internal.body())).doesNotContain("secret internal detail").doesNotContain("IllegalStateException");
    }

    @Test
    void aCrossTenantNotFoundIsIdenticalToAMissingEntityNotFound() {
        JsonNode missing = Problems.notFound(TRACE).body().deepCopy();
        JsonNode otherTenant = Problems.from(ApiException.notFound(), TRACE).body().deepCopy();
        ((ObjectNode) missing).remove("correlationId");
        ((ObjectNode) otherTenant).remove("correlationId");
        assertThat(otherTenant).isEqualTo(missing);
        assertThat(ApiEnvelope.write(missing)).doesNotContain(TENANT_A).doesNotContain(TENANT_B);
    }

    @Test
    void fieldErrorsAndCodeAreWritten() {
        JsonNode body = Problems.of(ProblemType.BAD_REQUEST, "bad", "FICTIONAL_CODE", List.of(new FieldError("/limit", "too big")), TRACE).body();
        assertThat(body.get("code").asString()).isEqualTo("FICTIONAL_CODE");
        assertThat(body.get("errors").get(0).get("pointer").asString()).isEqualTo("/limit");
    }

    // ------------------------------------------------------------------ cursors

    @Test
    void aCursorRoundTripsForItsTenant() throws Exception {
        String cursor = codec(NOW).issue(principal(TENANT_A), "2026-12-01T10:00:00Z|fictional-id-42");
        assertThat(cursor.length()).isLessThanOrEqualTo(CursorCodec.MAX_LENGTH);
        assertThat(cursor).doesNotContain("=").matches("[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+");
        assertThat(codec(NOW.plusSeconds(60)).position(principal(TENANT_A), cursor)).isEqualTo("2026-12-01T10:00:00Z|fictional-id-42");
    }

    @Test
    void theCursorFormatIsSharedWithPython() throws Exception {
        // libs/python/api tests/test_api.py asserts the same payload bytes for the same inputs.
        String cursor = codec(NOW).issue(principal(TENANT_A), "fictional-position");
        String[] parts = cursor.split("\\.");
        assertThat(new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8))
                .isEqualTo("{\"v\":1,\"kid\":\"k1\",\"t\":\"0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d\",\"p\":\"fictional-position\",\"e\":1796216400}");
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(KEY_1, "HmacSHA256"));
        assertThat(Base64.getUrlDecoder().decode(parts[1])).isEqualTo(mac.doFinal(parts[0].getBytes(StandardCharsets.US_ASCII)));
    }

    @Test
    void aCursorIssuedForTenantAIsRejectedForTenantB() throws Exception {
        String cursor = codec(NOW).issue(principal(TENANT_A), "fictional-position");
        TenantPrincipal b = principal(TENANT_B);
        badRequest(() -> codec(NOW).position(b, cursor), "/cursor");
    }

    @Test
    void aTamperedMalformedOrExpiredCursorIsRejected() throws Exception {
        TenantPrincipal a = principal(TENANT_A);
        String cursor = codec(NOW).issue(a, "fictional-position");
        String[] parts = cursor.split("\\.");
        ObjectNode forged = (ObjectNode) MAPPER.readTree(Base64.getUrlDecoder().decode(parts[0]));
        forged.put("p", "another-position");
        String tampered = b64(MAPPER.writeValueAsBytes(forged)) + "." + parts[1];
        for (String bad : List.of(tampered, parts[0] + "." + parts[1].substring(1), "garbage", "a.b.c", "", "x".repeat(600), parts[0] + ".")) {
            badRequest(() -> codec(NOW).position(a, bad), "/cursor");
        }
        badRequest(() -> codec(NOW.plus(Duration.ofHours(1))).position(a, cursor), "/cursor");
        assertThat(codec(NOW.plus(Duration.ofMinutes(59))).position(a, cursor)).isEqualTo("fictional-position");
    }

    @Test
    void aRotatedKeyStillVerifiesAndAnUnknownKeyDoesNot() throws Exception {
        TenantPrincipal a = principal(TENANT_A);
        String oldCursor = codec(NOW).issue(a, "fictional-position");
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        CursorCodec rotated = CursorKeys.fromFields(Map.of("kid", "k2", "key", Base64.getEncoder().encodeToString(KEY_2),
                "previousKid", "k1", "previousKey", Base64.getEncoder().encodeToString(KEY_1)), Duration.ofHours(1), clock);
        assertThat(rotated.position(a, oldCursor)).isEqualTo("fictional-position");
        CursorCodec onlyNew = new CursorCodec(Map.of("k2", KEY_2), "k2", Duration.ofHours(1), clock);
        badRequest(() -> onlyNew.position(a, oldCursor), "/cursor");
        assertThatThrownBy(() -> new CursorCodec(Map.of("k1", "short".getBytes(StandardCharsets.US_ASCII)), "k1", Duration.ofHours(1), clock))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------------ page request

    @Test
    void limitDefaultsAndIsBounded() throws Exception {
        TenantPrincipal a = principal(TENANT_A);
        assertThat(PageRequest.parse(Map.of(), a, codec(NOW))).isEqualTo(new PageRequest(50, java.util.Optional.empty()));
        assertThat(PageRequest.parse(Map.of("limit", List.of("200")), a, codec(NOW)).limit()).isEqualTo(200);
        for (String bad : List.of("201", "0", "-1", "abc", "1.5", "99999")) {
            badRequest(() -> PageRequest.parse(Map.of("limit", List.of(bad)), a, codec(NOW)), "/limit");
        }
        badRequest(() -> PageRequest.parse(Map.of("limit", List.of("10", "20")), a, codec(NOW)), "/limit");
    }

    @Test
    void offsetAndPageAreRejected() throws Exception {
        TenantPrincipal a = principal(TENANT_A);
        badRequest(() -> PageRequest.parse(Map.of("offset", List.of("10")), a, codec(NOW)), "/offset");
        badRequest(() -> PageRequest.parse(Map.of("page", List.of("2")), a, codec(NOW)), "/page");
    }

    @Test
    void aPageRequestDecodesItsCursor() throws Exception {
        TenantPrincipal a = principal(TENANT_A);
        String cursor = codec(NOW).issue(a, "fictional-position");
        assertThat(PageRequest.parse(Map.of("cursor", List.of(cursor), "limit", List.of("25")), a, codec(NOW)))
                .isEqualTo(new PageRequest(25, java.util.Optional.of("fictional-position")));
        TenantPrincipal b = principal(TENANT_B);
        badRequest(() -> PageRequest.parse(Map.of("cursor", List.of(cursor)), b, codec(NOW)), "/cursor");
    }

    // ------------------------------------------------------------------ Jackson 3 (ADR-006)

    @Test
    void bodiesAreWrittenWithTheJackson3JsonMapperAndNoClassImportsJackson2() throws Exception {
        assertThat(ApiEnvelope.mapper()).isInstanceOf(tools.jackson.databind.json.JsonMapper.class);
        assertThat(ApiEnvelope.mapper().getClass().getName()).isEqualTo("tools.jackson.databind.json.JsonMapper");
        String written = ApiEnvelope.write(ApiEnvelope.of(MAPPER.createObjectNode().put("x", 1), principal(TENANT_A), TRACE));
        assertThat(MAPPER.readTree(written).get("data").get("x").asInt()).isEqualTo(1);
        assertThat(ApiEnvelope.write(Problems.notFound(TRACE).body())).contains("\"status\":404");
        Path main = Path.of("src/main/java");
        try (Stream<Path> files = Files.walk(main)) {
            List<Path> java = files.filter(p -> p.toString().endsWith(".java")).toList();
            assertThat(java).isNotEmpty();
            for (Path f : java) {
                assertThat(Files.readString(f)).as(f.toString()).doesNotContain("com.fasterxml.jackson.databind");
            }
        }
    }
}
