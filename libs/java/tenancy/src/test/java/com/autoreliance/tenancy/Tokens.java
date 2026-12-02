package com.autoreliance.tenancy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** Test minting of Internal_Principal tokens with a local Ed25519 key (the gateway signs through Vault transit). */
final class Tokens {

    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final String TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();

    final KeyPair pair;
    final String kid;

    private Tokens(KeyPair pair, String kid) {
        this.pair = pair;
        this.kid = kid;
    }

    static Tokens generate(String kid) {
        try {
            return new Tokens(KeyPairGenerator.getInstance("Ed25519").generateKeyPair(), kid);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    PublicKeySource keys() {
        return PublicKeySource.of(Map.of(kid, pair.getPublic()));
    }

    PrincipalVerifier verifier() {
        return new PrincipalVerifier(keys());
    }

    ObjectNode header() {
        ObjectNode h = MAPPER.createObjectNode();
        h.put("alg", "EdDSA");
        h.put("typ", "JWT");
        h.put("kid", kid);
        return h;
    }

    static ObjectNode tenantClaims(String tenant, String audience) {
        long now = Instant.now().getEpochSecond();
        ObjectNode c = MAPPER.createObjectNode();
        c.put("iss", PrincipalVerifier.ISSUER);
        c.put("aud", audience);
        c.put("sub", "fictional-user-" + UUID.randomUUID());
        c.putArray("roles").add("release-manager");
        c.put("tenantId", tenant);
        c.put("traceId", TRACE_ID);
        c.put("iat", now);
        c.put("exp", now + 120);
        return c;
    }

    static ObjectNode operatorClaims(String targetTenant, String audience) {
        ObjectNode c = tenantClaims(TENANT_A, audience);
        c.remove("tenantId");
        c.putArray("roles").add(OperatorPrincipal.ROLE);
        c.put("sub", "fictional-operator");
        if (targetTenant != null) {
            c.put("targetTenantId", targetTenant);
        }
        return c;
    }

    String sign(ObjectNode claims) {
        return sign(header(), claims);
    }

    String sign(ObjectNode header, ObjectNode claims) {
        String input = b64(MAPPER.writeValueAsBytes(header)) + "." + b64(MAPPER.writeValueAsBytes(claims));
        try {
            Signature s = Signature.getInstance("Ed25519");
            s.initSign(pair.getPrivate());
            s.update(input.getBytes(StandardCharsets.US_ASCII));
            return input + "." + b64(s.sign());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    String tenantToken(String tenant, String audience) {
        return sign(tenantClaims(tenant, audience));
    }

    String operatorToken(String targetTenant, String audience) {
        return sign(operatorClaims(targetTenant, audience));
    }

    static String b64(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+profiles:.*\\R)?(?:\\s+#.*\\R)*\\s+image:\\s*(\\S+)")
                .matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image in docker-compose.yml");
        }
        return m.group(1);
    }

    static List<String> seedTenants() {
        return List.of(TENANT_A, TENANT_B);
    }
}
