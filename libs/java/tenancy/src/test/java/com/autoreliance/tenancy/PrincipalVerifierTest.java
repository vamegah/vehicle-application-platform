package com.autoreliance.tenancy;

import static com.autoreliance.tenancy.Tokens.TENANT_A;
import static com.autoreliance.tenancy.Tokens.TENANT_B;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.tenancy.PrincipalVerificationException.Reason;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

/** Unit tests of Internal_Principal verification (task 4.4): valid, expired, tampered, wrong audience, and claim rules. */
class PrincipalVerifierTest {

    static final String AUD = "release-assurance";
    final Tokens tokens = Tokens.generate("internal-principal:1");
    final PrincipalVerifier verifier = tokens.verifier();

    static void rejects(PrincipalVerifier v, String token, Reason reason) {
        assertThatThrownBy(() -> v.verify(token, AUD)).isInstanceOfSatisfying(PrincipalVerificationException.class,
                e -> assertThat(e.reason()).isEqualTo(reason));
    }

    void rejects(String token, Reason reason) {
        rejects(verifier, token, reason);
    }

    @Test
    void aValidTenantPrincipalCarriesItsTenantAndRoles() throws Exception {
        RequestPrincipal p = verifier.verify(tokens.tenantToken(TENANT_A, AUD), AUD);
        assertThat(p).isInstanceOfSatisfying(TenantPrincipal.class, t -> {
            assertThat(t.tenantId()).isEqualTo(UUID.fromString(TENANT_A));
            assertThat(t.roles()).containsExactly("release-manager");
            assertThat(t.traceId()).isEqualTo(Tokens.TRACE_ID);
            assertThat(t.audience()).isEqualTo(AUD);
        });
    }

    @Test
    void anAudienceArrayThatNamesTheContextIsAccepted() throws Exception {
        ObjectNode c = Tokens.tenantClaims(TENANT_A, AUD);
        c.putArray("aud").add("data-readiness").add(AUD);
        assertThat(verifier.verify(tokens.sign(c), AUD)).isInstanceOf(TenantPrincipal.class);
    }

    @Test
    void aValidOperatorPrincipalExposesOnlyTheSeparateTargetTenant() throws Exception {
        RequestPrincipal p = verifier.verify(tokens.operatorToken(TENANT_B, AUD), AUD);
        assertThat(p).isInstanceOfSatisfying(OperatorPrincipal.class, o -> {
            assertThat(o.operatorPrincipal()).isEqualTo("fictional-operator");
            assertThat(o.targetTenantId()).contains(UUID.fromString(TENANT_B));
            assertThat(o.roles()).containsExactly(OperatorPrincipal.ROLE);
        });
        assertThat(p).isNotInstanceOf(TenantPrincipal.class);
    }

    // ------------------------------------------------------------------ expiry

    @Test
    void anExpiredPrincipalIsRejected() {
        ObjectNode c = Tokens.tenantClaims(TENANT_A, AUD);
        long past = Instant.now().minusSeconds(600).getEpochSecond();
        c.put("iat", past);
        c.put("exp", past + 120);
        rejects(tokens.sign(c), Reason.EXPIRED);
    }

    @Test
    void expiryHonoursTheClockSkewAndNoMore() throws Exception {
        String token = tokens.tenantToken(TENANT_A, AUD);
        long exp = Tokens.MAPPER.readTree(Base64.getUrlDecoder().decode(token.split("\\.")[1])).get("exp").asLong();
        Clock within = Clock.fixed(Instant.ofEpochSecond(exp).plus(PrincipalVerifier.CLOCK_SKEW), ZoneOffset.UTC);
        Clock beyond = Clock.fixed(Instant.ofEpochSecond(exp).plus(PrincipalVerifier.CLOCK_SKEW).plusSeconds(1), ZoneOffset.UTC);
        assertThat(new PrincipalVerifier(tokens.keys(), within).verify(token, AUD)).isInstanceOf(TenantPrincipal.class);
        rejects(new PrincipalVerifier(tokens.keys(), beyond), token, Reason.EXPIRED);
    }

    @Test
    void aPrincipalIssuedInTheFutureOrLivingTooLongIsRejected() {
        ObjectNode future = Tokens.tenantClaims(TENANT_A, AUD);
        long later = Instant.now().plusSeconds(300).getEpochSecond();
        future.put("iat", later);
        future.put("exp", later + 60);
        rejects(tokens.sign(future), Reason.NOT_YET_VALID);
        ObjectNode longLived = Tokens.tenantClaims(TENANT_A, AUD);
        longLived.put("exp", longLived.get("iat").asLong() + PrincipalVerifier.MAX_LIFETIME.toSeconds() + 1);
        rejects(tokens.sign(longLived), Reason.LIFETIME_TOO_LONG);
    }

    // ------------------------------------------------------------------ tampering and keys

    @Test
    void aTamperedPayloadIsRejected() {
        String[] parts = tokens.tenantToken(TENANT_A, AUD).split("\\.");
        ObjectNode forged = Tokens.tenantClaims(TENANT_B, AUD);
        rejects(parts[0] + "." + Tokens.b64(Tokens.MAPPER.writeValueAsBytes(forged)) + "." + parts[2], Reason.BAD_SIGNATURE);
    }

    @Test
    void aTamperedSignatureIsRejected() {
        String token = tokens.tenantToken(TENANT_A, AUD);
        char last = token.charAt(token.length() - 2);
        rejects(token.substring(0, token.length() - 2) + (last == 'A' ? 'B' : 'A') + token.charAt(token.length() - 1), Reason.BAD_SIGNATURE);
    }

    @Test
    void aTokenSignedByAnotherKeyUnderTheSameKidIsRejected() {
        Tokens other = Tokens.generate("internal-principal:1");
        rejects(other.tenantToken(TENANT_A, AUD), Reason.BAD_SIGNATURE);
    }

    @Test
    void anUnknownKidIsRejected() {
        rejects(Tokens.generate("internal-principal:9").tenantToken(TENANT_A, AUD), Reason.UNKNOWN_KEY);
    }

    @Test
    void onlyEdDsaIsAccepted() {
        for (String alg : new String[] {"none", "HS256", "RS256", "ES256"}) {
            ObjectNode h = tokens.header();
            h.put("alg", alg);
            rejects(tokens.sign(h, Tokens.tenantClaims(TENANT_A, AUD)), Reason.UNSUPPORTED_ALGORITHM);
        }
        String unsigned = Tokens.b64("{\"alg\":\"none\"}".getBytes(StandardCharsets.UTF_8)) + "."
                + Tokens.b64(Tokens.MAPPER.writeValueAsBytes(Tokens.tenantClaims(TENANT_A, AUD))) + ".";
        rejects(unsigned, Reason.MALFORMED);
    }

    @Test
    void anUnexpectedHeaderFieldIsRejected() {
        ObjectNode h = tokens.header();
        h.put("jku", "https://attacker.example/keys");
        rejects(tokens.sign(h, Tokens.tenantClaims(TENANT_A, AUD)), Reason.MALFORMED);
    }

    @Test
    void malformedTokensAreRejected() {
        rejects(null, Reason.MISSING);
        rejects("", Reason.MISSING);
        rejects("a.b", Reason.MALFORMED);
        rejects("a.b.c.d", Reason.MALFORMED);
        rejects("not json.at.all", Reason.MALFORMED);
        rejects("x".repeat(PrincipalVerifier.MAX_TOKEN_LENGTH + 1), Reason.MALFORMED);
    }

    // ------------------------------------------------------------------ audience, issuer, claims

    @Test
    void aWrongAudienceIsRejected() {
        rejects(tokens.tenantToken(TENANT_A, "data-readiness"), Reason.WRONG_AUDIENCE);
    }

    @Test
    void aWrongIssuerIsRejected() {
        ObjectNode c = Tokens.tenantClaims(TENANT_A, AUD);
        c.put("iss", "someone-else");
        rejects(tokens.sign(c), Reason.WRONG_ISSUER);
    }

    @Test
    void claimRulesFailClosed() {
        ObjectNode noTenant = Tokens.tenantClaims(TENANT_A, AUD);
        noTenant.remove("tenantId");
        rejects(tokens.sign(noTenant), Reason.INVALID_CLAIMS);

        ObjectNode upper = Tokens.tenantClaims(TENANT_A.toUpperCase(), AUD);
        rejects(tokens.sign(upper), Reason.INVALID_CLAIMS);

        ObjectNode tenantWithTarget = Tokens.tenantClaims(TENANT_A, AUD);
        tenantWithTarget.put("targetTenantId", TENANT_B);
        rejects(tokens.sign(tenantWithTarget), Reason.INVALID_CLAIMS);

        ObjectNode operatorWithTenant = Tokens.operatorClaims(TENANT_B, AUD);
        operatorWithTenant.put("tenantId", TENANT_A);
        rejects(tokens.sign(operatorWithTenant), Reason.INVALID_CLAIMS);

        ObjectNode operatorWithTenantRole = Tokens.operatorClaims(TENANT_B, AUD);
        operatorWithTenantRole.putArray("roles").add(OperatorPrincipal.ROLE).add("auditor");
        rejects(tokens.sign(operatorWithTenantRole), Reason.INVALID_CLAIMS);

        ObjectNode unknownRole = Tokens.tenantClaims(TENANT_A, AUD);
        unknownRole.putArray("roles").add("superuser");
        rejects(tokens.sign(unknownRole), Reason.INVALID_CLAIMS);

        ObjectNode noRoles = Tokens.tenantClaims(TENANT_A, AUD);
        noRoles.putArray("roles");
        rejects(tokens.sign(noRoles), Reason.INVALID_CLAIMS);

        ObjectNode extra = Tokens.tenantClaims(TENANT_A, AUD);
        extra.put("tenantIds", TENANT_B);
        rejects(tokens.sign(extra), Reason.INVALID_CLAIMS);

        ObjectNode badTrace = Tokens.tenantClaims(TENANT_A, AUD);
        badTrace.put("traceId", "not-a-trace");
        rejects(tokens.sign(badTrace), Reason.INVALID_CLAIMS);

        ObjectNode stringExp = Tokens.tenantClaims(TENANT_A, AUD);
        stringExp.put("exp", "tomorrow");
        rejects(tokens.sign(stringExp), Reason.INVALID_CLAIMS);
    }

    @Test
    void aDuplicateClaimIsRejected() {
        String claims = Tokens.MAPPER.writeValueAsString(Tokens.tenantClaims(TENANT_A, AUD));
        String duplicated = claims.substring(0, claims.length() - 1) + ",\"tenantId\":\"" + TENANT_B + "\"}";
        String input = Tokens.b64(Tokens.MAPPER.writeValueAsBytes(tokens.header())) + "." + Tokens.b64(duplicated.getBytes(StandardCharsets.UTF_8));
        String signed;
        try {
            var s = java.security.Signature.getInstance("Ed25519");
            s.initSign(tokens.pair.getPrivate());
            s.update(input.getBytes(StandardCharsets.US_ASCII));
            signed = input + "." + Tokens.b64(s.sign());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        rejects(signed, Reason.MALFORMED);
    }
}
