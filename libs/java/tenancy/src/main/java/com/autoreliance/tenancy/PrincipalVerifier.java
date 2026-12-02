package com.autoreliance.tenancy;

import com.autoreliance.tenancy.PrincipalVerificationException.Reason;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.PublicKey;
import java.security.Signature;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Verifies the gateway-minted Internal_Principal (design "Internal principal and tenant trust", Req 15.10, 15.11): a
 * compact JWS signed with Ed25519 ({@code alg: EdDSA}) by the Vault transit key {@code internal-principal}, {@code kid}
 * {@code internal-principal:<version>}.
 *
 * <p>Deliberately narrow: one algorithm, a fixed header, a fixed claim set, and every check fails closed. Claims:
 * {@code iss} = {@value #ISSUER}; {@code aud} = the receiving context; {@code sub}; {@code roles}; {@code tenantId}
 * (tenant principals only); {@code targetTenantId} (operator principals only, the {@code /admin/*} target);
 * {@code traceId}; {@code iat}; {@code exp} at most {@link #MAX_LIFETIME} after {@code iat}; optional {@code jti} and
 * {@code nbf}. A principal with the {@code platform-operator} role holds no other role and no {@code tenantId}; every
 * other principal has exactly one {@code tenantId} and only tenant roles.
 */
public final class PrincipalVerifier {

    public static final String ISSUER = "autoreliance-gateway";
    public static final Duration MAX_LIFETIME = Duration.ofMinutes(5);
    public static final Duration CLOCK_SKEW = Duration.ofSeconds(30);
    public static final Set<String> TENANT_ROLES = Set.of("release-manager", "firmware-engineer", "configuration-engineer",
            "data-engineer", "auditor", "tenant-administrator");
    static final int MAX_TOKEN_LENGTH = 8192;
    private static final Set<String> HEADER_FIELDS = Set.of("alg", "typ", "kid");
    private static final Set<String> CLAIMS = Set.of("iss", "aud", "sub", "roles", "tenantId", "targetTenantId", "traceId", "iat",
            "exp", "nbf", "jti");
    private static final Pattern SEGMENT = Pattern.compile("^[A-Za-z0-9_-]+$");
    private static final Pattern UUID_LOWER = Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");
    private static final Pattern TRACE_ID = Pattern.compile("^[0-9a-f]{32}$");
    private static final JsonMapper MAPPER = JsonMapper.builder().enable(tools.jackson.core.StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    private final PublicKeySource keys;
    private final Clock clock;

    public PrincipalVerifier(PublicKeySource keys, Clock clock) {
        this.keys = keys;
        this.clock = clock;
    }

    public PrincipalVerifier(PublicKeySource keys) {
        this(keys, Clock.systemUTC());
    }

    /** Verifies {@code token} for {@code audience}; returns the tenant or operator principal. */
    public RequestPrincipal verify(String token, String audience) throws PrincipalVerificationException {
        if (token == null || token.isEmpty()) {
            throw new PrincipalVerificationException(Reason.MISSING, "no Internal_Principal");
        }
        if (token.length() > MAX_TOKEN_LENGTH) {
            throw new PrincipalVerificationException(Reason.MALFORMED, "token too long");
        }
        String[] parts = token.split("\\.", -1);
        if (parts.length != 3 || !SEGMENT.matcher(parts[0]).matches() || !SEGMENT.matcher(parts[1]).matches()
                || !SEGMENT.matcher(parts[2]).matches()) {
            throw new PrincipalVerificationException(Reason.MALFORMED, "not a compact JWS");
        }
        JsonNode header = json(parts[0], "header");
        for (String name : header.propertyNames()) {
            if (!HEADER_FIELDS.contains(name)) {
                throw new PrincipalVerificationException(Reason.MALFORMED, "unexpected header field " + name);
            }
        }
        if (!"EdDSA".equals(text(header, "alg"))) {
            throw new PrincipalVerificationException(Reason.UNSUPPORTED_ALGORITHM, "alg must be EdDSA");
        }
        if (header.has("typ") && !"JWT".equals(text(header, "typ"))) {
            throw new PrincipalVerificationException(Reason.MALFORMED, "typ must be JWT");
        }
        String kid = text(header, "kid");
        PublicKey key = kid == null ? null : keys.find(kid).orElse(null);
        if (key == null) {
            throw new PrincipalVerificationException(Reason.UNKNOWN_KEY, "unknown kid " + (kid == null ? "(none)" : kid));
        }
        byte[] signature = decode(parts[2]);
        try {
            Signature verifier = Signature.getInstance("Ed25519");
            verifier.initVerify(key);
            verifier.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
            if (signature.length != 64 || !verifier.verify(signature)) {
                throw new PrincipalVerificationException(Reason.BAD_SIGNATURE, "signature does not verify");
            }
        } catch (GeneralSecurityException e) {
            throw new PrincipalVerificationException(Reason.BAD_SIGNATURE, e.getClass().getSimpleName());
        }
        return claims(json(parts[1], "payload"), audience);
    }

    private RequestPrincipal claims(JsonNode c, String audience) throws PrincipalVerificationException {
        for (String name : c.propertyNames()) {
            if (!CLAIMS.contains(name)) {
                throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "unexpected claim " + name);
            }
        }
        if (!ISSUER.equals(text(c, "iss"))) {
            throw new PrincipalVerificationException(Reason.WRONG_ISSUER, "iss must be " + ISSUER);
        }
        if (audience == null || !audienceMatches(c.get("aud"), audience)) {
            throw new PrincipalVerificationException(Reason.WRONG_AUDIENCE, "aud does not name " + audience);
        }
        Instant now = clock.instant();
        long iat = seconds(c, "iat");
        long exp = seconds(c, "exp");
        if (now.isAfter(Instant.ofEpochSecond(exp).plus(CLOCK_SKEW))) {
            throw new PrincipalVerificationException(Reason.EXPIRED, "expired at " + Instant.ofEpochSecond(exp));
        }
        if (Instant.ofEpochSecond(iat).isAfter(now.plus(CLOCK_SKEW))) {
            throw new PrincipalVerificationException(Reason.NOT_YET_VALID, "issued in the future");
        }
        if (c.has("nbf") && Instant.ofEpochSecond(seconds(c, "nbf")).isAfter(now.plus(CLOCK_SKEW))) {
            throw new PrincipalVerificationException(Reason.NOT_YET_VALID, "not valid before " + Instant.ofEpochSecond(seconds(c, "nbf")));
        }
        if (exp <= iat || exp - iat > MAX_LIFETIME.toSeconds()) {
            throw new PrincipalVerificationException(Reason.LIFETIME_TOO_LONG, "exp must be after iat and within " + MAX_LIFETIME);
        }
        String sub = text(c, "sub");
        if (sub == null || sub.isEmpty() || sub.length() > 256) {
            throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "sub is missing or too long");
        }
        String traceId = text(c, "traceId");
        if (traceId == null || !TRACE_ID.matcher(traceId).matches()) {
            throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "traceId must be 32 lowercase hex");
        }
        Set<String> roles = roles(c.get("roles"));
        Optional<UUID> tenant = uuidClaim(c, "tenantId");
        Optional<UUID> target = uuidClaim(c, "targetTenantId");
        Instant expiresAt = Instant.ofEpochSecond(exp);
        if (roles.contains(OperatorPrincipal.ROLE)) {
            if (roles.size() != 1) {
                throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "a platform-operator principal holds no tenant role");
            }
            if (tenant.isPresent()) {
                throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "a platform-operator principal carries no tenantId");
            }
            return new OperatorPrincipal(sub, target.orElse(null), traceId, audience, expiresAt);
        }
        if (tenant.isEmpty()) {
            throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "a tenant principal carries tenantId");
        }
        if (target.isPresent()) {
            throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "targetTenantId is for platform-operator principals only");
        }
        return new TenantPrincipal(sub, roles, tenant.get(), traceId, audience, expiresAt);
    }

    private static boolean audienceMatches(JsonNode aud, String audience) {
        if (aud == null) {
            return false;
        }
        if (aud.isString()) {
            return aud.stringValue().equals(audience);
        }
        if (aud.isArray()) {
            for (JsonNode a : aud) {
                if (a.isString() && a.stringValue().equals(audience)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static Set<String> roles(JsonNode roles) throws PrincipalVerificationException {
        if (roles == null || !roles.isArray() || roles.isEmpty()) {
            throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "roles must be a non-empty array");
        }
        Set<String> out = new HashSet<>();
        for (JsonNode r : roles) {
            if (!r.isString() || !(TENANT_ROLES.contains(r.stringValue()) || OperatorPrincipal.ROLE.equals(r.stringValue()))) {
                throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, "unknown role " + r);
            }
            out.add(r.stringValue());
        }
        return out;
    }

    private static Optional<UUID> uuidClaim(JsonNode c, String name) throws PrincipalVerificationException {
        JsonNode v = c.get(name);
        if (v == null || v.isNull()) {
            return Optional.empty();
        }
        if (!v.isString() || !UUID_LOWER.matcher(v.stringValue()).matches()) {
            throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, name + " must be a lowercase UUID");
        }
        return Optional.of(UUID.fromString(v.stringValue()));
    }

    private static long seconds(JsonNode c, String name) throws PrincipalVerificationException {
        JsonNode v = c.get(name);
        if (v == null || !v.isIntegralNumber() || !v.canConvertToLong()) {
            throw new PrincipalVerificationException(Reason.INVALID_CLAIMS, name + " must be an integer NumericDate");
        }
        return v.longValue();
    }

    private static String text(JsonNode n, String name) {
        JsonNode v = n.get(name);
        return v != null && v.isString() ? v.stringValue() : null;
    }

    private static byte[] decode(String segment) throws PrincipalVerificationException {
        try {
            return Base64.getUrlDecoder().decode(segment);
        } catch (IllegalArgumentException e) {
            throw new PrincipalVerificationException(Reason.MALFORMED, "segment is not base64url");
        }
    }

    private static JsonNode json(String segment, String what) throws PrincipalVerificationException {
        try {
            JsonNode n = MAPPER.readTree(decode(segment));
            if (n == null || !n.isObject()) {
                throw new PrincipalVerificationException(Reason.MALFORMED, what + " is not a JSON object");
            }
            return n;
        } catch (JacksonException e) {
            throw new PrincipalVerificationException(Reason.MALFORMED, what + " is not JSON");
        }
    }
}
