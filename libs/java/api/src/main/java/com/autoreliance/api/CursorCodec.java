package com.autoreliance.api;

import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.tenancy.TenantPrincipal;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Opaque, signed, tenant-bound cursors (Req 12.11, 12.12; decided by the user on 2026-12-02). A cursor is
 * {@code base64url(payload) "." base64url(HMAC-SHA256(payload))} with the payload
 * {@code {"v":1,"kid","t":tenantId,"p":position,"e":expiresAtEpochSeconds}}. The current key signs; every key in the set
 * verifies, so a rotated key keeps working until removed. A cursor that is malformed, longer than
 * {@value #MAX_LENGTH} characters, signed by an unknown key, tampered with, expired, or issued to another tenant is
 * rejected with 400 (pointer {@code /cursor}); the reason is never more specific than "invalid or expired", so a cursor
 * of another tenant is indistinguishable from a tampered one.
 */
public final class CursorCodec {

    public static final int MAX_LENGTH = 512;
    public static final Duration DEFAULT_TTL = Duration.ofHours(1);
    static final String INVALID = "The cursor is invalid or expired.";
    private static final Pattern KID = Pattern.compile("^[A-Za-z0-9_-]{1,32}$");
    private static final Pattern SEGMENT = Pattern.compile("^[A-Za-z0-9_-]+$");

    private final Map<String, byte[]> keys;
    private final String currentKid;
    private final Duration ttl;
    private final Clock clock;

    /** {@code keys}: kid to key bytes (at least 32 bytes each); {@code currentKid} signs. */
    public CursorCodec(Map<String, byte[]> keys, String currentKid, Duration ttl, Clock clock) {
        if (keys == null || !keys.containsKey(currentKid)) {
            throw new IllegalArgumentException("the current cursor key is missing");
        }
        Map<String, byte[]> copy = new LinkedHashMap<>();
        keys.forEach((kid, key) -> {
            if (!KID.matcher(kid).matches() || key == null || key.length < 32) {
                throw new IllegalArgumentException("a cursor key has a valid kid and at least 32 bytes");
            }
            copy.put(kid, key.clone());
        });
        this.keys = Map.copyOf(copy);
        this.currentKid = currentKid;
        this.ttl = ttl;
        this.clock = clock;
    }

    /** A cursor for the next page after {@code position}, bound to the principal's tenant. */
    public String issue(TenantPrincipal principal, String position) {
        if (position == null || position.isEmpty()) {
            throw new IllegalArgumentException("a cursor needs a position");
        }
        ObjectNode payload = ApiEnvelope.MAPPER.createObjectNode();
        payload.put("v", 1);
        payload.put("kid", currentKid);
        payload.put("t", principal.tenantId().toString());
        payload.put("p", position);
        payload.put("e", clock.instant().plus(ttl).getEpochSecond());
        String body = b64(ApiEnvelope.MAPPER.writeValueAsBytes(payload));
        String cursor = body + "." + b64(mac(keys.get(currentKid), body));
        if (cursor.length() > MAX_LENGTH) {
            throw new IllegalArgumentException("the position is too long for a cursor of " + MAX_LENGTH + " characters");
        }
        return cursor;
    }

    /** The position of a cursor the principal's tenant was issued; otherwise a 400 {@link ApiException}. */
    public String position(TenantPrincipal principal, String cursor) {
        if (cursor == null || cursor.isEmpty() || cursor.length() > MAX_LENGTH) {
            throw invalid();
        }
        int dot = cursor.indexOf('.');
        if (dot <= 0 || dot != cursor.lastIndexOf('.')) {
            throw invalid();
        }
        String body = cursor.substring(0, dot);
        String sig = cursor.substring(dot + 1);
        if (!SEGMENT.matcher(body).matches() || !SEGMENT.matcher(sig).matches()) {
            throw invalid();
        }
        JsonNode payload;
        byte[] signature;
        try {
            payload = ApiEnvelope.MAPPER.readTree(Base64.getUrlDecoder().decode(body));
            signature = Base64.getUrlDecoder().decode(sig);
        } catch (IllegalArgumentException | JacksonException e) {
            throw invalid();
        }
        if (payload == null || !payload.isObject() || payload.path("v").asInt(0) != 1) {
            throw invalid();
        }
        byte[] key = keys.get(payload.path("kid").asString(""));
        if (key == null || !MessageDigest.isEqual(mac(key, body), signature)) {
            throw invalid();
        }
        if (!principal.tenantId().toString().equals(payload.path("t").asString(""))) {
            throw invalid();
        }
        JsonNode e = payload.get("e");
        if (e == null || !e.isIntegralNumber() || clock.instant().getEpochSecond() >= e.asLong()) {
            throw invalid();
        }
        String position = payload.path("p").asString("");
        if (position.isEmpty()) {
            throw invalid();
        }
        return position;
    }

    static ApiException invalid() {
        return ApiException.badRequest(INVALID, new FieldError("/cursor", INVALID));
    }

    private static byte[] mac(byte[] key, String body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(body.getBytes(StandardCharsets.US_ASCII));
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String b64(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
