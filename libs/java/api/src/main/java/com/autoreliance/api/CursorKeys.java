package com.autoreliance.api;

import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.vault.core.VaultOperations;
import org.springframework.vault.support.VaultResponse;

/**
 * The cursor signing keys from Vault (KV v2 {@value #PATH}), read once at startup through Spring Vault (ADR-010).
 * Fields: {@code kid} and {@code key} (base64, at least 32 bytes) sign new cursors; optional {@code previousKid} and
 * {@code previousKey} still verify, so a rotation does not invalidate cursors in flight.
 */
public final class CursorKeys {

    public static final String PATH = "kv/data/platform/api/cursor-signing";

    private CursorKeys() {
    }

    /** A codec from the KV fields (also used by tests and by components that read the secret another way). */
    public static CursorCodec fromFields(Map<String, ?> fields, Duration ttl, Clock clock) {
        Object kid = fields.get("kid");
        Object key = fields.get("key");
        if (!(kid instanceof String k) || !(key instanceof String v)) {
            throw new IllegalStateException("the cursor signing secret has no kid and key");
        }
        Map<String, byte[]> keys = new LinkedHashMap<>();
        keys.put(k, Base64.getDecoder().decode(v));
        if (fields.get("previousKid") instanceof String pk && fields.get("previousKey") instanceof String pv) {
            keys.put(pk, Base64.getDecoder().decode(pv));
        }
        return new CursorCodec(keys, k, ttl, clock);
    }

    /** Reads {@value #PATH} once; the default lifetime is one hour. */
    @SuppressWarnings("unchecked")
    public static CursorCodec fromVault(VaultOperations vault) {
        VaultResponse r = vault.read(PATH);
        if (r == null || r.getData() == null || !(r.getData().get("data") instanceof Map<?, ?> data)) {
            throw new IllegalStateException("the cursor signing secret " + PATH + " is missing");
        }
        return fromFields((Map<String, ?>) data, CursorCodec.DEFAULT_TTL, Clock.systemUTC());
    }
}
