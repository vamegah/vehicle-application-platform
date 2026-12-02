package com.autoreliance.tenancy;

import java.security.PublicKey;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import org.springframework.vault.core.VaultOperations;
import org.springframework.vault.support.VaultResponse;

/**
 * Public keys of the Internal_Principal signer read from the Vault transit key (default {@code transit/keys/internal-principal},
 * type ed25519) through Spring Vault (ADR-003, ADR-010). The private key never leaves Vault; every key version Vault
 * still holds is accepted, so rotation needs no service change. Keys are cached: Vault is read at the first lookup and
 * again only when an unknown {@code kid} arrives, at most once per {@code minRefreshInterval}.
 */
public final class VaultTransitPublicKeys implements PublicKeySource {

    private static final Pattern NAME = Pattern.compile("^[a-z][a-z0-9-]*$");
    private static final System.Logger LOG = System.getLogger(VaultTransitPublicKeys.class.getName());
    private final VaultOperations vault;
    private final String mount;
    private final String keyName;
    private final Duration minRefreshInterval;
    private final Clock clock;
    private final Map<String, PublicKey> cache = new ConcurrentHashMap<>();
    private volatile Instant lastRefresh = Instant.EPOCH;

    public VaultTransitPublicKeys(VaultOperations vault, String mount, String keyName, Duration minRefreshInterval, Clock clock) {
        if (!NAME.matcher(mount).matches() || !NAME.matcher(keyName).matches()) {
            throw new IllegalArgumentException("invalid transit mount or key name");
        }
        this.vault = vault;
        this.mount = mount;
        this.keyName = keyName;
        this.minRefreshInterval = minRefreshInterval;
        this.clock = clock;
    }

    /** The platform default: {@code transit/keys/internal-principal}, refreshed at most every 30 s. */
    public static VaultTransitPublicKeys internalPrincipal(VaultOperations vault) {
        return new VaultTransitPublicKeys(vault, "transit", "internal-principal", Duration.ofSeconds(30), Clock.systemUTC());
    }

    @Override
    public Optional<PublicKey> find(String kid) {
        if (kid == null || !kid.startsWith(keyName + ":")) {
            return Optional.empty();
        }
        PublicKey key = cache.get(kid);
        if (key == null && clock.instant().isAfter(lastRefresh.plus(minRefreshInterval))) {
            try {
                refresh();
            } catch (RuntimeException e) {
                // Fail closed: an unknown kid stays unknown while Vault cannot be read.
                LOG.log(System.Logger.Level.ERROR, "cannot read transit key {0}/{1}: {2}", mount, keyName, e.toString());
            }
            key = cache.get(kid);
        }
        return Optional.ofNullable(key);
    }

    /** Reads every key version from Vault and replaces the cache. */
    public synchronized void refresh() {
        lastRefresh = clock.instant();
        VaultResponse response = vault.read(mount + "/keys/" + keyName);
        if (response == null || response.getData() == null) {
            throw new IllegalStateException("transit key " + mount + "/" + keyName + " not found");
        }
        Map<String, Object> data = response.getData();
        if (!"ed25519".equals(data.get("type"))) {
            throw new IllegalStateException("transit key " + keyName + " is not ed25519");
        }
        if (!(data.get("keys") instanceof Map<?, ?> versions)) {
            throw new IllegalStateException("transit key " + keyName + " has no key versions");
        }
        Map<String, PublicKey> fresh = new ConcurrentHashMap<>();
        for (Map.Entry<?, ?> e : versions.entrySet()) {
            if (e.getValue() instanceof Map<?, ?> version && version.get("public_key") instanceof String b64) {
                fresh.put(keyName + ":" + e.getKey(), PublicKeySource.ed25519(Base64.getDecoder().decode(b64)));
            }
        }
        cache.keySet().retainAll(fresh.keySet());
        cache.putAll(fresh);
    }
}
