package com.autoreliance.legacyintegration.storage;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
/**
 * The per-tenant storage credential, cached for a bounded time (task 7.7b): read for every served tenant at initialization, so a request
 * within the time-to-live reads nothing from Vault, and read again only after it expires. A missing or unreadable credential fails the
 * request closed ({@code STORAGE_UNAVAILABLE}); the message names neither the path nor a value.
 */
public final class CachedStorageCredentials implements StorageCredentials.Source {
    public static final Duration DEFAULT_TTL = Duration.ofMinutes(5);
    private record Cached(StorageCredentials credentials, Instant readAt) {
    }
    private final StorageSecrets secrets;
    private final Duration ttl;
    private final Clock clock;
    private final Map<UUID, Cached> cache = new ConcurrentHashMap<>();
    public CachedStorageCredentials(StorageSecrets secrets, Duration ttl, Clock clock) {
        if (ttl.isNegative() || ttl.isZero()) {
            throw new IllegalArgumentException("the credential time-to-live is positive");
        }
        this.secrets = Objects.requireNonNull(secrets);
        this.ttl = ttl;
        this.clock = Objects.requireNonNull(clock);
    }
    @Override
    public StorageCredentials forTenant(UUID tenantId) {
        Instant now = clock.instant();
        return cache.compute(tenantId, (t, cached) -> cached != null && now.isBefore(cached.readAt().plus(ttl)) ? cached : read(t, now))
                .credentials();
    }
    /** Reads the credential of each tenant now; a tenant whose credential cannot be read is skipped and fails on its first request. */
    public void prefetch(Collection<UUID> tenants) {
        for (UUID tenant : tenants) {
            try {
                forTenant(tenant);
            } catch (StorageException.Unavailable e) {
                // not cached: the tenant's first request reads again and fails closed if it is still missing
            }
        }
    }
    private Cached read(UUID tenant, Instant now) {
        StorageCredentials credentials;
        try {
            credentials = secrets.credential(tenant);
        } catch (RuntimeException e) {
            throw new StorageException.Unavailable("the storage credential could not be read");
        }
        if (credentials == null) {
            throw new StorageException.Unavailable("no storage credential is stored for the tenant");
        }
        return new Cached(credentials, now);
    }
}
