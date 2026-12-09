package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
/**
 * Task 7.7b unit tests (no Docker) of the bounded-time credential cache: one read per tenant within the time-to-live, a new read after it,
 * a prefetch that serves the first request from the cache, and a missing or failing credential that fails closed without naming a value.
 */
class CachedStorageCredentialsTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-12-08T10:00:00Z");
        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }
        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
        @Override
        public Instant instant() {
            return now;
        }
    }
    static final class Secrets implements StorageSecrets {
        final Map<UUID, StorageCredentials> values = new ConcurrentHashMap<>();
        final AtomicInteger reads = new AtomicInteger();
        boolean fail;
        @Override
        public StorageSettings settings() {
            throw new AssertionError("not read by the cache");
        }
        @Override
        public StorageCredentials credential(UUID tenantId) {
            reads.incrementAndGet();
            if (fail) {
                throw new IllegalStateException("vault said no for FICTIONAL-SECRET-PATH");
            }
            return values.get(tenantId);
        }
        @Override
        public LayoutResolver.Entry layout(UUID tenantId) {
            throw new AssertionError("not read by the cache");
        }
    }
    @Test
    void aCredentialIsReadOnceWithinTheTimeToLiveAndAgainAfterIt() {
        Secrets secrets = new Secrets();
        secrets.values.put(A, new StorageCredentials("FICTIONAL-A1", "FICTIONAL-S1"));
        MutableClock clock = new MutableClock();
        CachedStorageCredentials cache = new CachedStorageCredentials(secrets, CachedStorageCredentials.DEFAULT_TTL, clock);
        assertThat(CachedStorageCredentials.DEFAULT_TTL).isEqualTo(Duration.ofMinutes(5));
        cache.prefetch(List.of(A));
        assertThat(secrets.reads.get()).isEqualTo(1);
        secrets.values.put(A, new StorageCredentials("FICTIONAL-A2", "FICTIONAL-S2"));
        for (int i = 0; i < 100; i++) {
            clock.now = clock.now.plusSeconds(2);
            assertThat(cache.forTenant(A).accessKeyId()).isEqualTo("FICTIONAL-A1");
        }
        assertThat(secrets.reads.get()).isEqualTo(1);
        clock.now = Instant.parse("2026-12-08T10:05:00Z");
        assertThat(cache.forTenant(A).accessKeyId()).isEqualTo("FICTIONAL-A2");
        assertThat(secrets.reads.get()).isEqualTo(2);
    }
    @Test
    void aMissingOrUnreadableCredentialFailsClosedWithoutNamingAValue() {
        Secrets secrets = new Secrets();
        CachedStorageCredentials cache = new CachedStorageCredentials(secrets, CachedStorageCredentials.DEFAULT_TTL, new MutableClock());
        cache.prefetch(List.of(B)); // skipped, not cached
        assertThatThrownBy(() -> cache.forTenant(B)).isInstanceOf(StorageException.Unavailable.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo("STORAGE_UNAVAILABLE"));
        secrets.fail = true;
        assertThatThrownBy(() -> cache.forTenant(B)).isInstanceOf(StorageException.Unavailable.class).hasNoCause()
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("FICTIONAL"));
        assertThat(secrets.reads.get()).isEqualTo(3);
        assertThatThrownBy(() -> new CachedStorageCredentials(secrets, Duration.ZERO, new MutableClock())).isInstanceOf(IllegalArgumentException.class);
    }
}
