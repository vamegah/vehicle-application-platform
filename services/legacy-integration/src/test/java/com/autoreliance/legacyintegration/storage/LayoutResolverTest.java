package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
/**
 * Task 7.7 layout-resolver tests (no Docker): a default tenant resolves to the two shared buckets, an approved exception tenant to its
 * dedicated pair with the same key form, {@code dedicated} without a reason and an approval reference fails startup, an unknown tenant is
 * refused, and the layout is read once per tenant at initialization (a changed source value is not seen until the resolver is rebuilt).
 * All tenant IDs are fictional.
 */
class LayoutResolverTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID C = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-06T10:00:00Z"), ZoneOffset.UTC);
    static Map<String, String> dedicated(String reason, String approval) {
        Map<String, String> f = new HashMap<>();
        f.put("storage.layout", "dedicated");
        if (reason != null) {
            f.put("storage.layout.reason", reason);
        }
        if (approval != null) {
            f.put("storage.layout.approval-ref", approval);
        }
        f.put("storage.layout.approved-at", "2026-12-01");
        return f;
    }
    @Test
    void aDefaultTenantResolvesToTheTwoSharedBuckets() {
        LayoutResolver resolver = new LayoutResolver("dev", List.of(A), t -> null, CLOCK);
        TenantLayout layout = resolver.layout(A);
        assertThat(layout.layout()).isEqualTo(TenantLayout.Layout.SHARED);
        assertThat(layout.bucket(BucketRole.RAW)).isEqualTo("autoreliance-raw-dev");
        assertThat(layout.bucket(BucketRole.TEXT)).isEqualTo("autoreliance-text-dev");
        assertThat(layout.prefix(BucketRole.RAW)).isEqualTo(A + "/raw/");
        assertThat(layout.prefix(BucketRole.TEXT)).isEqualTo(A + "/text/");
        assertThat(layout.loadedAt()).isEqualTo(CLOCK.instant());
        // An explicit shared entry is the same as no entry.
        LayoutResolver explicit = new LayoutResolver("dev", List.of(A), t -> new LayoutResolver.Entry(Map.of("storage.layout", "shared"), 3), CLOCK);
        assertThat(explicit.layout(A).bucket(BucketRole.RAW)).isEqualTo("autoreliance-raw-dev");
        assertThat(explicit.layout(A).vaultVersion()).isEqualTo(3);
    }
    @Test
    void anApprovedExceptionTenantResolvesToItsDedicatedBucketsWithTheSameKeyForm() {
        LayoutResolver resolver = new LayoutResolver("prod", List.of(A, C),
                t -> t.equals(C) ? new LayoutResolver.Entry(dedicated("physical-isolation", "DEC-2026-12-01-01"), 7) : null, CLOCK);
        TenantLayout c = resolver.layout(C);
        assertThat(c.layout()).isEqualTo(TenantLayout.Layout.DEDICATED);
        assertThat(c.bucket(BucketRole.RAW)).isEqualTo("autoreliance-raw-prod-" + C);
        assertThat(c.bucket(BucketRole.TEXT)).isEqualTo("autoreliance-text-prod-" + C);
        assertThat(c.bucket(BucketRole.TEXT)).hasSizeLessThanOrEqualTo(63);
        assertThat(c.prefix(BucketRole.RAW)).isEqualTo(C + "/raw/");
        assertThat(c.reason()).isEqualTo("physical-isolation");
        assertThat(c.approvalRef()).isEqualTo("DEC-2026-12-01-01");
        assertThat(c.vaultVersion()).isEqualTo(7);
        assertThat(resolver.layout(A).bucket(BucketRole.RAW)).isEqualTo("autoreliance-raw-prod");
        for (String reason : LayoutResolver.REASONS) {
            new LayoutResolver("prod", List.of(C), t -> new LayoutResolver.Entry(dedicated(reason, "DEC-1"), 1), CLOCK);
        }
    }
    @Test
    void dedicatedWithoutAReasonOrAnApprovalReferenceFailsStartup() {
        for (Map<String, String> entry : List.of(dedicated(null, "DEC-1"), dedicated("physical-isolation", null),
                dedicated("physical-isolation", " "), dedicated("cheaper", "DEC-1"), Map.of("storage.layout", "dedicated"),
                Map.of("storage.layout", "Dedicated"), Map.of("storage.layout", "per-tenant"))) {
            assertThatThrownBy(() -> new LayoutResolver("dev", List.of(C), t -> new LayoutResolver.Entry(entry, 1), CLOCK))
                    .as(entry.toString()).isInstanceOf(IllegalStateException.class).hasMessageContaining(C.toString());
        }
    }
    @Test
    void theEnvironmentNameIsTwoToEightLowercaseLettersOrDigits() {
        for (String env : List.of("d", "Dev", "dev-1", "abcdefghi", "")) {
            assertThatThrownBy(() -> new LayoutResolver(env, List.of(A), t -> null, CLOCK)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(new LayoutResolver("ci", List.of(A), t -> null, CLOCK).env()).isEqualTo("ci");
    }
    @Test
    void anUnknownTenantIsRefused() {
        LayoutResolver resolver = new LayoutResolver("dev", List.of(A), t -> null, CLOCK);
        assertThatThrownBy(() -> resolver.layout(C)).isInstanceOf(StorageException.Refused.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo("LAYOUT_UNKNOWN_TENANT"));
    }
    @Test
    void theLayoutIsReadOncePerTenantAndAChangedValueIsSeenOnlyAfterReinitialization() {
        AtomicInteger reads = new AtomicInteger();
        Map<UUID, LayoutResolver.Entry> vault = new HashMap<>();
        LayoutResolver.Source source = t -> {
            reads.incrementAndGet();
            return vault.get(t);
        };
        LayoutResolver resolver = new LayoutResolver("dev", List.of(A, C), source, CLOCK);
        assertThat(reads.get()).isEqualTo(2);
        vault.put(C, new LayoutResolver.Entry(dedicated("cost-allocation", "DEC-2"), 2));
        for (int i = 0; i < 100; i++) {
            assertThat(resolver.layout(C).bucket(BucketRole.RAW)).isEqualTo("autoreliance-raw-dev");
        }
        assertThat(reads.get()).isEqualTo(2);
        LayoutResolver reinitialized = new LayoutResolver("dev", List.of(A, C), source, CLOCK);
        assertThat(reinitialized.layout(C).bucket(BucketRole.RAW)).isEqualTo("autoreliance-raw-dev-" + C);
    }
}
