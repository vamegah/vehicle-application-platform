package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.storage.conformance.Backend;
import com.autoreliance.legacyintegration.storage.conformance.Backend.Layout;
import com.autoreliance.legacyintegration.storage.conformance.ComposeGarage;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults.Status;
import com.autoreliance.legacyintegration.storage.conformance.StoreChecks;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.services.s3.S3Client;
/**
 * The StorageProvider conformance suite for the legacy-integration adapter against Garage (task 7.9a; decided by the user on 2026-12-10).
 * Garage runs as compose runs it and platform/garage/bootstrap.sh creates the two shared buckets and the two keys, unchanged. Every check
 * runs under the shared and the dedicated layout with the same {@link S3StorageProvider}; only the layout entry and the credential differ.
 * Store-level checks use a raw SDK client that bypasses the adapter. The outcome of every check is written to
 * {@code target/storage-conformance/java-garage.json} and asserted at the end: on Garage under the shared layout the store-level
 * cross-tenant check is NOT_APPLICABLE (Garage has no prefix policies) and is never reported passed; the gap test and the mitigation test
 * run in its place. Tenant IDs and contents are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class StorageConformanceGarageTest {
    static final Backend BACKEND = Backend.GARAGE;
    static final String ENV = "dev";
    final ConformanceResults results = new ConformanceResults("java-garage");
    final List<SdkHttpRequest> sent = new CopyOnWriteArrayList<>();
    ComposeGarage garage;
    /** Per layout: tenant A (the subject of each check) and tenant B (the other tenant), with the adapter that serves both. */
    record Scenario(Layout layout, UUID a, UUID b, StorageCredentials aKey, S3StorageProvider adapter, String rawBucket, String textBucket) {
    }
    final Map<Layout, Scenario> scenarios = new EnumMap<>(Layout.class);
    @TempDir
    Path dir;
    @BeforeAll
    void start() throws Exception {
        garage = ComposeGarage.start();
        ExecutionInterceptor recorder = new ExecutionInterceptor() {
            @Override
            public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
                sent.add(context.httpRequest());
            }
        };
        // Shared: two tenants in the two shared buckets, both served with the one dev legacy-integration key (as in compose).
        UUID sharedA = UUID.randomUUID();
        UUID sharedB = UUID.randomUUID();
        scenarios.put(Layout.SHARED, new Scenario(Layout.SHARED, sharedA, sharedB, garage.legacyIntegration,
                adapter(List.of(sharedA, sharedB), null, Map.of(), recorder), "autoreliance-raw-dev", "autoreliance-text-dev"));
        // Dedicated: an approved exception tenant with its own bucket pair and key, beside a shared tenant on the dev key. data-readiness
        // gets read on the dedicated text bucket only, as storage-provision would grant.
        UUID dedicated = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        String raw = "autoreliance-raw-dev-" + dedicated;
        String text = "autoreliance-text-dev-" + dedicated;
        garage.createBucket(raw);
        garage.createBucket(text);
        StorageCredentials key = garage.createKey("tenant-" + dedicated.toString().substring(0, 8));
        garage.allow(raw, key, true, true);
        garage.allow(text, key, true, true);
        garage.allow(text, garage.dataReadiness, true, false);
        scenarios.put(Layout.DEDICATED, new Scenario(Layout.DEDICATED, dedicated, other, key,
                adapter(List.of(dedicated, other), dedicated, Map.of(dedicated, key), recorder), raw, text));
    }
    S3StorageProvider adapter(List<UUID> tenants, UUID dedicated, Map<UUID, StorageCredentials> keys, ExecutionInterceptor recorder) {
        StorageSecrets secrets = new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return garage.settings();
            }
            @Override
            public StorageCredentials credential(UUID tenantId) {
                return keys.getOrDefault(tenantId, garage.legacyIntegration);
            }
            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return tenantId.equals(dedicated) ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason",
                        "physical-isolation", "storage.layout.approval-ref", "DEC-FICTIONAL-50"), 1) : null;
            }
        };
        return StorageInitializer.initialize(ENV, tenants, secrets, (t, r, x) -> false, (l, c, m) -> { }, Clock.systemUTC(), List.of(recorder))
                .provider();
    }
    @AfterAll
    void stop() {
        Path file = results.write(Path.of("target", "storage-conformance"));
        try {
            Map<String, Status> expected = new TreeMap<>();
            for (Layout layout : Layout.values()) {
                String l = "[" + layout.name().toLowerCase() + "]";
                for (String check : List.of("operations", "sha256_verification", "checksum_settings_and_single_object_delete", "read_after_write",
                        "adapter_refuses_foreign_buckets_and_keys", "store_raw_bucket_denial")) {
                    expected.put(check + l, Status.PASSED);
                }
                expected.put("store_cross_tenant" + l, BACKEND.storeCrossTenantApplies(layout) ? Status.PASSED : Status.NOT_APPLICABLE);
            }
            expected.put("garage_shared_layout_cross_tenant_gap_is_documented", Status.PASSED);
            expected.put("shared_layout_cross_tenant_mitigation_through_the_adapter", Status.PASSED);
            expected.put("negative_fixture_over_broad_data_readiness_grant", Status.PASSED);
            expected.put("negative_fixture_over_broad_tenant_grant", Status.PASSED);
            expected.put("capability_flag", Status.PASSED);
            assertThat(new TreeMap<>(results.statuses())).as("every check's outcome (%s)", file).isEqualTo(expected);
        } finally {
            scenarios.values().forEach(s -> s.adapter().close());
            if (garage != null) {
                garage.close();
            }
        }
    }
    static String sha(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
    record Stored(ObjectLocation location, byte[] bytes, String sha) {
    }
    Stored put(Scenario s, UUID tenant, BucketRole role) throws Exception {
        byte[] bytes = ("FICTIONAL " + role + " of " + tenant + " " + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        String sha = sha(bytes);
        UUID doc = UUID.randomUUID();
        ObjectLocation location = s.adapter().locate(tenant, role, role == BucketRole.RAW ? ObjectKeys.raw(tenant, doc, sha) : ObjectKeys.text(tenant, doc, sha));
        s.adapter().put(tenant, role, location, Files.write(dir.resolve(UUID.randomUUID() + ".in"), bytes), sha);
        return new Stored(location, bytes, sha);
    }
    static String l(Layout layout) {
        return "[" + layout.name().toLowerCase() + "]";
    }
    // ------------------------------------------------------------------ adapter checks, both layouts
    @ParameterizedTest
    @EnumSource(Layout.class)
    void operations(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        for (BucketRole role : BucketRole.values()) {
            Stored o = put(s, s.a(), role);
            assertThat(o.location().bucket()).isEqualTo(role == BucketRole.RAW ? s.rawBucket() : s.textBucket());
            assertThat(s.adapter().head(s.a(), role, o.location())).hasValueSatisfying(i -> assertThat(i.sha256()).isEqualTo(o.sha()));
            Path out = dir.resolve(UUID.randomUUID() + ".out");
            s.adapter().get(s.a(), role, o.location(), out, o.sha());
            assertThat(Files.readAllBytes(out)).isEqualTo(o.bytes());
            assertThat(s.adapter().listOlderThan(s.a(), role, Instant.now().plusSeconds(5))).extracting(i -> i.location().key()).contains(o.location().key());
            assertThat(s.adapter().listOlderThan(s.a(), role, Instant.now().minusSeconds(3600))).extracting(i -> i.location().key())
                    .doesNotContain(o.location().key());
            s.adapter().delete(s.a(), role, o.location());
            assertThat(s.adapter().head(s.a(), role, o.location())).isEmpty();
        }
        results.passed("operations" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void sha256Verification(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        byte[] bytes = "FICTIONAL integrity probe".getBytes(StandardCharsets.UTF_8);
        String wrong = sha("other".getBytes(StandardCharsets.UTF_8));
        ObjectLocation location = s.adapter().locate(s.a(), BucketRole.RAW, ObjectKeys.raw(s.a(), UUID.randomUUID(), wrong));
        assertThatThrownBy(() -> s.adapter().put(s.a(), BucketRole.RAW, location, Files.write(dir.resolve("w.in"), bytes), wrong))
                .isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(s.adapter().head(s.a(), BucketRole.RAW, location)).isEmpty();
        Stored o = put(s, s.a(), BucketRole.TEXT);
        assertThatThrownBy(() -> s.adapter().get(s.a(), BucketRole.TEXT, o.location(), dir.resolve("x.out"), wrong))
                .isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(dir.resolve("x.out")).doesNotExist();
        results.passed("sha256_verification" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void checksumSettingsAndSingleObjectDelete(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        sent.clear();
        Stored o = put(s, s.a(), BucketRole.RAW);
        s.adapter().get(s.a(), BucketRole.RAW, o.location(), dir.resolve(UUID.randomUUID() + ".out"), o.sha());
        s.adapter().delete(s.a(), BucketRole.RAW, o.location());
        assertThat(sent).hasSize(3);
        assertThat(sent.get(0).headers().keySet()).noneMatch(h -> h.toLowerCase().startsWith("x-amz-checksum-") || h.equalsIgnoreCase("x-amz-sdk-checksum-algorithm"));
        assertThat(sent.get(1).headers().keySet()).noneMatch(h -> h.equalsIgnoreCase("x-amz-checksum-mode"));
        assertThat(sent.get(2).method().name()).isEqualTo("DELETE");
        assertThat(sent.get(2).rawQueryParameters()).doesNotContainKey("delete");
        assertThat(sent.get(2).encodedPath()).endsWith(o.location().key());
        results.passed("checksum_settings_and_single_object_delete" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void readAfterWrite(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        for (int i = 0; i < 5; i++) {
            Stored o = put(s, s.a(), BucketRole.TEXT);
            assertThat(s.adapter().head(s.a(), BucketRole.TEXT, o.location())).isPresent();
            Path out = dir.resolve(UUID.randomUUID() + ".out");
            s.adapter().get(s.a(), BucketRole.TEXT, o.location(), out, o.sha());
            assertThat(Files.readAllBytes(out)).isEqualTo(o.bytes());
        }
        results.passed("read_after_write" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void adapterRefusesForeignBucketsAndKeys(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        Stored ofB = put(s, s.b(), BucketRole.TEXT);
        String sha = "ab".repeat(32);
        List<ObjectLocation> foreign = List.of(
                ofB.location(),
                new ObjectLocation(s.rawBucket(), s.a() + "/raw/x"),
                new ObjectLocation(s.textBucket() + "-x", s.a() + "/text/x"),
                new ObjectLocation(s.textBucket(), s.b() + "/text/x"),
                new ObjectLocation(s.textBucket(), s.a() + "/text/../" + s.b() + "/text/x"),
                new ObjectLocation(s.textBucket(), s.a() + "/raw/x"));
        sent.clear();
        for (ObjectLocation location : foreign) {
            assertThatThrownBy(() -> s.adapter().get(s.a(), BucketRole.TEXT, location, dir.resolve("never"), sha)).as(location.uri())
                    .isInstanceOf(StorageException.Refused.class);
            assertThatThrownBy(() -> s.adapter().delete(s.a(), BucketRole.TEXT, location)).isInstanceOf(StorageException.Refused.class);
        }
        assertThat(sent).as("no request for a refused location").isEmpty();
        results.passed("adapter_refuses_foreign_buckets_and_keys" + l(layout));
    }
    // ------------------------------------------------------------------ store-level checks, raw SDK client, both layouts
    @ParameterizedTest
    @EnumSource(Layout.class)
    void storeCrossTenant(Layout layout) throws Exception {
        String check = "store_cross_tenant" + l(layout);
        if (!BACKEND.storeCrossTenantApplies(layout)) {
            results.notApplicable(check, BACKEND.name() + " has no prefix policies, so tenants in a shared bucket are separated only by the adapter "
                    + "check (dev limitation, ADR-020); the gap test and the mitigation test run instead");
        }
        Scenario s = scenarios.get(layout);
        Stored ofA = put(s, s.a(), BucketRole.TEXT);
        // Tenant B's credential (the dev legacy-integration key) against tenant A's object in A's dedicated bucket.
        try (S3Client b = StoreChecks.raw(garage.settings(), garage.legacyIntegration)) {
            assertThat(StoreChecks.crossTenantRead(b, ofA.location().bucket(), ofA.location().key())).isEmpty();
        }
        results.passed(check);
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void storeRawBucketDenial(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        Stored raw = put(s, s.a(), BucketRole.RAW);
        try (S3Client dr = StoreChecks.raw(garage.settings(), garage.dataReadiness)) {
            assertThat(StoreChecks.rawBucketDenial(dr, s.rawBucket(), raw.location().key(), s.textBucket(), s.a() + "/text/documents/probe.txt")).isEmpty();
        }
        results.passed("store_raw_bucket_denial" + l(layout));
    }
    // ------------------------------------------------------------------ Garage, shared layout: in place of the store-level cross-tenant test
    @Test
    void garage_shared_layout_cross_tenant_gap_is_documented() throws Exception {
        Scenario s = scenarios.get(Layout.SHARED);
        Stored ofA = put(s, s.a(), BucketRole.TEXT);
        // A raw S3 client with tenant B's dev credential, bypassing the adapter, reads tenant A's object in the shared text bucket and
        // SUCCEEDS: Garage cannot scope a key to a prefix (ADR-020). If this read ever fails, Garage gained prefix scoping: revisit the dev
        // limitation and the prefixPolicies flag of Backend.GARAGE. The suite fails loudly here rather than silently passing.
        try (S3Client b = StoreChecks.raw(garage.settings(), garage.legacyIntegration)) {
            assertThat(StoreChecks.crossTenantRead(b, ofA.location().bucket(), ofA.location().key())).as("the documented Garage gap").isNotEmpty();
            assertThat(b.getObjectAsBytes(r -> r.bucket(ofA.location().bucket()).key(ofA.location().key())).asByteArray()).isEqualTo(ofA.bytes());
        }
        results.passed("garage_shared_layout_cross_tenant_gap_is_documented");
    }
    @Test
    void sharedLayoutCrossTenantMitigationThroughTheAdapter() throws Exception {
        Scenario s = scenarios.get(Layout.SHARED);
        Stored ofA = put(s, s.a(), BucketRole.TEXT);
        sent.clear();
        assertThatThrownBy(() -> s.adapter().get(s.b(), BucketRole.TEXT, ofA.location(), dir.resolve("never"), ofA.sha()))
                .isInstanceOf(StorageException.Refused.class);
        assertThatThrownBy(() -> s.adapter().head(s.b(), BucketRole.TEXT, ofA.location())).isInstanceOf(StorageException.Refused.class);
        assertThat(sent).as("the adapter refuses before any request").isEmpty();
        results.passed("shared_layout_cross_tenant_mitigation_through_the_adapter");
    }
    // ------------------------------------------------------------------ negative fixtures: the checks detect over-broad grants
    @Test
    void negativeFixtureOverBroadDataReadinessGrant() throws Exception {
        Scenario s = scenarios.get(Layout.SHARED);
        Stored raw = put(s, s.a(), BucketRole.RAW);
        StorageCredentials overBroad = garage.createKey("data-readiness-over-broad");
        garage.allow(s.rawBucket(), overBroad, true, false);
        garage.allow(s.textBucket(), overBroad, true, true);
        try (S3Client dr = StoreChecks.raw(garage.settings(), overBroad)) {
            // Each over-granted operation is reported: read and list on the raw bucket, write and delete on the text bucket.
            assertThat(StoreChecks.rawBucketDenial(dr, s.rawBucket(), raw.location().key(), s.textBucket(), s.a() + "/text/documents/probe.txt"))
                    .as("an over-broad data-readiness grant must fail the raw-bucket denial check")
                    .anyMatch(v -> v.startsWith("GetObject on the raw bucket")).anyMatch(v -> v.startsWith("ListBucket on the raw bucket"))
                    .anyMatch(v -> v.startsWith("PutObject on the text bucket")).anyMatch(v -> v.startsWith("DeleteObject on the text bucket"));
        }
        results.passed("negative_fixture_over_broad_data_readiness_grant");
    }
    @Test
    void negativeFixtureOverBroadTenantGrant() throws Exception {
        Scenario s = scenarios.get(Layout.DEDICATED);
        Stored ofA = put(s, s.a(), BucketRole.TEXT);
        StorageCredentials overBroad = garage.createKey("tenant-b-over-broad");
        garage.allow(s.textBucket(), overBroad, true, false);
        try (S3Client b = StoreChecks.raw(garage.settings(), overBroad)) {
            assertThat(StoreChecks.crossTenantRead(b, ofA.location().bucket(), ofA.location().key()))
                    .as("a tenant key granted tenant A's bucket must fail the cross-tenant check").isNotEmpty();
        }
        results.passed("negative_fixture_over_broad_tenant_grant");
    }
    @Test
    void capabilityFlag() {
        assertThat(Backend.GARAGE.prefixPolicies()).isFalse();
        assertThat(Backend.GARAGE.storeCrossTenantApplies(Layout.SHARED)).as("not applicable, never passed").isFalse();
        assertThat(Backend.GARAGE.storeCrossTenantApplies(Layout.DEDICATED)).isTrue();
        assertThat(Backend.SEAWEEDFS.storeCrossTenantApplies(Layout.SHARED)).isTrue();
        results.passed("capability_flag");
    }
}
