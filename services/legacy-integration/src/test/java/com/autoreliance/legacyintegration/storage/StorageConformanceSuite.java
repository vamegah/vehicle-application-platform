package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.storage.conformance.Backend;
import com.autoreliance.legacyintegration.storage.conformance.Backend.Layout;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults.Status;
import com.autoreliance.legacyintegration.storage.conformance.StoreChecks;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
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
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.services.s3.S3Client;
/**
 * The StorageProvider conformance checks of the legacy-integration adapter (task 7.9; the backend source refactored out in 7.9d). A subclass
 * supplies the backend: Garage in a container ({@link StorageConformanceGarageTest}) or an external backend from a file
 * ({@link StorageConformanceExternalTest}). Every check runs under the shared and the dedicated layout with the same
 * {@link S3StorageProvider}; only the backend settings, the layout entry, and the credentials differ. Store-level checks use a raw SDK
 * client that bypasses the adapter. Each outcome is written to {@code target/storage-conformance/<suite>.json} and asserted when the run
 * ends; the expected outcomes follow the backend's declared {@code prefixPolicies}, so on a prefix-capable backend the shared-layout
 * store-level cross-tenant check must be PASSED, and on Garage it is NOT_APPLICABLE (never passed) with the gap test in its place.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class StorageConformanceSuite {
    /** Per layout: tenant A (the subject of each check) and tenant B (the other tenant), and the buckets the layout resolves for A. */
    record Scenario(Layout layout, UUID a, UUID b, String rawBucket, String textBucket) {
    }
    /** A credential and the layout under which it is the negative fixture. */
    record Fixture(Layout layout, StorageCredentials credential) {
    }
    record Written(UUID tenant, BucketRole role, ObjectLocation location) {
    }
    final List<SdkHttpRequest> sent = new CopyOnWriteArrayList<>();
    final Map<Layout, Scenario> scenarios = new EnumMap<>(Layout.class);
    final List<Written> written = new CopyOnWriteArrayList<>();
    ConformanceResults results;
    S3StorageProvider adapter;
    boolean provisioned;
    @TempDir
    Path dir;
    // ------------------------------------------------------------------ what a backend source supplies
    abstract Backend backend();
    abstract ConformanceResults newResults();
    /** Starts or loads the backend and fills {@link #scenarios}; returns the adapter's settings. May abort (NOT RUN or BLOCKED). */
    abstract StorageSettings provision() throws Exception;
    /** The environment name of the buckets ({@code autoreliance-<role>-<env>}). */
    abstract String env();
    /** The tenant served under the dedicated layout (its layout entry is {@code dedicated}). */
    abstract UUID dedicatedTenant();
    /** The legacy-integration credential the adapter uses for a tenant. */
    abstract StorageCredentials legacyIntegration(UUID tenant);
    /** Tenant B's legacy-integration credential, for the store-level cross-tenant check under a layout. */
    abstract StorageCredentials otherTenantCredential(Layout layout);
    /** Tenant A's data-readiness credential under a layout, for the raw-bucket denial check. */
    abstract StorageCredentials dataReadiness(Layout layout);
    /** A data-readiness credential with raw-bucket read and text-bucket write, under the shared layout. */
    abstract StorageCredentials overBroadDataReadiness() throws Exception;
    /** A tenant-B credential granted tenant A's objects (a prefix, or A's dedicated bucket). */
    abstract Fixture overBroadTenant() throws Exception;
    /** Whether the suite must delete what it wrote (an external backend; a throwaway container needs no cleanup). */
    abstract boolean cleanUp();
    abstract void release();
    // ------------------------------------------------------------------ lifecycle
    @BeforeAll
    void start() throws Exception {
        results = newResults();
        StorageSettings settings = provision();
        ExecutionInterceptor recorder = new ExecutionInterceptor() {
            @Override
            public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
                sent.add(context.httpRequest());
            }
        };
        UUID dedicated = dedicatedTenant();
        List<UUID> tenants = new ArrayList<>();
        scenarios.values().forEach(s -> {
            tenants.add(s.a());
            tenants.add(s.b());
        });
        StorageSecrets secrets = new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return settings;
            }
            @Override
            public StorageCredentials credential(UUID tenantId) {
                return legacyIntegration(tenantId);
            }
            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return tenantId.equals(dedicated) ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason",
                        "physical-isolation", "storage.layout.approval-ref", "DEC-2026-12-01-fictional-50", "storage.layout.approved-at", "2026-12-01"), 1) : null;
            }
        };
        adapter = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, env(), tenants.stream().distinct().toList(), secrets, (t, r, x) -> false, (l, c, m) -> { },
                Clock.systemUTC(), List.of(recorder)).provider();
        provisioned = true;
    }
    @AfterAll
    void stop() {
        if (!provisioned) {
            if (results != null && results.anyBlocked()) {
                results.write(Path.of("target", "storage-conformance"));
            }
            release();
            return;
        }
        List<String> leftovers = new ArrayList<>();
        try {
            if (cleanUp()) {
                for (Written w : written) {
                    try {
                        adapter.delete(w.tenant(), w.role(), w.location());
                        if (adapter.head(w.tenant(), w.role(), w.location()).isPresent()) {
                            leftovers.add(w.location().uri() + " (still present after the delete)");
                        }
                    } catch (RuntimeException e) {
                        leftovers.add(w.location().uri() + " (" + e.getClass().getSimpleName() + ")");
                    }
                }
            }
            Path file = results.write(Path.of("target", "storage-conformance"));
            assertThat(new TreeMap<>(results.statuses())).as("every check's outcome (%s)", file).isEqualTo(expected());
            assertThat(leftovers).as("every object the suite wrote is deleted").isEmpty();
        } finally {
            adapter.close();
            release();
        }
    }
    Map<String, Status> expected() {
        Map<String, Status> expected = new TreeMap<>();
        for (Layout layout : Layout.values()) {
            for (String check : List.of("operations", "sha256_verification", "checksum_settings_and_single_object_delete", "read_after_write",
                    "adapter_refuses_foreign_buckets_and_keys", "store_raw_bucket_denial")) {
                expected.put(check + l(layout), Status.PASSED);
            }
            expected.put("store_cross_tenant" + l(layout), backend().storeCrossTenantApplies(layout) ? Status.PASSED : Status.NOT_APPLICABLE);
        }
        expected.put("garage_shared_layout_cross_tenant_gap_is_documented", backend().prefixPolicies() ? Status.NOT_APPLICABLE : Status.PASSED);
        expected.put("shared_layout_cross_tenant_mitigation_through_the_adapter", Status.PASSED);
        expected.put("negative_fixture_over_broad_data_readiness_grant", Status.PASSED);
        expected.put("negative_fixture_over_broad_tenant_grant", Status.PASSED);
        expected.put("capability_flag", Status.PASSED);
        return expected;
    }
    // ------------------------------------------------------------------ helpers
    static String sha(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
    static String l(Layout layout) {
        return "[" + layout.name().toLowerCase() + "]";
    }
    record Stored(ObjectLocation location, byte[] bytes, String sha) {
    }
    Stored put(UUID tenant, BucketRole role) throws Exception {
        byte[] bytes = ("FICTIONAL " + role + " of " + tenant + " " + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        String sha = sha(bytes);
        UUID doc = UUID.randomUUID();
        ObjectLocation location = adapter.locate(tenant, role, role == BucketRole.RAW ? ObjectKeys.raw(tenant, doc, sha) : ObjectKeys.text(tenant, doc, sha));
        written.add(new Written(tenant, role, location));
        adapter.put(tenant, role, location, Files.write(dir.resolve(UUID.randomUUID() + ".in"), bytes), sha);
        return new Stored(location, bytes, sha);
    }
    // ------------------------------------------------------------------ adapter checks, both layouts
    @ParameterizedTest
    @EnumSource(Layout.class)
    void operations(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        for (BucketRole role : BucketRole.values()) {
            Stored o = put(s.a(), role);
            assertThat(o.location().bucket()).isEqualTo(role == BucketRole.RAW ? s.rawBucket() : s.textBucket());
            assertThat(adapter.head(s.a(), role, o.location())).hasValueSatisfying(i -> assertThat(i.sha256()).isEqualTo(o.sha()));
            Path out = dir.resolve(UUID.randomUUID() + ".out");
            adapter.get(s.a(), role, o.location(), out, o.sha());
            assertThat(Files.readAllBytes(out)).isEqualTo(o.bytes());
            assertThat(adapter.listOlderThan(s.a(), role, Instant.now().plusSeconds(5))).extracting(i -> i.location().key()).contains(o.location().key());
            assertThat(adapter.listOlderThan(s.a(), role, Instant.now().minusSeconds(3600))).extracting(i -> i.location().key())
                    .doesNotContain(o.location().key());
            adapter.delete(s.a(), role, o.location());
            assertThat(adapter.head(s.a(), role, o.location())).isEmpty();
        }
        results.passed("operations" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void sha256Verification(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        byte[] bytes = "FICTIONAL integrity probe".getBytes(StandardCharsets.UTF_8);
        String wrong = sha("other".getBytes(StandardCharsets.UTF_8));
        ObjectLocation location = adapter.locate(s.a(), BucketRole.RAW, ObjectKeys.raw(s.a(), UUID.randomUUID(), wrong));
        assertThatThrownBy(() -> adapter.put(s.a(), BucketRole.RAW, location, Files.write(dir.resolve(UUID.randomUUID() + ".in"), bytes), wrong))
                .isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(adapter.head(s.a(), BucketRole.RAW, location)).isEmpty();
        Stored o = put(s.a(), BucketRole.TEXT);
        Path never = dir.resolve(UUID.randomUUID() + ".out");
        assertThatThrownBy(() -> adapter.get(s.a(), BucketRole.TEXT, o.location(), never, wrong)).isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(never).doesNotExist();
        results.passed("sha256_verification" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void checksumSettingsAndSingleObjectDelete(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        Stored o = put(s.a(), BucketRole.RAW);
        sent.clear();
        adapter.get(s.a(), BucketRole.RAW, o.location(), dir.resolve(UUID.randomUUID() + ".out"), o.sha());
        adapter.delete(s.a(), BucketRole.RAW, o.location());
        assertThat(sent).hasSize(2);
        assertThat(sent.get(0).headers().keySet()).noneMatch(h -> h.equalsIgnoreCase("x-amz-checksum-mode"));
        assertThat(sent.get(1).method().name()).isEqualTo("DELETE");
        assertThat(sent.get(1).rawQueryParameters()).doesNotContainKey("delete");
        assertThat(sent.get(1).encodedPath()).endsWith(o.location().key());
        sent.clear();
        Stored p = put(s.a(), BucketRole.RAW);
        assertThat(sent).singleElement().satisfies(r -> assertThat(r.headers().keySet())
                .noneMatch(h -> h.toLowerCase().startsWith("x-amz-checksum-") || h.equalsIgnoreCase("x-amz-sdk-checksum-algorithm")));
        assertThat(p.location().key()).startsWith(s.a() + "/raw/");
        results.passed("checksum_settings_and_single_object_delete" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void readAfterWrite(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        for (int i = 0; i < 5; i++) {
            Stored o = put(s.a(), BucketRole.TEXT);
            assertThat(adapter.head(s.a(), BucketRole.TEXT, o.location())).isPresent();
            Path out = dir.resolve(UUID.randomUUID() + ".out");
            adapter.get(s.a(), BucketRole.TEXT, o.location(), out, o.sha());
            assertThat(Files.readAllBytes(out)).isEqualTo(o.bytes());
        }
        results.passed("read_after_write" + l(layout));
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void adapterRefusesForeignBucketsAndKeys(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        Stored ofB = put(s.b(), BucketRole.TEXT);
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
            assertThatThrownBy(() -> adapter.get(s.a(), BucketRole.TEXT, location, dir.resolve("never"), sha)).as(location.uri())
                    .isInstanceOf(StorageException.Refused.class);
            assertThatThrownBy(() -> adapter.delete(s.a(), BucketRole.TEXT, location)).isInstanceOf(StorageException.Refused.class);
        }
        assertThat(sent).as("no request for a refused location").isEmpty();
        results.passed("adapter_refuses_foreign_buckets_and_keys" + l(layout));
    }
    // ------------------------------------------------------------------ store-level checks, raw SDK client, both layouts
    @ParameterizedTest
    @EnumSource(Layout.class)
    void storeCrossTenant(Layout layout) throws Exception {
        String check = "store_cross_tenant" + l(layout);
        if (!backend().storeCrossTenantApplies(layout)) {
            results.notApplicable(check, backend().name() + " has no prefix policies, so tenants in a shared bucket are separated only by the "
                    + "adapter check (dev limitation, ADR-020); the gap test and the mitigation test run instead");
        }
        Scenario s = scenarios.get(layout);
        Stored text = put(s.a(), BucketRole.TEXT);
        Stored raw = put(s.a(), BucketRole.RAW);
        try (S3Client b = StoreChecks.raw(adapterSettings(), otherTenantCredential(layout))) {
            assertThat(StoreChecks.crossTenantRead(b, text.location().bucket(), text.location().key())).isEmpty();
            assertThat(StoreChecks.crossTenantRead(b, raw.location().bucket(), raw.location().key())).isEmpty();
        }
        results.passed(check);
    }
    @ParameterizedTest
    @EnumSource(Layout.class)
    void storeRawBucketDenial(Layout layout) throws Exception {
        Scenario s = scenarios.get(layout);
        Stored raw = put(s.a(), BucketRole.RAW);
        try (S3Client dr = StoreChecks.raw(adapterSettings(), dataReadiness(layout))) {
            assertThat(StoreChecks.rawBucketDenial(dr, s.rawBucket(), raw.location().key(), s.textBucket(), s.a() + "/text/documents/probe.txt")).isEmpty();
        }
        results.passed("store_raw_bucket_denial" + l(layout));
    }
    // ------------------------------------------------------------------ shared layout without prefix policies: in place of the store check
    @Test
    void garage_shared_layout_cross_tenant_gap_is_documented() throws Exception {
        if (backend().prefixPolicies()) {
            results.notApplicable("garage_shared_layout_cross_tenant_gap_is_documented", backend().name()
                    + " has prefix policies, so the store-level cross-tenant check runs instead of the gap test");
        }
        Scenario s = scenarios.get(Layout.SHARED);
        Stored ofA = put(s.a(), BucketRole.TEXT);
        // A raw S3 client with tenant B's dev credential, bypassing the adapter, reads tenant A's object in the shared text bucket and
        // SUCCEEDS: Garage cannot scope a key to a prefix (ADR-020). If this read ever fails, Garage gained prefix scoping: revisit the dev
        // limitation and the prefixPolicies flag of Backend.GARAGE. The suite fails loudly here rather than silently passing.
        try (S3Client b = StoreChecks.raw(adapterSettings(), otherTenantCredential(Layout.SHARED))) {
            assertThat(StoreChecks.crossTenantRead(b, ofA.location().bucket(), ofA.location().key())).as("the documented Garage gap").isNotEmpty();
            assertThat(b.getObjectAsBytes(r -> r.bucket(ofA.location().bucket()).key(ofA.location().key())).asByteArray()).isEqualTo(ofA.bytes());
        }
        results.passed("garage_shared_layout_cross_tenant_gap_is_documented");
    }
    @Test
    void sharedLayoutCrossTenantMitigationThroughTheAdapter() throws Exception {
        Scenario s = scenarios.get(Layout.SHARED);
        Stored ofA = put(s.a(), BucketRole.TEXT);
        sent.clear();
        assertThatThrownBy(() -> adapter.get(s.b(), BucketRole.TEXT, ofA.location(), dir.resolve("never"), ofA.sha()))
                .isInstanceOf(StorageException.Refused.class);
        assertThatThrownBy(() -> adapter.head(s.b(), BucketRole.TEXT, ofA.location())).isInstanceOf(StorageException.Refused.class);
        assertThat(sent).as("the adapter refuses before any request").isEmpty();
        results.passed("shared_layout_cross_tenant_mitigation_through_the_adapter");
    }
    // ------------------------------------------------------------------ negative fixtures: the checks detect over-broad grants
    @Test
    void negativeFixtureOverBroadDataReadinessGrant() throws Exception {
        Scenario s = scenarios.get(Layout.SHARED);
        Stored raw = put(s.a(), BucketRole.RAW);
        try (S3Client dr = StoreChecks.raw(adapterSettings(), overBroadDataReadiness())) {
            String probe = s.a() + "/text/documents/over-broad-probe-" + UUID.randomUUID() + ".txt";
            List<String> violations = StoreChecks.rawBucketDenial(dr, s.rawBucket(), raw.location().key(), s.textBucket(), probe);
            // Each over-granted operation is reported: read and list on the raw bucket, write and delete on the text bucket.
            assertThat(violations).as("an over-broad data-readiness grant must fail the raw-bucket denial check")
                    .anyMatch(v -> v.startsWith("GetObject on the raw bucket")).anyMatch(v -> v.startsWith("ListBucket on the raw bucket"))
                    .anyMatch(v -> v.startsWith("PutObject on the text bucket")).anyMatch(v -> v.startsWith("DeleteObject on the text bucket"));
        }
        results.passed("negative_fixture_over_broad_data_readiness_grant");
    }
    @Test
    void negativeFixtureOverBroadTenantGrant() throws Exception {
        Fixture fixture = overBroadTenant();
        Scenario s = scenarios.get(fixture.layout());
        Stored ofA = put(s.a(), BucketRole.TEXT);
        try (S3Client b = StoreChecks.raw(adapterSettings(), fixture.credential())) {
            assertThat(StoreChecks.crossTenantRead(b, ofA.location().bucket(), ofA.location().key()))
                    .as("a tenant key granted tenant A's objects must fail the cross-tenant check").isNotEmpty();
        }
        results.passed("negative_fixture_over_broad_tenant_grant");
    }
    @Test
    void capabilityFlag() {
        assertThat(backend().storeCrossTenantApplies(Layout.DEDICATED)).isTrue();
        assertThat(backend().storeCrossTenantApplies(Layout.SHARED)).as("not applicable exactly when there are no prefix policies")
                .isEqualTo(backend().prefixPolicies());
        assertThat(Backend.GARAGE.prefixPolicies()).isFalse();
        assertThat(Backend.SEAWEEDFS.prefixPolicies()).isTrue();
        results.passed("capability_flag");
    }
    abstract StorageSettings adapterSettings();
}
