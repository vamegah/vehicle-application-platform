package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
/**
 * Task 7.7 adapter-level refusal tests (no Docker): every bucket or key outside what the tenant's layout resolves to for the role is refused
 * before the credential is resolved or any request is sent, under the shared layout (tenants A and B) and the dedicated layout (tenant C),
 * for every operation. The endpoint is a closed local port: a request that slipped through would fail as STORAGE_UNAVAILABLE, not as a
 * refusal, and the recording interceptor would count it. All tenant IDs are fictional.
 */
class S3StorageProviderRefusalTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final UUID C = UUID.fromString("c0ffee00-1d2e-4f30-8a4b-5c6d7e8f9012");
    static final UUID UNKNOWN = UUID.fromString("dddddddd-0000-4000-8000-000000000001");
    static final String SHA = "ab".repeat(32);
    final AtomicInteger requests = new AtomicInteger();
    final AtomicInteger credentialReads = new AtomicInteger();
    S3StorageProvider adapter;
    @TempDir
    Path dir;
    Path file;
    @BeforeEach
    void setUp() throws Exception {
        LayoutResolver resolver = new LayoutResolver("dev", List.of(A, B, C),
                t -> t.equals(C) ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason", "retention-profile",
                        "storage.layout.approval-ref", "DEC-2026-12-01-fictional-1", "storage.layout.approved-at", "2026-12-01"), 1) : null,
                Clock.fixed(Instant.parse("2026-12-06T10:00:00Z"), ZoneOffset.UTC));
        ExecutionInterceptor recorder = new ExecutionInterceptor() {
            @Override
            public void beforeExecution(Context.BeforeExecution context, ExecutionAttributes attributes) {
                requests.incrementAndGet();
            }
        };
        adapter = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, new StorageSettings(URI.create("http://127.0.0.1:9"), "garage", true), resolver, t -> {
            credentialReads.incrementAndGet();
            return new StorageCredentials("FICTIONAL-KEY", "FICTIONAL-SECRET");
        }, List.of(recorder));
        file = Files.writeString(dir.resolve("in.pdf"), "fictional");
    }
    @AfterEach
    void tearDown() {
        adapter.close();
    }
    /** Every operation that takes a location, applied to {@code location} for {@code tenant} in {@code role}. */
    List<Consumer<ObjectLocation>> operations(UUID tenant, BucketRole role) {
        return List.of(
                l -> adapter.put(tenant, role, l, file, SHA),
                l -> adapter.get(tenant, role, l, dir.resolve("out"), SHA),
                l -> adapter.head(tenant, role, l),
                l -> adapter.delete(tenant, role, l));
    }
    void assertRefused(UUID tenant, BucketRole role, ObjectLocation location, String code) {
        for (Consumer<ObjectLocation> op : operations(tenant, role)) {
            assertThatThrownBy(() -> op.accept(location)).as("%s %s %s", tenant, role, location)
                    .isInstanceOf(StorageException.Refused.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo(code));
        }
        assertThat(requests.get()).as("store requests").isZero();
        assertThat(credentialReads.get()).as("credential reads").isZero();
    }
    /** The refused buckets for a tenant in a role: another tenant's, the other role's, and prefix-collision names. */
    static List<String> foreignBuckets(UUID tenant, boolean dedicated, BucketRole role) {
        String own = "autoreliance-" + role.segment + "-dev" + (dedicated ? "-" + tenant : "");
        BucketRole other = role == BucketRole.RAW ? BucketRole.TEXT : BucketRole.RAW;
        List<String> buckets = new ArrayList<>(List.of(
                "autoreliance-" + other.segment + "-dev" + (dedicated ? "-" + tenant : ""),
                "autoreliance-" + role.segment + "-dev-" + (tenant.equals(B) ? A : B),
                "autoreliance-" + role.segment + "-prod" + (dedicated ? "-" + tenant : ""),
                own + "x", own + "-x", own.substring(0, own.length() - 1), own.toUpperCase(), " " + own, own + "/", ""));
        buckets.add(dedicated ? "autoreliance-" + role.segment + "-dev" : own + "-" + tenant);
        return buckets;
    }
    static List<String> foreignKeys(UUID tenant, BucketRole role) {
        BucketRole other = role == BucketRole.RAW ? BucketRole.TEXT : BucketRole.RAW;
        UUID otherTenant = tenant.equals(B) ? A : B;
        String p = tenant + "/" + role.segment + "/";
        return List.of(
                "documents/x.pdf",
                otherTenant + "/" + role.segment + "/documents/x.pdf",
                tenant + "/" + other.segment + "/documents/x.pdf",
                p + "../" + otherTenant + "/" + role.segment + "/x",
                p + "documents/../../../" + otherTenant + "/" + role.segment + "/x",
                p + "./x", p + "documents//x", p + "documents/x/", p, tenant + "/" + role.segment, "/" + p + "x",
                p + "documents\\..\\x", p + "documents/x\u0000", p + "documents/\nx", p + "x\u007f",
                tenant.toString().toUpperCase() + "/" + role.segment + "/x", tenant + "-x/" + role.segment + "/x",
                p + "a".repeat(1100));
    }
    @Test
    void theSharedLayoutRefusesEveryBucketButTheResolvedOneAndEveryKeyOutsideTheTenantsPrefix() {
        for (UUID tenant : List.of(A, B)) {
            for (BucketRole role : BucketRole.values()) {
                for (String bucket : foreignBuckets(tenant, false, role)) {
                    assertRefused(tenant, role, new ObjectLocation(bucket, tenant + "/" + role.segment + "/documents/x"), "BUCKET_NOT_TENANTS");
                }
                String own = "autoreliance-" + role.segment + "-dev";
                for (String key : foreignKeys(tenant, role)) {
                    assertRefused(tenant, role, new ObjectLocation(own, key), "KEY_NOT_TENANTS");
                }
            }
        }
    }
    @Test
    void theDedicatedLayoutRefusesTheSameWayWithTheSameCode() {
        for (BucketRole role : BucketRole.values()) {
            for (String bucket : foreignBuckets(C, true, role)) {
                assertRefused(C, role, new ObjectLocation(bucket, C + "/" + role.segment + "/documents/x"), "BUCKET_NOT_TENANTS");
            }
            String own = "autoreliance-" + role.segment + "-dev-" + C;
            for (String key : foreignKeys(C, role)) {
                assertRefused(C, role, new ObjectLocation(own, key), "KEY_NOT_TENANTS");
            }
        }
    }
    @Test
    void anotherTenantsObjectInTheSharedBucketIsRefused() {
        // Tenant B asking for tenant A's object: the bucket is right for B (shared), the key is A's.
        ObjectLocation ofA = adapter.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), SHA));
        assertRefused(B, BucketRole.RAW, ofA, "KEY_NOT_TENANTS");
        assertThatThrownBy(() -> adapter.locate(B, BucketRole.RAW, ofA.key())).isInstanceOf(StorageException.Refused.class);
    }
    @Test
    void aNullLocationIsRefused() {
        assertRefused(A, BucketRole.RAW, null, "BUCKET_NOT_TENANTS");
    }
    @Test
    void anUnknownTenantIsRefusedWithoutAStoreRequestForEveryOperation() {
        ObjectLocation location = new ObjectLocation("autoreliance-raw-dev", UNKNOWN + "/raw/documents/x");
        assertRefused(UNKNOWN, BucketRole.RAW, location, "LAYOUT_UNKNOWN_TENANT");
        assertThatThrownBy(() -> adapter.listOlderThan(UNKNOWN, BucketRole.RAW, Instant.now())).isInstanceOf(StorageException.Refused.class)
                .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo("LAYOUT_UNKNOWN_TENANT"));
        assertThatThrownBy(() -> adapter.locate(UNKNOWN, BucketRole.RAW, location.key())).isInstanceOf(StorageException.Refused.class);
        assertThat(requests.get()).isZero();
        assertThat(credentialReads.get()).isZero();
    }
    @Test
    void locateResolvesTheBucketFromTheLayoutForBothLayouts() {
        UUID doc = UUID.fromString("11111111-2222-4333-8444-555555555555");
        assertThat(adapter.locate(A, BucketRole.RAW, ObjectKeys.raw(A, doc, SHA)).uri())
                .isEqualTo("s3://autoreliance-raw-dev/" + A + "/raw/documents/" + doc + "/" + SHA + ".pdf");
        assertThat(adapter.locate(C, BucketRole.TEXT, ObjectKeys.text(C, doc, SHA)).uri())
                .isEqualTo("s3://autoreliance-text-dev-" + C + "/" + C + "/text/documents/" + doc + "/" + SHA + ".txt");
        assertThatThrownBy(() -> adapter.locate(A, BucketRole.TEXT, ObjectKeys.raw(A, doc, SHA))).isInstanceOf(StorageException.Refused.class);
        assertThatThrownBy(() -> ObjectKeys.raw(A, doc, "AB".repeat(32))).isInstanceOf(IllegalArgumentException.class);
        assertThat(requests.get()).isZero();
    }
    @Test
    void aPutWhoseFileDoesNotHashToTheDeclaredSha256SendsNothing() {
        ObjectLocation location = adapter.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), SHA));
        assertThatThrownBy(() -> adapter.put(A, BucketRole.RAW, location, file, SHA)).isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(requests.get()).isZero();
        assertThat(credentialReads.get()).isZero();
    }
    @Test
    void aCredentialNeverAppearsInItsStringForm() {
        assertThat(new StorageCredentials("FICTIONAL-KEY", "FICTIONAL-SECRET").toString()).doesNotContain("FICTIONAL");
    }
}
