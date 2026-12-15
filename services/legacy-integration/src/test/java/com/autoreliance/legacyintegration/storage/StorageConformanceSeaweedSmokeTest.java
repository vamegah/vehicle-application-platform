package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.legacyintegration.storage.conformance.Backend;
import com.autoreliance.legacyintegration.storage.conformance.Backend.Layout;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults.Status;
import com.autoreliance.legacyintegration.storage.conformance.DigestGate;
import com.autoreliance.legacyintegration.storage.conformance.StoreChecks;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.s3.S3Client;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
/**
 * SMOKE TEST (task 7.9c, ADR-019, ADR-020): the shared-layout store-level cross-tenant check, which is not applicable on Garage, run for
 * real against a SeaweedFS GenericContainer (the digest-pinned image of DEPENDENCIES.lock.md; a CI test container, not run in dev) whose
 * S3 identities are scoped per tenant and role to key prefixes ({@code Read:<bucket>/<tenantId>/<role>/*}). It is NOT the authoritative
 * proof of prefix-scoped isolation (SeaweedFS prefix-scoped IAM has known bugs, for example seaweedfs issue 9788); the authoritative runs
 * are against AWS S3 and Ceph RGW before production, and a green run here is never release evidence. When the ledger digest cannot be
 * verified (no digest, pull failure, or a pulled digest that differs) every check is BLOCKED, never passed. Outcomes go to
 * {@code target/storage-conformance/java-seaweedfs-smoke.json} with the smoke-test evidence label. Tenant IDs and contents are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class StorageConformanceSeaweedSmokeTest {
    static final Backend BACKEND = Backend.SEAWEEDFS;
    static final String ENV = "ci";
    static final String RAW = "autoreliance-raw-ci";
    static final String TEXT = "autoreliance-text-ci";
    final ConformanceResults results = new ConformanceResults("java-seaweedfs-smoke", ConformanceResults.SMOKE_TEST);
    final UUID a = UUID.randomUUID();
    final UUID b = UUID.randomUUID();
    final Map<String, StorageCredentials> keys = new LinkedHashMap<>();
    GenericContainer<?> seaweed;
    StorageSettings settings;
    String blocked;
    @TempDir
    Path dir;
    static String hex(int bytes) {
        byte[] x = new byte[bytes];
        new SecureRandom().nextBytes(x);
        return HexFormat.of().formatHex(x);
    }
    /** The S3 identities: per tenant and role, scoped to the tenant's prefix; an admin to create the buckets; an over-broad fixture. */
    String identities() {
        Map<String, List<String>> actions = new LinkedHashMap<>();
        actions.put("admin", List.of("Admin", "Read", "Write", "List", "Tagging"));
        for (UUID t : List.of(a, b)) {
            actions.put("legacy-integration-" + t, List.of("Read:" + RAW + "/" + t + "/raw/*", "Write:" + RAW + "/" + t + "/raw/*",
                    "Read:" + TEXT + "/" + t + "/text/*", "Write:" + TEXT + "/" + t + "/text/*"));
            actions.put("data-readiness-" + t, List.of("Read:" + TEXT + "/" + t + "/text/*"));
        }
        actions.put("tenant-b-over-broad", List.of("Read:" + TEXT, "Read:" + RAW));
        JsonMapper json = JsonMapper.builder().build();
        ObjectNode root = json.createObjectNode();
        ArrayNode ids = root.putArray("identities");
        actions.forEach((name, list) -> {
            StorageCredentials c = new StorageCredentials("AK" + hex(10), hex(20));
            keys.put(name, c);
            ObjectNode id = ids.addObject();
            id.put("name", name);
            id.putArray("credentials").addObject().put("accessKey", c.accessKeyId()).put("secretKey", c.secretAccessKey());
            ArrayNode acts = id.putArray("actions");
            list.forEach(acts::add);
        });
        return root.toPrettyString();
    }
    @BeforeAll
    void start() throws Exception {
        String reference = DigestGate.ledgerReference().orElse(null);
        try {
            blocked = reference == null ? "the ledger has no digest-pinned SeaweedFS row" : DigestGate.verify(reference, DigestGate.pullAndInspect(reference));
        } catch (Exception e) {
            blocked = "the pinned image could not be pulled (" + e.getClass().getSimpleName() + ")";
        }
        if (blocked != null) {
            return;
        }
        seaweed = new GenericContainer<>(DockerImageName.parse(reference)).withCopyToContainer(Transferable.of(identities()), "/cfg/s3.json")
                .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333", "-s3.config=/cfg/s3.json", "-master.volumeSizeLimitMB=64", "-volume.max=8")
                .withExposedPorts(8333).waitingFor(Wait.forListeningPort());
        seaweed.start();
        settings = new StorageSettings(URI.create("http://" + seaweed.getHost() + ":" + seaweed.getMappedPort(8333)), "us-east-1", true);
        try (S3Client admin = StoreChecks.raw(settings, keys.get("admin"))) {
            long deadline = System.nanoTime() + 90_000_000_000L;
            while (true) {
                try {
                    admin.createBucket(r -> r.bucket(RAW));
                    admin.createBucket(r -> r.bucket(TEXT));
                    break;
                } catch (RuntimeException e) {
                    if (System.nanoTime() > deadline) {
                        throw e;
                    }
                    Thread.sleep(1000);
                }
            }
        }
    }
    @AfterAll
    void stop() {
        Path file = results.write(Path.of("target", "storage-conformance"));
        try {
            if (results.anyBlocked()) {
                // Every check is BLOCKED; the CI report turns this into a BLOCKED (failed) job, never a green one.
                assertThat(results.statuses()).as("%s", file).allSatisfy((check, status) -> assertThat(status).isEqualTo(Status.BLOCKED));
                return;
            }
            Map<String, Status> expected = new TreeMap<>();
            for (String check : List.of("adapter_round_trip[shared]", "store_cross_tenant[shared]", "store_raw_bucket_denial[shared]",
                    "negative_fixture_over_broad_tenant_grant", "capability_flag")) {
                expected.put(check, Status.PASSED);
            }
            assertThat(new TreeMap<>(results.statuses())).as("every check's outcome (%s)", file).isEqualTo(expected);
        } finally {
            if (seaweed != null) {
                seaweed.stop();
            }
        }
    }
    void gate(String check) {
        if (blocked != null) {
            results.blocked(check, blocked);
        }
    }
    S3StorageProvider adapter() {
        LayoutResolver layouts = new LayoutResolver(ENV, List.of(a, b), t -> null, Clock.systemUTC());
        return new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, settings, layouts, t -> keys.get("legacy-integration-" + t));
    }
    record Stored(ObjectLocation location, byte[] bytes, String sha) {
    }
    Stored put(S3StorageProvider adapter, UUID tenant, BucketRole role) throws Exception {
        byte[] bytes = ("FICTIONAL " + role + " of " + tenant + " " + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        UUID doc = UUID.randomUUID();
        ObjectLocation location = adapter.locate(tenant, role, role == BucketRole.RAW ? ObjectKeys.raw(tenant, doc, sha) : ObjectKeys.text(tenant, doc, sha));
        adapter.put(tenant, role, location, Files.write(dir.resolve(UUID.randomUUID() + ".in"), bytes), sha);
        return new Stored(location, bytes, sha);
    }
    @Test
    void adapterRoundTripOnSeaweedfs() throws Exception {
        gate("adapter_round_trip[shared]");
        // The same adapter class and code path as on Garage; only the backend settings and the tenant's credential differ.
        try (S3StorageProvider adapter = adapter()) {
            for (BucketRole role : BucketRole.values()) {
                Stored o = put(adapter, a, role);
                assertThat(adapter.head(a, role, o.location())).hasValueSatisfying(i -> assertThat(i.sha256()).isEqualTo(o.sha()));
                Path out = dir.resolve(UUID.randomUUID() + ".out");
                adapter.get(a, role, o.location(), out, o.sha());
                assertThat(Files.readAllBytes(out)).isEqualTo(o.bytes());
                adapter.delete(a, role, o.location());
                assertThat(adapter.head(a, role, o.location())).isEmpty();
            }
        }
        results.passed("adapter_round_trip[shared]");
    }
    @Test
    void storeCrossTenantSmoke() throws Exception {
        gate("store_cross_tenant[shared]");
        assertThat(BACKEND.storeCrossTenantApplies(Layout.SHARED)).isTrue();
        try (S3StorageProvider adapter = adapter(); S3Client liB = StoreChecks.raw(settings, keys.get("legacy-integration-" + b));
                S3Client drB = StoreChecks.raw(settings, keys.get("data-readiness-" + b))) {
            Stored text = put(adapter, a, BucketRole.TEXT);
            Stored raw = put(adapter, a, BucketRole.RAW);
            // Tenant B's credentials, bypassing the adapter, against tenant A's objects in the shared buckets: the store refuses.
            assertThat(StoreChecks.crossTenantRead(liB, TEXT, text.location().key())).isEmpty();
            assertThat(StoreChecks.crossTenantRead(liB, RAW, raw.location().key())).isEmpty();
            assertThat(StoreChecks.crossTenantRead(drB, TEXT, text.location().key())).isEmpty();
        }
        results.passed("store_cross_tenant[shared]");
    }
    @Test
    void storeRawBucketDenialSmoke() throws Exception {
        gate("store_raw_bucket_denial[shared]");
        try (S3StorageProvider adapter = adapter(); S3Client drA = StoreChecks.raw(settings, keys.get("data-readiness-" + a))) {
            Stored raw = put(adapter, a, BucketRole.RAW);
            assertThat(StoreChecks.rawBucketDenial(drA, RAW, raw.location().key(), TEXT, a + "/text/documents/probe.txt")).isEmpty();
        }
        results.passed("store_raw_bucket_denial[shared]");
    }
    @Test
    void negativeFixtureOverBroadTenantGrant() throws Exception {
        gate("negative_fixture_over_broad_tenant_grant");
        try (S3StorageProvider adapter = adapter(); S3Client wide = StoreChecks.raw(settings, keys.get("tenant-b-over-broad"))) {
            Stored text = put(adapter, a, BucketRole.TEXT);
            assertThat(StoreChecks.crossTenantRead(wide, TEXT, text.location().key()))
                    .as("a tenant key granted the whole text bucket must fail the cross-tenant check on a prefix-capable backend").isNotEmpty();
        }
        results.passed("negative_fixture_over_broad_tenant_grant");
    }
    @Test
    void capabilityFlag() {
        gate("capability_flag");
        assertThat(Backend.SEAWEEDFS.prefixPolicies()).isTrue();
        results.passed("capability_flag");
    }
}
