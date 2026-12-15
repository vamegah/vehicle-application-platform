package com.autoreliance.legacyintegration.provision;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.ObjectKeys;
import com.autoreliance.legacyintegration.storage.ObjectLocation;
import com.autoreliance.legacyintegration.storage.S3StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageException;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Testcontainers;
/**
 * Task 7.12b: {@link GarageStorageAdmin} against the digest-pinned Garage (Testcontainers), through its admin API v2. Buckets and keys are
 * created once and found again on a second call; the grants are exactly the designed ones, checked with real S3 calls through the
 * adapter (legacy-integration reads and writes both dedicated buckets; data-readiness reads the text bucket and is denied writes and
 * everything on raw); two keys with one name fail closed; an unreachable or unauthorized admin API fails without its token in the
 * message. The shared-prefix check of storage-provision ({@link StorageInitializer#hasSharedObject}) sees an object under the tenant's
 * shared prefix and treats a denied listing as none. All tenants and values are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class GarageStorageAdminTest {
    static final UUID T = UUID.fromString("5e1f0c2a-7b3d-4e8f-9a6b-1c2d3e4f5a6b");
    static final String ENV = "ci";
    static final String RAW = "autoreliance-raw-ci-" + T;
    static final String TEXT = "autoreliance-text-ci-" + T;
    static GarageTestStore garage;
    @TempDir
    Path dir;
    @BeforeAll
    static void start() throws Exception {
        garage = GarageTestStore.start();
    }
    @AfterAll
    static void stop() {
        if (garage != null) {
            garage.close();
        }
    }
    GarageStorageAdmin admin() {
        return new GarageStorageAdmin(garage.adminUrl(), garage.adminToken(), Duration.ofSeconds(10));
    }
    S3StorageProvider adapter(StorageCredentials credential) {
        LayoutResolver layouts = new LayoutResolver(ENV, List.of(T), t -> new LayoutResolver.Entry(Map.of("storage.layout", "dedicated",
                "storage.layout.reason", "physical-isolation", "storage.layout.approval-ref", "DEC-2026-12-13-fictional",
                "storage.layout.approved-at", "2026-12-13"), 1), Clock.systemUTC());
        return new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, garage.settings(), layouts, t -> credential);
    }
    @Test
    void bucketsKeysAndGrantsAreCreatedOnceAndAreExactlyTheDesignedOnes() throws Exception {
        GarageStorageAdmin admin = admin();
        assertThat(admin.ensureBucket(RAW)).isTrue();
        assertThat(admin.ensureBucket(TEXT)).isTrue();
        StorageAdmin.Key li = admin.ensureKey("legacy-integration-" + T);
        StorageAdmin.Key dr = admin.ensureKey("data-readiness-" + T);
        assertThat(li.created()).isTrue();
        assertThat(dr.created()).isTrue();
        // Drift: the data-readiness key was granted read, write, and owner on both buckets by hand. grant() narrows it to the design.
        garage.bucketsFor("data-readiness-" + T, RAW, TEXT);
        for (int run = 0; run < 2; run++) {
            admin.grant(RAW, li.accessKeyId(), true, true);
            admin.grant(TEXT, li.accessKeyId(), true, true);
            admin.grant(TEXT, dr.accessKeyId(), true, false);
            admin.grant(RAW, dr.accessKeyId(), false, false);
        }
        // A second run, with a fresh client, finds everything.
        GarageStorageAdmin again = admin();
        assertThat(again.ensureBucket(RAW)).isFalse();
        assertThat(again.ensureBucket(TEXT)).isFalse();
        assertThat(again.ensureKey("legacy-integration-" + T)).isEqualTo(new StorageAdmin.Key(li.accessKeyId(), li.secretAccessKey(), false));
        assertThat(again.ensureKey("data-readiness-" + T)).isEqualTo(new StorageAdmin.Key(dr.accessKeyId(), dr.secretAccessKey(), false));
        assertThat(li.toString()).doesNotContain(li.secretAccessKey()).doesNotContain(li.accessKeyId());
        Thread.sleep(2000); // permission propagation
        StorageCredentials liCred = new StorageCredentials(li.accessKeyId(), li.secretAccessKey());
        StorageCredentials drCred = new StorageCredentials(dr.accessKeyId(), dr.secretAccessKey());
        try (S3StorageProvider writer = adapter(liCred); S3StorageProvider reader = adapter(drCred)) {
            for (BucketRole role : BucketRole.values()) {
                String content = "FICTIONAL " + role + " " + UUID.randomUUID();
                String sha = sha(content);
                Path in = Files.writeString(dir.resolve("in-" + role), content);
                UUID doc = UUID.randomUUID();
                ObjectLocation l = writer.locate(T, role, role == BucketRole.RAW ? ObjectKeys.raw(T, doc, sha) : ObjectKeys.text(T, doc, sha));
                assertThat(l.bucket()).isEqualTo(role == BucketRole.RAW ? RAW : TEXT);
                writer.put(T, role, l, in, sha);
                writer.get(T, role, l, dir.resolve("out-" + role), sha);
                if (role == BucketRole.TEXT) {
                    reader.get(T, role, l, dir.resolve("read-" + role), sha);
                } else {
                    assertThatThrownBy(() -> reader.get(T, role, l, dir.resolve("read-" + role), sha)).isInstanceOf(StorageException.AccessDenied.class);
                }
                assertThatThrownBy(() -> reader.put(T, role, l, in, sha)).isInstanceOf(StorageException.AccessDenied.class);
                assertThatThrownBy(() -> reader.delete(T, role, l)).isInstanceOf(StorageException.AccessDenied.class);
            }
        }
    }
    @Test
    void twoKeysWithOneNameFailClosed() throws Exception {
        garage.createKey("legacy-integration-twin");
        garage.createKey("legacy-integration-twin");
        assertThatThrownBy(() -> admin().ensureKey("legacy-integration-twin")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("more than one key");
    }
    @Test
    void aWrongTokenOrAnUnreachableAdminApiFailsWithoutTheToken() {
        GarageStorageAdmin wrong = new GarageStorageAdmin(garage.adminUrl(), "FICTIONAL-WRONG-TOKEN", Duration.ofSeconds(5));
        assertThatThrownBy(() -> wrong.ensureBucket("autoreliance-raw-ci-x")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("answered 403").satisfies(e -> assertThat(e.getMessage()).doesNotContain("FICTIONAL-WRONG-TOKEN"));
        GarageStorageAdmin down = new GarageStorageAdmin(URI.create("http://127.0.0.1:9"), garage.adminToken(), Duration.ofSeconds(2));
        assertThatThrownBy(() -> down.ensureKey("x")).isInstanceOf(IllegalStateException.class).hasMessageContaining("could not be reached")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain(garage.adminToken()));
    }
    @Test
    void theSharedPrefixCheckSeesAnObjectAndTreatsADeniedListingAsNone() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageCredentials shared = garage.createKey("shared-" + tenant);
        garage.bucketsFor("shared-" + tenant, "autoreliance-raw-ci", "autoreliance-text-ci");
        StorageSettings settings = garage.settings();
        assertThat(StorageInitializer.hasSharedObject(ENV, settings, tenant, shared)).isFalse();
        LayoutResolver layouts = new LayoutResolver(ENV, List.of(tenant), t -> null, Clock.systemUTC());
        try (S3StorageProvider writer = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, settings, layouts, t -> shared)) {
            String content = "FICTIONAL shared " + tenant;
            String sha = sha(content);
            ObjectLocation l = writer.locate(tenant, BucketRole.TEXT, ObjectKeys.text(tenant, UUID.randomUUID(), sha));
            writer.put(tenant, BucketRole.TEXT, l, Files.writeString(dir.resolve("shared"), content), sha);
        }
        assertThat(StorageInitializer.hasSharedObject(ENV, settings, tenant, shared)).isTrue();
        StorageCredentials outsider = garage.createKey("outsider-" + tenant);
        assertThat(StorageInitializer.hasSharedObject(ENV, settings, tenant, outsider)).as("a denied listing counts as none").isFalse();
    }
    static String sha(String s) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }
}
