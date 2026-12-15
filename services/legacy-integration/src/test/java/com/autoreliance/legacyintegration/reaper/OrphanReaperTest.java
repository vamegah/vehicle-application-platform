package com.autoreliance.legacyintegration.reaper;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.ObjectInfo;
import com.autoreliance.legacyintegration.storage.ObjectKeys;
import com.autoreliance.legacyintegration.storage.ObjectLocation;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageException;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageSecrets;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.scheduling.annotation.Scheduled;
import org.testcontainers.junit.jupiter.Testcontainers;
/**
 * Task 7.8 tests of the orphaned-object reaper against Garage and PostgreSQL (Testcontainers, images from platform/docker-compose.yml)
 * through the real S3 adapter, with an injectable clock: an unreferenced object older than the grace period is deleted and a younger one
 * kept; referenced PDF and text objects of any age are kept; a commit between the list and the delete keeps its object; a simulated crash
 * between upload and commit leaves the object until the grace period; a failing delete does not stop the run; another tenant's old object
 * in the shared bucket is never touched; a dedicated tenant's buckets are reaped; PT1H and the default PT24H; the schedule; the counters.
 * Each test uses fresh tenant IDs. All contents are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class OrphanReaperTest {
    static final String ENV = "ci";
    static GarageTestStore garage;
    static StorageCredentials credentials;
    static HikariDataSource contextDs;
    @TempDir
    Path dir;
    @BeforeAll
    static void start() throws Exception {
        garage = GarageTestStore.start();
        credentials = garage.createKey("legacy-integration-reaper");
        garage.bucketsFor("legacy-integration-reaper", "autoreliance-raw-ci", "autoreliance-text-ci");
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        contextDs = new HikariDataSource();
        contextDs.setJdbcUrl(pg.jdbcUrl());
        contextDs.setUsername(LegacyIntegrationPersistence.SCHEMA);
        contextDs.setPassword(pg.credentialFor(LegacyIntegrationPersistence.SCHEMA));
        contextDs.setSchema(LegacyIntegrationPersistence.SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(contextDs).migrate();
    }
    @AfterAll
    static void stop() {
        if (contextDs != null) {
            contextDs.close();
        }
        if (garage != null) {
            garage.close();
        }
    }
    static StorageProvider adapter(List<UUID> tenants, UUID dedicated) {
        StorageSecrets secrets = new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return garage.settings();
            }
            @Override
            public StorageCredentials credential(UUID tenantId) {
                return credentials;
            }
            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return tenantId.equals(dedicated) ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason",
                        "retention-profile", "storage.layout.approval-ref", "DEC-2026-12-01-fictional-40", "storage.layout.approved-at", "2026-12-01"), 1) : null;
            }
        };
        return StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, tenants, secrets, (t, r, x) -> false, (l, c, m) -> { }, Clock.systemUTC()).provider();
    }
    static Clock at(Duration fromNow) {
        return Clock.fixed(Instant.now().plus(fromNow), ZoneOffset.UTC);
    }
    static String sha(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
    /** Uploads an object (no metadata row) and returns its location. */
    ObjectLocation upload(StorageProvider storage, UUID tenant, BucketRole role, UUID documentId) throws Exception {
        byte[] bytes = ("FICTIONAL " + role + " object " + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        String sha = sha(bytes);
        Path file = Files.write(dir.resolve(UUID.randomUUID() + ".bin"), bytes);
        String key = role == BucketRole.RAW ? ObjectKeys.raw(tenant, documentId, sha) : ObjectKeys.text(tenant, documentId, sha);
        ObjectLocation location = storage.locate(tenant, role, key);
        storage.put(tenant, role, location, file, sha);
        return location;
    }
    static String shaOf(ObjectLocation location) {
        String name = location.key().substring(location.key().lastIndexOf('/') + 1);
        return name.substring(0, 64);
    }
    /** Commits the document row for a raw object. */
    static void commitDocument(UUID tenant, UUID documentId, ObjectLocation raw) throws Exception {
        new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO legacy_integration.document (tenant_id, document_id, content_sha256, object_bucket, "
                    + "object_key, content_type, size_bytes, source_system, source_document_key, discovered_at) VALUES (?, ?, ?, ?, ?, 'application/pdf', "
                    + "10, 'fictional-dms', ?, ?)")) {
                ps.setObject(1, tenant);
                ps.setObject(2, documentId);
                ps.setString(3, shaOf(raw));
                ps.setString(4, raw.bucket());
                ps.setString(5, raw.key());
                ps.setString(6, "FICTIONAL/" + documentId + ".pdf");
                ps.setTimestamp(7, Timestamp.from(Instant.now()));
                return ps.executeUpdate();
            }
        });
    }
    /** Commits the extraction row that references a text object of the document. */
    static void commitText(UUID tenant, UUID documentId, ObjectLocation raw, ObjectLocation text) throws Exception {
        new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO legacy_integration.document_extraction (id, tenant_id, document_id, content_sha256, "
                    + "status, text_sha256, text_size_bytes, text_object_bucket, text_object_key) VALUES (?, ?, ?, ?, 'queued', ?, 70000, ?, ?)")) {
                ps.setObject(1, UUID.randomUUID());
                ps.setObject(2, tenant);
                ps.setObject(3, documentId);
                ps.setString(4, shaOf(raw));
                ps.setString(5, shaOf(text));
                ps.setString(6, text.bucket());
                ps.setString(7, text.key());
                return ps.executeUpdate();
            }
        });
    }
    static boolean exists(StorageProvider storage, UUID tenant, BucketRole role, ObjectLocation location) {
        return storage.head(tenant, role, location).isPresent();
    }
    OrphanReaper reaper(StorageProvider storage, List<UUID> tenants, Duration grace, Clock clock, SimpleMeterRegistry metrics) {
        return new OrphanReaper(contextDs, storage, tenants, grace, clock, metrics);
    }
    /** Delegates to the real adapter; hooks run after a listing and before a delete. */
    static final class Hooked implements StorageProvider {
        final StorageProvider delegate;
        volatile Consumer<List<ObjectInfo>> afterList = l -> { };
        final Set<String> failDelete = ConcurrentHashMap.newKeySet();
        Hooked(StorageProvider delegate) {
            this.delegate = delegate;
        }
        @Override
        public ObjectLocation locate(UUID t, BucketRole r, String k) {
            return delegate.locate(t, r, k);
        }
        @Override
        public ObjectInfo put(UUID t, BucketRole r, ObjectLocation l, Path f, String s) {
            return delegate.put(t, r, l, f, s);
        }
        @Override
        public ObjectInfo get(UUID t, BucketRole r, ObjectLocation l, Path target, String s) {
            return delegate.get(t, r, l, target, s);
        }
        @Override
        public Optional<ObjectInfo> head(UUID t, BucketRole r, ObjectLocation l) {
            return delegate.head(t, r, l);
        }
        @Override
        public void delete(UUID t, BucketRole r, ObjectLocation l) {
            if (failDelete.contains(l.key())) {
                throw new StorageException.Unavailable("simulated delete failure");
            }
            delegate.delete(t, r, l);
        }
        @Override
        public List<ObjectInfo> listOlderThan(UUID t, BucketRole r, Instant cutoff) {
            List<ObjectInfo> listed = delegate.listOlderThan(t, r, cutoff);
            afterList.accept(listed);
            return listed;
        }
    }
    @Test
    void unreferencedOldObjectsAreDeletedWhileYoungAndReferencedOnesOfAnyAgeAreKept() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        UUID kept = UUID.randomUUID();
        ObjectLocation referencedRaw = upload(storage, tenant, BucketRole.RAW, kept);
        ObjectLocation referencedText = upload(storage, tenant, BucketRole.TEXT, kept);
        commitDocument(tenant, kept, referencedRaw);
        commitText(tenant, kept, referencedRaw, referencedText);
        UUID orphan = UUID.randomUUID();
        ObjectLocation orphanRaw = upload(storage, tenant, BucketRole.RAW, orphan);
        ObjectLocation orphanText = upload(storage, tenant, BucketRole.TEXT, orphan);
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        // Younger than the grace period: nothing is deleted.
        assertThat(reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ZERO), metrics).run()).isEqualTo(new OrphanReaper.Run(0, 0, 0, 0));
        assertThat(exists(storage, tenant, BucketRole.RAW, orphanRaw)).isTrue();
        // 25 hours later: the two orphans go, the referenced PDF and text stay.
        OrphanReaper.Run run = reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ofHours(25)), metrics).run();
        assertThat(run).isEqualTo(new OrphanReaper.Run(1, 1, 2, 0));
        assertThat(exists(storage, tenant, BucketRole.RAW, orphanRaw)).isFalse();
        assertThat(exists(storage, tenant, BucketRole.TEXT, orphanText)).isFalse();
        assertThat(exists(storage, tenant, BucketRole.RAW, referencedRaw)).isTrue();
        assertThat(exists(storage, tenant, BucketRole.TEXT, referencedText)).isTrue();
        // A year later the referenced objects are still kept.
        assertThat(reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ofDays(365)), metrics).run().referenced()).isEqualTo(2);
        assertThat(metrics.get(OrphanReaper.DELETED_METRIC).tag("role", "raw").counter().count()).isEqualTo(1.0);
        assertThat(metrics.get(OrphanReaper.DELETED_METRIC).tag("role", "text").counter().count()).isEqualTo(1.0);
        assertThat(metrics.get(OrphanReaper.FAILED_METRIC).counter().count()).isZero();
    }
    @Test
    void aCommitBetweenTheListAndTheDeleteKeepsItsObject() throws Exception {
        UUID tenant = UUID.randomUUID();
        Hooked storage = new Hooked(adapter(List.of(tenant), null));
        UUID racing = UUID.randomUUID();
        ObjectLocation raw = upload(storage, tenant, BucketRole.RAW, racing);
        storage.afterList = listed -> {
            if (listed.stream().anyMatch(o -> o.location().equals(raw))) {
                try {
                    commitDocument(tenant, racing, raw);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        };
        OrphanReaper.Run run = reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ofHours(25)), new SimpleMeterRegistry()).run();
        assertThat(run.deletedRaw()).isZero();
        assertThat(run.referenced()).isEqualTo(1);
        assertThat(exists(storage, tenant, BucketRole.RAW, raw)).isTrue();
    }
    @Test
    void aCrashBetweenUploadAndCommitLeavesTheObjectOnlyUntilTheGracePeriod() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        // The upload succeeded and the process died before the metadata commit: there is an object and no row.
        ObjectLocation raw = upload(storage, tenant, BucketRole.RAW, UUID.randomUUID());
        assertThat(reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ofHours(23)), new SimpleMeterRegistry()).run().deletedRaw()).isZero();
        assertThat(exists(storage, tenant, BucketRole.RAW, raw)).isTrue();
        assertThat(reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ofHours(25)), new SimpleMeterRegistry()).run().deletedRaw()).isEqualTo(1);
        assertThat(exists(storage, tenant, BucketRole.RAW, raw)).isFalse();
    }
    @Test
    void aFailingDeleteIsCountedAndDoesNotStopTheRun() throws Exception {
        UUID tenant = UUID.randomUUID();
        Hooked storage = new Hooked(adapter(List.of(tenant), null));
        ObjectLocation stuck = upload(storage, tenant, BucketRole.RAW, UUID.randomUUID());
        ObjectLocation other = upload(storage, tenant, BucketRole.RAW, UUID.randomUUID());
        ObjectLocation text = upload(storage, tenant, BucketRole.TEXT, UUID.randomUUID());
        storage.failDelete.add(stuck.key());
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        OrphanReaper.Run run = reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ofHours(25)), metrics).run();
        assertThat(run).isEqualTo(new OrphanReaper.Run(1, 1, 0, 1));
        assertThat(exists(storage, tenant, BucketRole.RAW, stuck)).isTrue();
        assertThat(exists(storage, tenant, BucketRole.RAW, other)).isFalse();
        assertThat(exists(storage, tenant, BucketRole.TEXT, text)).isFalse();
        assertThat(metrics.get(OrphanReaper.FAILED_METRIC).counter().count()).isEqualTo(1.0);
    }
    @Test
    void anotherTenantsOldObjectInTheSharedBucketIsNeverTouched() throws Exception {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(a, b), null);
        ObjectLocation ofB = upload(storage, b, BucketRole.RAW, UUID.randomUUID());
        ObjectLocation ofA = upload(storage, a, BucketRole.RAW, UUID.randomUUID());
        assertThat(ofA.bucket()).isEqualTo(ofB.bucket());
        OrphanReaper.Run run = reaper(storage, List.of(a), Duration.ofHours(24), at(Duration.ofHours(25)), new SimpleMeterRegistry()).run();
        assertThat(run.deletedRaw()).isEqualTo(1);
        assertThat(exists(storage, a, BucketRole.RAW, ofA)).isFalse();
        assertThat(exists(storage, b, BucketRole.RAW, ofB)).as("tenant B's object, outside tenant A's prefix").isTrue();
    }
    @Test
    void aDedicatedTenantsBucketsAreReapedThroughTheSameResolver() throws Exception {
        UUID shared = UUID.randomUUID();
        UUID dedicated = UUID.randomUUID();
        garage.bucketsFor("legacy-integration-reaper", "autoreliance-raw-ci-" + dedicated, "autoreliance-text-ci-" + dedicated);
        StorageProvider storage = adapter(List.of(shared, dedicated), dedicated);
        UUID keptDoc = UUID.randomUUID();
        ObjectLocation keptRaw = upload(storage, dedicated, BucketRole.RAW, keptDoc);
        commitDocument(dedicated, keptDoc, keptRaw);
        ObjectLocation orphanRaw = upload(storage, dedicated, BucketRole.RAW, UUID.randomUUID());
        ObjectLocation orphanText = upload(storage, dedicated, BucketRole.TEXT, UUID.randomUUID());
        assertThat(orphanRaw.bucket()).isEqualTo("autoreliance-raw-ci-" + dedicated);
        OrphanReaper.Run run = reaper(storage, List.of(shared, dedicated), Duration.ofHours(24), at(Duration.ofHours(25)), new SimpleMeterRegistry()).run();
        assertThat(run).isEqualTo(new OrphanReaper.Run(1, 1, 1, 0));
        assertThat(exists(storage, dedicated, BucketRole.RAW, keptRaw)).isTrue();
        assertThat(exists(storage, dedicated, BucketRole.RAW, orphanRaw)).isFalse();
        assertThat(exists(storage, dedicated, BucketRole.TEXT, orphanText)).isFalse();
    }
    @Test
    void aCustomGracePeriodOfPT1HTakesEffectAndTheDefaultIsPT24H() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        ObjectLocation raw = upload(storage, tenant, BucketRole.RAW, UUID.randomUUID());
        Clock twoHoursLater = at(Duration.ofHours(2));
        assertThat(reaper(storage, List.of(tenant), Duration.ofHours(24), twoHoursLater, new SimpleMeterRegistry()).run().deletedRaw()).isZero();
        assertThat(reaper(storage, List.of(tenant), Duration.ofHours(1), twoHoursLater, new SimpleMeterRegistry()).run().deletedRaw()).isEqualTo(1);
        assertThat(exists(storage, tenant, BucketRole.RAW, raw)).isFalse();
        assertThatThrownBy(() -> reaper(storage, List.of(tenant), Duration.ZERO, twoHoursLater, new SimpleMeterRegistry()))
                .isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void aTenantTheAdapterRefusesIsSkippedAndTheOthersAreReaped() throws Exception {
        UUID served = UUID.randomUUID();
        UUID unknown = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(served), null);
        ObjectLocation raw = upload(storage, served, BucketRole.RAW, UUID.randomUUID());
        OrphanReaper.Run run = reaper(storage, List.of(unknown, served), Duration.ofHours(24), at(Duration.ofHours(25)), new SimpleMeterRegistry()).run();
        assertThat(run.deletedRaw()).isEqualTo(1);
        assertThat(run.failures()).isZero();
        assertThat(exists(storage, served, BucketRole.RAW, raw)).isFalse();
    }
    @Test
    void theJobRunsOncePerTickWithAFixedDelayOnTheSchedulerThread() throws Exception {
        Scheduled scheduled = ReaperConfig.ReaperJob.class.getMethod("tick").getAnnotation(Scheduled.class);
        assertThat(scheduled.fixedDelayString()).isEqualTo("${storage.reaper.fixed-delay:PT1H}");
        assertThat(scheduled.initialDelayString()).isEqualTo("${storage.reaper.initial-delay:PT10M}");
        assertThat(scheduled.fixedRateString()).isEmpty();
        assertThat(scheduled.cron()).isEmpty();
        // One tick is one run: the job deletes the old orphan of a served tenant on its first tick and finds nothing on the next.
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        ObjectLocation raw = upload(storage, tenant, BucketRole.RAW, UUID.randomUUID());
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        ReaperConfig.ReaperJob job = new ReaperConfig.ReaperJob(reaper(storage, List.of(tenant), Duration.ofHours(24), at(Duration.ofHours(25)), metrics));
        job.tick();
        assertThat(exists(storage, tenant, BucketRole.RAW, raw)).isFalse();
        job.tick();
        assertThat(metrics.get(OrphanReaper.DELETED_METRIC).tag("role", "raw").counter().count()).isEqualTo(1.0);
    }
}
