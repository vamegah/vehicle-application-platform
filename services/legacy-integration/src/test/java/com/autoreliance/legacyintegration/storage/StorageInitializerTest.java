package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storageconfig.JdbcStoredMetadata;
import com.autoreliance.legacyintegration.storageconfig.OutboxLayoutAudit;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
/**
 * Task 7.7b adapter-initialization tests against Garage and PostgreSQL (Testcontainers, images from platform/docker-compose.yml), with a
 * counting fake of the Vault configuration:
 * <ul>
 * <li>the Phase 1 dedicated-bucket restriction: a tenant whose entry is now {@code dedicated} while it has an object under its shared
 * prefix, and separately one with only committed metadata rows naming the shared bucket, is refused with
 * {@code LAYOUT_CHANGE_REQUIRES_MIGRATION} and a message naming ADR-022 and its migration path, gets exactly one contract-valid audit event,
 * and causes zero store requests afterwards; a dedicated tenant with zero stored objects (or with rows only in its dedicated buckets, or
 * whose credential cannot list the shared prefix) and the shared tenants are served;</li>
 * <li>no per-request Vault read: the Vault call counts do not change across N requests, and the cached layout is used after the fake's
 * value changes until the adapter is re-initialized;</li>
 * <li>a log scan: no credential appears in any log line of initialization or requests.</li>
 * </ul>
 * All tenant IDs, buckets, and contents are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class StorageInitializerTest {
    static final String ENV = "ci";
    static final UUID SHARED = UUID.fromString("5a5a5a5a-0000-4000-8000-000000000001");
    static final UUID OBJECT_IN_SHARED = UUID.fromString("5a5a5a5a-0000-4000-8000-000000000002");
    static final UUID ROWS_ONLY = UUID.fromString("5a5a5a5a-0000-4000-8000-000000000003");
    static final UUID EMPTY = UUID.fromString("5a5a5a5a-0000-4000-8000-000000000004");
    static final UUID SCOPED = UUID.fromString("5a5a5a5a-0000-4000-8000-000000000005");
    static final UUID LATER = UUID.fromString("5a5a5a5a-0000-4000-8000-000000000006");
    static final List<UUID> TENANTS = List.of(SHARED, OBJECT_IN_SHARED, ROWS_ONLY, EMPTY, SCOPED, LATER);
    static GarageTestStore garage;
    static StorageCredentials wide;
    static StorageCredentials scoped;
    static HikariDataSource contextDs;
    static ListAppender<ILoggingEvent> logs;
    @TempDir
    Path dir;
    /** The Vault configuration, counting each read; its values can be changed between initializations. */
    static class FakeSecrets implements StorageSecrets {
        final Map<UUID, LayoutResolver.Entry> layouts = new ConcurrentHashMap<>();
        final Map<UUID, StorageCredentials> credentials = new ConcurrentHashMap<>();
        final AtomicInteger settingsReads = new AtomicInteger();
        final AtomicInteger layoutReads = new AtomicInteger();
        final AtomicInteger credentialReads = new AtomicInteger();
        int total() {
            return settingsReads.get() + layoutReads.get() + credentialReads.get();
        }
        @Override
        public StorageSettings settings() {
            settingsReads.incrementAndGet();
            return garage.settings();
        }
        @Override
        public StorageCredentials credential(UUID tenantId) {
            credentialReads.incrementAndGet();
            return credentials.get(tenantId);
        }
        @Override
        public LayoutResolver.Entry layout(UUID tenantId) {
            layoutReads.incrementAndGet();
            return layouts.get(tenantId);
        }
    }
    static LayoutResolver.Entry dedicated(int version) {
        return new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason", "physical-isolation",
                "storage.layout.approval-ref", "DEC-2026-12-08-fictional-7", "storage.layout.approved-at", "2026-12-08"), version);
    }
    static String dedicatedBucket(BucketRole role, UUID tenant) {
        return "autoreliance-" + role.segment + "-" + ENV + "-" + tenant;
    }
    @BeforeAll
    static void start() throws Exception {
        logs = new ListAppender<>();
        logs.start();
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).addAppender(logs);
        garage = GarageTestStore.start();
        wide = garage.createKey("legacy-integration-wide");
        scoped = garage.createKey("legacy-integration-scoped");
        List<String> buckets = new ArrayList<>(List.of("autoreliance-raw-ci", "autoreliance-text-ci"));
        for (UUID t : List.of(OBJECT_IN_SHARED, ROWS_ONLY, EMPTY, LATER)) {
            buckets.add(dedicatedBucket(BucketRole.RAW, t));
            buckets.add(dedicatedBucket(BucketRole.TEXT, t));
        }
        garage.bucketsFor("legacy-integration-wide", buckets.toArray(String[]::new));
        // SCOPED's credential reaches only its own dedicated pair, as a prefix- or bucket-scoped production credential would.
        garage.bucketsFor("legacy-integration-scoped", dedicatedBucket(BucketRole.RAW, SCOPED), dedicatedBucket(BucketRole.TEXT, SCOPED));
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
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).detachAppender(logs);
        if (contextDs != null) {
            contextDs.close();
        }
        if (garage != null) {
            garage.close();
        }
    }
    FakeSecrets secrets() {
        FakeSecrets s = new FakeSecrets();
        for (UUID t : TENANTS) {
            s.credentials.put(t, t.equals(SCOPED) ? scoped : wide);
        }
        for (UUID t : List.of(OBJECT_IN_SHARED, ROWS_ONLY, EMPTY, SCOPED)) {
            s.layouts.put(t, dedicated(2));
        }
        return s;
    }
    static String sha(String content) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content.getBytes(StandardCharsets.UTF_8)));
    }
    static void insertDocument(UUID tenant, String bucket) throws Exception {
        UUID doc = UUID.randomUUID();
        String sha = sha("FICTIONAL " + doc);
        new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO legacy_integration.document (tenant_id, document_id, content_sha256, "
                    + "object_bucket, object_key, content_type, size_bytes, source_system, source_document_key, discovered_at) "
                    + "VALUES (?, ?, ?, ?, ?, 'application/pdf', 10, 'fictional-dms', ?, now())")) {
                ps.setObject(1, tenant);
                ps.setObject(2, doc);
                ps.setString(3, sha);
                ps.setString(4, bucket);
                ps.setString(5, ObjectKeys.raw(tenant, doc, sha));
                ps.setString(6, "FICTIONAL-" + doc);
                return ps.executeUpdate();
            }
        });
    }
    static List<String> auditEvents(UUID tenant) throws Exception {
        return new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            List<String> events = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM legacy_integration.outbox WHERE tenant_id = ? "
                    + "AND event_type = 'audit.event.recorded' AND payload->'payload'->>'action' = 'storage.layout-refused'")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        events.add(rs.getString(1));
                    }
                }
            }
            return events;
        });
    }
    StorageInitializer.Initialized initialize(FakeSecrets secrets, List<String> paths) {
        ExecutionInterceptor recorder = new ExecutionInterceptor() {
            @Override
            public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
                paths.add(context.httpRequest().encodedPath() + "?" + context.httpRequest().rawQueryParameters());
            }
        };
        return StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, TENANTS, secrets, new JdbcStoredMetadata(contextDs), new OutboxLayoutAudit(contextDs, Clock.systemUTC()),
                Clock.systemUTC(), List.of(recorder));
    }
    void roundTrip(StorageProvider provider, UUID tenant, String expectedBucket) throws Exception {
        String content = "FICTIONAL served " + tenant + " " + UUID.randomUUID();
        String sha = sha(content);
        ObjectLocation location = provider.locate(tenant, BucketRole.RAW, ObjectKeys.raw(tenant, UUID.randomUUID(), sha));
        assertThat(location.bucket()).isEqualTo(expectedBucket);
        provider.put(tenant, BucketRole.RAW, location, Files.writeString(dir.resolve("in-" + tenant), content), sha);
        provider.get(tenant, BucketRole.RAW, location, dir.resolve("out-" + tenant), sha);
        assertThat(Files.readString(dir.resolve("out-" + tenant))).isEqualTo(content);
        provider.delete(tenant, BucketRole.RAW, location);
    }
    @Test
    void aDedicatedTenantWithStoredObjectsUnderTheSharedLayoutIsRefusedAuditedOnceAndNeverServedFromTheOldLayout() throws Exception {
        // Stored objects under the shared layout, made while every tenant was shared: an object (OBJECT_IN_SHARED), and separately only a
        // committed metadata row with no object (ROWS_ONLY). EMPTY has a row in its own dedicated bucket only, which is the new layout.
        LayoutResolver allShared = new LayoutResolver(ENV, TENANTS, t -> null, Clock.systemUTC());
        try (S3StorageProvider before = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, garage.settings(), allShared, t -> wide)) {
            String content = "FICTIONAL pdf stored before the layout change";
            ObjectLocation old = before.locate(OBJECT_IN_SHARED, BucketRole.RAW, ObjectKeys.raw(OBJECT_IN_SHARED, UUID.randomUUID(), sha(content)));
            before.put(OBJECT_IN_SHARED, BucketRole.RAW, old, Files.writeString(dir.resolve("old.pdf"), content), sha(content));
        }
        insertDocument(ROWS_ONLY, "autoreliance-raw-ci");
        insertDocument(EMPTY, dedicatedBucket(BucketRole.RAW, EMPTY));
        FakeSecrets secrets = secrets();
        List<String> paths = new CopyOnWriteArrayList<>();
        StorageInitializer.Initialized init = initialize(secrets, paths);
        try (S3StorageProvider provider = init.provider()) {
            assertThat(init.layouts().refused()).containsOnlyKeys(OBJECT_IN_SHARED, ROWS_ONLY);
            paths.clear();
            int vaultReads = secrets.total();
            for (UUID refused : List.of(OBJECT_IN_SHARED, ROWS_ONLY)) {
                ObjectLocation dedicatedLocation = new ObjectLocation(dedicatedBucket(BucketRole.RAW, refused), refused + "/raw/documents/x");
                ObjectLocation sharedLocation = new ObjectLocation("autoreliance-raw-ci", refused + "/raw/documents/x");
                List<Runnable> operations = List.of(
                        () -> provider.locate(refused, BucketRole.RAW, refused + "/raw/documents/x"),
                        () -> provider.put(refused, BucketRole.RAW, dedicatedLocation, dir.resolve("nothing"), "ab".repeat(32)),
                        () -> provider.get(refused, BucketRole.RAW, sharedLocation, dir.resolve("never"), "ab".repeat(32)),
                        () -> provider.head(refused, BucketRole.RAW, dedicatedLocation),
                        () -> provider.head(refused, BucketRole.RAW, sharedLocation),
                        () -> provider.delete(refused, BucketRole.TEXT, new ObjectLocation(dedicatedBucket(BucketRole.TEXT, refused), refused + "/text/x")),
                        () -> provider.listOlderThan(refused, BucketRole.RAW, Instant.now()));
                for (Runnable op : operations) {
                    assertThatThrownBy(op::run).isInstanceOf(StorageException.Refused.class).satisfies(e -> {
                        StorageException s = (StorageException) e;
                        assertThat(s.code()).isEqualTo("LAYOUT_CHANGE_REQUIRES_MIGRATION");
                        assertThat(s.getMessage()).contains("ADR-022", "Phase 2", "dual-write", "verified migration", "flag flip",
                                "nothing falls back to the shared layout");
                    });
                }
                List<String> audits = auditEvents(refused);
                assertThat(audits).as("one audit event per refusal").hasSize(1);
                assertThat(EventValidator.validateInbound(audits.get(0)).status().name()).isEqualTo("VALID");
                assertThat(audits.get(0)).contains("\"result\": \"denied\"", "LAYOUT_CHANGE_REQUIRES_MIGRATION", "ADR-022", "DEC-2026-12-08-fictional-7",
                        "\"resourceId\": \"" + refused + "\"");
            }
            assertThat(paths).as("store requests for refused tenants").isEmpty();
            assertThat(secrets.total()).as("Vault reads for refused tenants").isEqualTo(vaultReads);
            // The other tenants are served: shared, dedicated with no stored objects, and dedicated whose credential cannot list shared.
            roundTrip(provider, SHARED, "autoreliance-raw-ci");
            roundTrip(provider, EMPTY, dedicatedBucket(BucketRole.RAW, EMPTY));
            roundTrip(provider, SCOPED, dedicatedBucket(BucketRole.RAW, SCOPED));
            assertThat(auditEvents(EMPTY)).isEmpty();
            assertThat(auditEvents(SCOPED)).isEmpty();
        }
    }
    @Test
    void theSameInitializationWithZeroStoredObjectsSucceeds() throws Exception {
        FakeSecrets secrets = new FakeSecrets();
        secrets.credentials.put(LATER, wide);
        secrets.layouts.put(LATER, dedicated(1));
        StorageInitializer.Initialized init = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(LATER), secrets, new JdbcStoredMetadata(contextDs),
                new OutboxLayoutAudit(contextDs, Clock.systemUTC()), Clock.systemUTC());
        try (S3StorageProvider provider = init.provider()) {
            assertThat(init.layouts().refused()).isEmpty();
            roundTrip(provider, LATER, dedicatedBucket(BucketRole.RAW, LATER));
            assertThat(auditEvents(LATER)).isEmpty();
        }
    }
    @Test
    void noRequestReadsVaultAndTheCachedLayoutIsUsedUntilReinitialization() throws Exception {
        FakeSecrets secrets = new FakeSecrets();
        UUID tenant = UUID.randomUUID();
        secrets.credentials.put(tenant, wide);
        StorageInitializer.Initialized init = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(tenant), secrets, new JdbcStoredMetadata(contextDs),
                new OutboxLayoutAudit(contextDs, Clock.systemUTC()), Clock.systemUTC());
        assertThat(List.of(secrets.settingsReads.get(), secrets.layoutReads.get(), secrets.credentialReads.get())).containsExactly(1, 1, 1);
        int before = secrets.total();
        // The entry changes in Vault (onboarding sets dedicated); the running adapter keeps the cached shared layout.
        secrets.layouts.put(tenant, dedicated(5));
        try (S3StorageProvider provider = init.provider()) {
            for (int i = 0; i < 25; i++) {
                roundTrip(provider, tenant, "autoreliance-raw-ci");
                provider.listOlderThan(tenant, BucketRole.RAW, Instant.now());
            }
        }
        assertThat(secrets.total()).as("Vault reads across 25 rounds of requests").isEqualTo(before);
        // Re-initialization (restart or rollout) reads the new entry; the tenant has no stored objects left, so it is served dedicated.
        StorageInitializer.Initialized again = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(tenant), secrets, new JdbcStoredMetadata(contextDs),
                new OutboxLayoutAudit(contextDs, Clock.systemUTC()), Clock.systemUTC());
        try (S3StorageProvider provider = again.provider()) {
            assertThat(again.layouts().layout(tenant).bucket(BucketRole.RAW)).isEqualTo(dedicatedBucket(BucketRole.RAW, tenant));
            assertThat(again.layouts().layout(tenant).vaultVersion()).isEqualTo(5);
        }
    }
    @Test
    void anInvalidDedicatedEntryOrMissingSettingsFailInitialization() {
        FakeSecrets secrets = new FakeSecrets();
        secrets.layouts.put(LATER, new LayoutResolver.Entry(Map.of("storage.layout", "dedicated"), 1));
        assertThatThrownBy(() -> StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(LATER), secrets, (t, r, x) -> false, (l, c, m) -> { },
                Clock.systemUTC())).isInstanceOf(IllegalStateException.class).hasMessageContaining("storage.layout.reason");
        StorageSecrets none = new FakeSecrets() {
            @Override
            public StorageSettings settings() {
                return null;
            }
        };
        assertThatThrownBy(() -> StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(LATER), none, (t, r, x) -> false, (l, c, m) -> { }, Clock.systemUTC()))
                .isInstanceOf(IllegalStateException.class);
    }
    @Test
    void noCredentialAppearsInAnyLogLine() throws Exception {
        // Runs in any order with the others (one shared tenant, so it never refuses or audits); it initializes and serves once itself,
        // then scans everything logged so far, including the refusals of the other tests when they ran first.
        FakeSecrets secrets = secrets();
        try (S3StorageProvider provider = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(SHARED), secrets, new JdbcStoredMetadata(contextDs),
                new OutboxLayoutAudit(contextDs, Clock.systemUTC()), Clock.systemUTC()).provider()) {
            roundTrip(provider, SHARED, "autoreliance-raw-ci");
        }
        List<String> lines = logs.list.stream().map(e -> e.getFormattedMessage() + " " + (e.getThrowableProxy() == null ? "" : e.getThrowableProxy().getMessage()))
                .toList();
        assertThat(lines).anyMatch(l -> l.contains("storage: tenant " + SHARED + " layout shared"));
        for (StorageCredentials c : List.of(wide, scoped)) {
            assertThat(lines).noneMatch(l -> l.contains(c.accessKeyId()) || l.contains(c.secretAccessKey()));
        }
    }
}
