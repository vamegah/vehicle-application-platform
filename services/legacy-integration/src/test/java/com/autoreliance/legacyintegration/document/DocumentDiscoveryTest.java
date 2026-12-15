package com.autoreliance.legacyintegration.document;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.events.EventIds;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.ObjectInfo;
import com.autoreliance.legacyintegration.storage.ObjectLocation;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageException;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageSecrets;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.testcontainers.junit.jupiter.Testcontainers;
/**
 * Task 7.5a tests against Garage and PostgreSQL (Testcontainers, images from platform/docker-compose.yml) through the real S3 adapter:
 * a discovered PDF is stored at the raw location its tenant's layout resolves to (shared and dedicated) with bytes that hash to
 * {@code contentSha256}, then its {@code document} row and a {@code queued} extraction job are committed; rediscovery stores nothing again;
 * revised bytes give a new content version; a failed upload commits nothing; a failed commit leaves the object and no row; a full queue
 * pauses discovery without dropping or duplicating documents; tenants see only their own rows and prefixes. Each test uses fresh tenant IDs.
 * All documents are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class DocumentDiscoveryTest {
    static final String ENV = "ci";
    static final String SOURCE_SYSTEM = "fictional-dms";
    static GarageTestStore garage;
    static StorageCredentials credentials;
    static HikariDataSource contextDs;
    @TempDir
    Path root;
    @TempDir
    Path out;
    @BeforeAll
    static void start() throws Exception {
        garage = GarageTestStore.start();
        credentials = garage.createKey("legacy-integration-discovery");
        garage.bucketsFor("legacy-integration-discovery", "autoreliance-raw-ci", "autoreliance-text-ci");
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
    /** The real adapter for {@code tenants}, {@code dedicated} among them using its dedicated bucket pair. */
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
                        "physical-isolation", "storage.layout.approval-ref", "DEC-2026-12-01-fictional-20", "storage.layout.approved-at", "2026-12-01"), 1) : null;
            }
        };
        return StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, tenants, secrets, (t, r, x) -> false, (l, c, m) -> { }, Clock.systemUTC()).provider();
    }
    /** Counts puts and fails them on request; everything else goes to the real adapter. */
    static final class Recording implements StorageProvider {
        final StorageProvider delegate;
        final AtomicInteger puts = new AtomicInteger();
        final AtomicBoolean failPut = new AtomicBoolean();
        Recording(StorageProvider delegate) {
            this.delegate = delegate;
        }
        @Override
        public ObjectLocation locate(UUID tenantId, BucketRole role, String key) {
            return delegate.locate(tenantId, role, key);
        }
        @Override
        public ObjectInfo put(UUID tenantId, BucketRole role, ObjectLocation location, Path file, String sha256) {
            puts.incrementAndGet();
            if (failPut.get()) {
                throw new StorageException.Unavailable("simulated outage");
            }
            return delegate.put(tenantId, role, location, file, sha256);
        }
        @Override
        public ObjectInfo get(UUID tenantId, BucketRole role, ObjectLocation location, Path target, String expectedSha256) {
            return delegate.get(tenantId, role, location, target, expectedSha256);
        }
        @Override
        public Optional<ObjectInfo> head(UUID tenantId, BucketRole role, ObjectLocation location) {
            return delegate.head(tenantId, role, location);
        }
        @Override
        public void delete(UUID tenantId, BucketRole role, ObjectLocation location) {
            delegate.delete(tenantId, role, location);
        }
        @Override
        public List<ObjectInfo> listOlderThan(UUID tenantId, BucketRole role, Instant cutoff) {
            return delegate.listOlderThan(tenantId, role, cutoff);
        }
    }
    /** A data source whose extraction-row insert fails while {@code failCommit} is set, so the whole metadata transaction rolls back. */
    static DataSource failing(AtomicBoolean failCommit) {
        return new DelegatingDataSource(contextDs) {
            @Override
            public Connection getConnection() throws SQLException {
                Connection real = super.getConnection();
                return (Connection) Proxy.newProxyInstance(DocumentDiscoveryTest.class.getClassLoader(), new Class<?>[] {Connection.class}, (p, m, args) -> {
                    if (failCommit.get() && m.getName().equals("prepareStatement") && args[0].toString().contains("INSERT INTO legacy_integration.document_extraction")) {
                        throw new SQLException("simulated database failure");
                    }
                    try {
                        return m.invoke(real, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
            }
        };
    }
    Path pdf(UUID tenant, String key, String content) throws Exception {
        Path file = root.resolve(tenant.toString()).resolve(key);
        Files.createDirectories(file.getParent());
        return Files.writeString(file, "%PDF-1.7 FICTIONAL " + content, StandardCharsets.UTF_8);
    }
    static String sha(Path file) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
    }
    record Row(UUID documentId, String sha256, String bucket, String key, long size, String sourceKey, String status) {
    }
    static List<Row> rows(UUID tenant) throws Exception {
        return new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            List<Row> rows = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT d.document_id, d.content_sha256, d.object_bucket, d.object_key, d.size_bytes, "
                    + "d.source_document_key, e.status FROM legacy_integration.document d LEFT JOIN legacy_integration.document_extraction e "
                    + "USING (tenant_id, document_id, content_sha256) ORDER BY d.source_document_key, d.discovered_at")) {
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rows.add(new Row(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3), rs.getString(4), rs.getLong(5),
                                rs.getString(6), rs.getString(7)));
                    }
                }
            }
            return rows;
        });
    }
    DocumentDiscovery discovery(DataSource ds, StorageProvider storage, List<UUID> tenants, int capacity) {
        return new DocumentDiscovery(ds, storage, new DirectoryDocumentSource(root, SOURCE_SYSTEM), tenants, capacity, Clock.systemUTC());
    }
    @Test
    void aDiscoveredPdfIsUploadedToItsLayoutsRawLocationThenCommittedAndQueued() throws Exception {
        UUID shared = UUID.randomUUID();
        UUID dedicated = UUID.randomUUID();
        garage.bucketsFor("legacy-integration-discovery", "autoreliance-raw-ci-" + dedicated, "autoreliance-text-ci-" + dedicated);
        StorageProvider storage = adapter(List.of(shared, dedicated), dedicated);
        Path a = pdf(shared, "specs/brake-controller.pdf", "brake controller spec");
        Path c = pdf(dedicated, "release/notes.pdf", "release notes");
        DocumentDiscovery.Tick tick = discovery(contextDs, storage, List.of(shared, dedicated), 50).run();
        assertThat(tick).isEqualTo(new DocumentDiscovery.Tick(2, 0, 0, false));
        for (Object[] expected : new Object[][] {{shared, a, "specs/brake-controller.pdf", "autoreliance-raw-ci"},
                {dedicated, c, "release/notes.pdf", "autoreliance-raw-ci-" + dedicated}}) {
            UUID tenant = (UUID) expected[0];
            Path file = (Path) expected[1];
            List<Row> rows = rows(tenant);
            assertThat(rows).hasSize(1);
            Row row = rows.get(0);
            UUID documentId = EventIds.canonicalDocumentId(tenant, SOURCE_SYSTEM, (String) expected[2]);
            assertThat(row.documentId()).isEqualTo(documentId);
            assertThat(row.sha256()).isEqualTo(sha(file));
            assertThat(row.bucket()).isEqualTo(expected[3]);
            assertThat(row.key()).isEqualTo(tenant + "/raw/documents/" + documentId + "/" + sha(file) + ".pdf");
            assertThat(row.size()).isEqualTo(Files.size(file));
            assertThat(row.sourceKey()).isEqualTo(expected[2]);
            assertThat(row.status()).isEqualTo("queued");
            // The stored bytes hash to contentSha256 (the adapter verifies the download against it and the stored metadata).
            Path back = out.resolve(tenant + ".pdf");
            storage.get(tenant, BucketRole.RAW, new ObjectLocation(row.bucket(), row.key()), back, row.sha256());
            assertThat(Files.readAllBytes(back)).isEqualTo(Files.readAllBytes(file));
        }
    }
    @Test
    void rediscoveryStoresNothingAgainAndRevisedBytesGiveANewContentVersion() throws Exception {
        UUID tenant = UUID.randomUUID();
        Recording storage = new Recording(adapter(List.of(tenant), null));
        Path file = pdf(tenant, "doc.pdf", "version one");
        DocumentDiscovery discovery = discovery(contextDs, storage, List.of(tenant), 50);
        assertThat(discovery.run()).isEqualTo(new DocumentDiscovery.Tick(1, 0, 0, false));
        assertThat(discovery.run()).isEqualTo(new DocumentDiscovery.Tick(0, 1, 0, false));
        assertThat(storage.puts.get()).isEqualTo(1);
        assertThat(rows(tenant)).hasSize(1);
        String first = sha(file);
        Files.writeString(file, "%PDF-1.7 FICTIONAL version two", StandardCharsets.UTF_8);
        assertThat(discovery.run()).isEqualTo(new DocumentDiscovery.Tick(1, 0, 0, false));
        List<Row> rows = rows(tenant);
        assertThat(rows).hasSize(2).extracting(Row::documentId).containsOnly(EventIds.canonicalDocumentId(tenant, SOURCE_SYSTEM, "doc.pdf"));
        assertThat(rows).extracting(Row::sha256).containsExactlyInAnyOrder(first, sha(file));
        assertThat(rows).extracting(Row::status).containsOnly("queued");
        assertThat(storage.puts.get()).isEqualTo(2);
    }
    @Test
    void aFailedUploadCommitsNothingAndAFailedCommitLeavesOnlyTheObject() throws Exception {
        UUID tenant = UUID.randomUUID();
        Recording storage = new Recording(adapter(List.of(tenant), null));
        Path file = pdf(tenant, "doc.pdf", "upload then commit");
        storage.failPut.set(true);
        assertThat(discovery(contextDs, storage, List.of(tenant), 50).run()).isEqualTo(new DocumentDiscovery.Tick(0, 0, 1, false));
        assertThat(rows(tenant)).isEmpty();
        storage.failPut.set(false);
        AtomicBoolean failCommit = new AtomicBoolean(true);
        assertThat(discovery(failing(failCommit), storage, List.of(tenant), 50).run()).isEqualTo(new DocumentDiscovery.Tick(0, 0, 1, false));
        assertThat(rows(tenant)).as("the document row rolled back with the failed extraction row").isEmpty();
        UUID documentId = EventIds.canonicalDocumentId(tenant, SOURCE_SYSTEM, "doc.pdf");
        ObjectLocation location = storage.locate(tenant, BucketRole.RAW, tenant + "/raw/documents/" + documentId + "/" + sha(file) + ".pdf");
        assertThat(storage.head(tenant, BucketRole.RAW, location)).as("the object remains for the reaper").isPresent();
        // The next tick commits it (the upload is repeated; the key is content-addressed, so it is the same object).
        failCommit.set(false);
        assertThat(discovery(failing(failCommit), storage, List.of(tenant), 50).run()).isEqualTo(new DocumentDiscovery.Tick(1, 0, 0, false));
        assertThat(rows(tenant)).hasSize(1);
    }
    @Test
    void aFullQueuePausesDiscoveryWithoutDroppingOrDuplicatingDocuments() throws Exception {
        UUID tenant = UUID.randomUUID();
        Recording storage = new Recording(adapter(List.of(tenant), null));
        for (int i = 1; i <= 5; i++) {
            pdf(tenant, "doc-" + i + ".pdf", "queued document " + i);
        }
        DocumentDiscovery discovery = discovery(contextDs, storage, List.of(tenant), 3);
        assertThat(discovery.run()).isEqualTo(new DocumentDiscovery.Tick(3, 0, 0, true));
        assertThat(discovery.run()).isEqualTo(new DocumentDiscovery.Tick(0, 0, 0, true));
        assertThat(rows(tenant)).hasSize(3);
        // Two jobs finish (here: failed); discovery resumes and stores the remaining two.
        new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'failed', failure_reason = 'corrupt' "
                    + "WHERE id IN (SELECT id FROM legacy_integration.document_extraction WHERE tenant_id = ? ORDER BY id LIMIT 2)")) {
                ps.setObject(1, tenant);
                return ps.executeUpdate();
            }
        });
        assertThat(discovery.run()).isEqualTo(new DocumentDiscovery.Tick(2, 3, 0, false));
        assertThat(discovery.run()).isEqualTo(new DocumentDiscovery.Tick(0, 0, 0, true));
        List<Row> rows = rows(tenant);
        assertThat(rows).hasSize(5).extracting(Row::sourceKey).doesNotHaveDuplicates();
        assertThat(storage.puts.get()).isEqualTo(5);
    }
    @Test
    void aTenantSeesOnlyItsOwnRowsAndPrefix() throws Exception {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(a, b), null);
        pdf(a, "a.pdf", "tenant a");
        pdf(b, "b.pdf", "tenant b");
        discovery(contextDs, storage, List.of(a, b), 50).run();
        assertThat(rows(a)).singleElement().satisfies(r -> {
            assertThat(r.sourceKey()).isEqualTo("a.pdf");
            assertThat(r.key()).startsWith(a + "/raw/");
        });
        assertThat(rows(b)).singleElement().satisfies(r -> {
            assertThat(r.sourceKey()).isEqualTo("b.pdf");
            assertThat(r.key()).startsWith(b + "/raw/");
        });
        assertThat(storage.listOlderThan(a, BucketRole.RAW, Instant.now().plusSeconds(5))).singleElement()
                .satisfies(o -> assertThat(o.location().key()).startsWith(a + "/raw/documents/"));
    }
    @Test
    void anEmptyFileIsNotStoredAndDoesNotStopTheTick() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        Files.createDirectories(root.resolve(tenant.toString()));
        Files.write(root.resolve(tenant.toString()).resolve("a-empty.pdf"), new byte[0]);
        pdf(tenant, "b.pdf", "after the empty one");
        assertThat(discovery(contextDs, storage, List.of(tenant), 50).run()).isEqualTo(new DocumentDiscovery.Tick(1, 0, 1, false));
        assertThat(rows(tenant)).extracting(Row::sourceKey).containsExactly("b.pdf");
    }
}
