package com.autoreliance.legacyintegration.extraction;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.events.EventIds;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.document.DirectoryDocumentSource;
import com.autoreliance.legacyintegration.document.DocumentDiscovery;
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
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.5b tests of the extraction worker against Garage and PostgreSQL (Testcontainers, images from platform/docker-compose.yml), with
 * documents discovered by the real 7.5a discovery and stored through the real S3 adapter. Each test uses fresh tenant IDs. All documents
 * are fictional; the PDFs are generated at test time.
 */
@Testcontainers(disabledWithoutDocker = true)
class ExtractionWorkerTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String ENV = "ci";
    static final String SOURCE_SYSTEM = "fictional-dms";
    static GarageTestStore garage;
    static StorageCredentials credentials;
    static HikariDataSource contextDs;
    static Schema extractionFailedSchema;
    final List<ExtractionWorker> workers = new ArrayList<>();
    @TempDir
    Path root;
    @TempDir
    Path temp;
    @BeforeAll
    @SuppressWarnings("unchecked")
    static void start() throws Exception {
        garage = GarageTestStore.start();
        credentials = garage.createKey("legacy-integration-extraction");
        garage.bucketsFor("legacy-integration-extraction", "autoreliance-raw-ci", "autoreliance-text-ci");
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        contextDs = new HikariDataSource();
        contextDs.setJdbcUrl(pg.jdbcUrl());
        contextDs.setUsername(LegacyIntegrationPersistence.SCHEMA);
        contextDs.setPassword(pg.credentialFor(LegacyIntegrationPersistence.SCHEMA));
        contextDs.setSchema(LegacyIntegrationPersistence.SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(contextDs).migrate();
        // The dead-letter record's contract: ExtractionFailedRecord of contracts/asyncapi/legacy-integration.yaml.
        Map<String, Object> contract = new Yaml().load(Files.readString(Path.of("").toAbsolutePath().getParent().getParent()
                .resolve("contracts/asyncapi/legacy-integration.yaml")));
        Object schema = ((Map<String, Object>) ((Map<String, Object>) contract.get("components")).get("schemas")).get("ExtractionFailedRecord");
        extractionFailedSchema = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_7).getSchema(JSON.valueToTree(schema));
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
    @AfterEach
    void stopWorkers() {
        workers.forEach(ExtractionWorker::stop);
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
                        "cost-allocation", "storage.layout.approval-ref", "DEC-2026-12-01-fictional-30", "storage.layout.approved-at", "2026-12-01"), 1) : null;
            }
        };
        return StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, tenants, secrets, (t, r, x) -> false, (l, c, m) -> { }, Clock.systemUTC()).provider();
    }
    static ExtractionSettings fast() {
        return ExtractionSettings.DEFAULTS.withPollInterval(Duration.ofMillis(50)).withAttempts(2, Duration.ZERO)
                .withTransientBudget(Duration.ofHours(24), Duration.ofMillis(200));
    }
    ExtractionWorker worker(StorageProvider storage, PdfTextExtractor extractor, ExtractionSettings settings, UUID... tenants) {
        ExtractionWorker worker = new ExtractionWorker(contextDs, storage, extractor, settings, List.of(tenants), Clock.systemUTC(), temp);
        workers.add(worker);
        worker.start();
        return worker;
    }
    Path file(UUID tenant, String key, byte[] bytes) throws Exception {
        Path file = root.resolve(tenant.toString()).resolve(key);
        Files.createDirectories(file.getParent());
        return Files.write(file, bytes);
    }
    void discover(StorageProvider storage, UUID... tenants) {
        new DocumentDiscovery(contextDs, storage, new DirectoryDocumentSource(root, SOURCE_SYSTEM), List.of(tenants), 50, Clock.systemUTC()).run();
    }
    record Extraction(String key, String status, int attempts, String failureReason, String lastFailure, String textBucket, String textKey,
            String textSha256, Long textSize, UUID eventId) {
    }
    static List<Extraction> extractions(UUID tenant) throws Exception {
        return new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            List<Extraction> rows = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT d.source_document_key, e.status, e.attempts, e.failure_reason, e.last_failure, "
                    + "e.text_object_bucket, e.text_object_key, e.text_sha256, e.text_size_bytes, e.event_id FROM legacy_integration.document_extraction e "
                    + "JOIN legacy_integration.document d USING (tenant_id, document_id, content_sha256) ORDER BY d.source_document_key")) {
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rows.add(new Extraction(rs.getString(1), rs.getString(2), rs.getInt(3), rs.getString(4), rs.getString(5), rs.getString(6),
                                rs.getString(7), rs.getString(8), (Long) rs.getObject(9), rs.getObject(10, UUID.class)));
                    }
                }
            }
            return rows;
        });
    }
    Extraction extraction(UUID tenant, String key) throws Exception {
        return extractions(tenant).stream().filter(e -> e.key().equals(key)).findFirst().orElseThrow();
    }
    record Outbox(UUID id, String topic, String partitionKey, String payload) {
    }
    static List<Outbox> outbox(UUID tenant) throws Exception {
        return new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            List<Outbox> rows = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT id, topic, partition_key, payload::text FROM legacy_integration.outbox WHERE tenant_id = ? "
                    + "ORDER BY created_at")) {
                ps.setObject(1, tenant);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rows.add(new Outbox(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3), rs.getString(4)));
                    }
                }
            }
            return rows;
        });
    }
    static List<Outbox> outbox(UUID tenant, String topic) throws Exception {
        return outbox(tenant).stream().filter(o -> o.topic().equals(topic)).toList();
    }
    static void await(String what, BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(50);
        }
    }
    static BooleanSupplier settled(UUID tenant, int count) {
        return () -> {
            try {
                List<Extraction> rows = extractions(tenant);
                return rows.size() == count && rows.stream().allMatch(e -> e.status().equals("extracted") || e.status().equals("failed"));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };
    }
    static String sha(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
    /** A stand-in extractor for limit and threshold tests: the "PDF" file's content names the text it returns. */
    static final class FakeExtractor implements PdfTextExtractor {
        final Map<String, String> texts = new ConcurrentHashMap<>();
        final Set<String> threads = ConcurrentHashMap.newKeySet();
        final AtomicInteger concurrent = new AtomicInteger();
        final AtomicInteger maxConcurrent = new AtomicInteger();
        volatile CountDownLatch gate;
        volatile long stubbornMillis;
        @Override
        public Extracted extract(Path pdf, ExtractionSettings limits) throws ExtractionFailure, InterruptedException {
            threads.add(Thread.currentThread().getName());
            int now = concurrent.incrementAndGet();
            maxConcurrent.accumulateAndGet(now, Math::max);
            try {
                if (gate != null) {
                    gate.await();
                }
                if (stubbornMillis > 0) {
                    // a parse that ignores interrupts, like a stuck native parse
                    long end = System.currentTimeMillis() + stubbornMillis;
                    while (System.currentTimeMillis() < end) {
                        try {
                            Thread.sleep(20);
                        } catch (InterruptedException ignored) {
                            // keeps running
                        }
                    }
                }
                String name = Files.readString(pdf);
                return new Extracted(texts.getOrDefault(name, "FICTIONAL text of " + name), 1);
            } catch (java.io.IOException e) {
                throw new ExtractionFailure(ExtractionFailure.Reason.CORRUPT, "unreadable");
            } finally {
                concurrent.decrementAndGet();
            }
        }
        @Override
        public String version() {
            return "fake-1";
        }
    }
    /** {@code bytes} UTF-8 bytes of text with multi-byte characters (é: 2 bytes, €: 3 bytes). */
    static String textOfBytes(int bytes) {
        StringBuilder s = new StringBuilder();
        int n = 0;
        while (bytes - n >= 5) {
            s.append("\u00e9\u20ac");
            n += 5;
        }
        while (n < bytes) {
            s.append('a');
            n++;
        }
        assertThat(s.toString().getBytes(StandardCharsets.UTF_8)).hasSize(bytes);
        return s.toString();
    }
    @Test
    void aFixturePdfProducesOneContractValidEventWithItsText() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        Path dir = Files.createDirectories(root.resolve(tenant.toString()).resolve("specs"));
        PdfFixtures.text(dir.resolve("brake.pdf"), "FICTIONAL brake controller specification", "Torque limit 40 Nm");
        discover(storage, tenant);
        worker(storage, new PdfBoxTextExtractor(), fast(), tenant);
        await("extraction", settled(tenant, 1));
        Extraction row = extraction(tenant, "specs/brake.pdf");
        assertThat(row.status()).isEqualTo("extracted");
        assertThat(row.textKey()).isNull();
        List<Outbox> events = outbox(tenant, "document.text.extracted");
        assertThat(events).hasSize(1);
        JsonNode event = JSON.readTree(events.get(0).payload());
        assertThat(EventValidator.validateInbound(event).status().name()).isEqualTo("VALID");
        UUID documentId = EventIds.canonicalDocumentId(tenant, SOURCE_SYSTEM, "specs/brake.pdf");
        String sha = sha(Files.readAllBytes(dir.resolve("brake.pdf")));
        assertThat(event.get("eventId").asString()).isEqualTo(EventIds.documentEventId(tenant, documentId, sha).toString()).isEqualTo(row.eventId().toString());
        assertThat(events.get(0).partitionKey()).isEqualTo(tenant + ":" + documentId);
        assertThat(event.get("naturalKey").asString()).isEqualTo("fictional-dms|specs/brake.pdf");
        assertThat(event.get("contentHash").asString()).isEqualTo(sha);
        JsonNode payload = event.get("payload");
        assertThat(payload.get("objectStoreUri").asString()).isEqualTo("s3://autoreliance-raw-ci/" + tenant + "/raw/documents/" + documentId + "/" + sha + ".pdf");
        assertThat(payload.get("extractedText").asString().replace("\r\n", "\n")).contains("FICTIONAL brake controller specification\nTorque limit 40 Nm");
        assertThat(payload.has("textUri")).isFalse();
        assertThat(payload.get("pageCount").asInt()).isEqualTo(1);
        assertThat(payload.get("extractorVersion").asString()).isEqualTo("pdfbox-3.0.8");
        assertThat(payload.get("textSha256").asString()).isEqualTo(sha(payload.get("extractedText").asString().getBytes(StandardCharsets.UTF_8)));
        assertThat(outbox(tenant, ExtractionJobs.DEAD_LETTER_TOPIC)).isEmpty();
        await("no temp file is left", () -> { try (var files = Files.list(temp)) { return files.findAny().isEmpty(); } catch (java.io.IOException e) { throw new IllegalStateException(e); } });
    }
    @Test
    void theInlineThresholdDecidesBetweenExtractedTextAndTextUriUnderBothLayouts() throws Exception {
        UUID shared = UUID.randomUUID();
        UUID dedicated = UUID.randomUUID();
        garage.bucketsFor("legacy-integration-extraction", "autoreliance-raw-ci-" + dedicated, "autoreliance-text-ci-" + dedicated);
        StorageProvider storage = adapter(List.of(shared, dedicated), dedicated);
        FakeExtractor fake = new FakeExtractor();
        Map<String, Integer> sizes = Map.of("t-65535", 65_535, "t-65536", 65_536, "t-65537", 65_537);
        for (UUID tenant : List.of(shared, dedicated)) {
            for (var e : sizes.entrySet()) {
                file(tenant, e.getKey() + ".pdf", (tenant + e.getKey()).getBytes(StandardCharsets.UTF_8));
                fake.texts.put(tenant + e.getKey(), textOfBytes(e.getValue()));
            }
            // Control characters escape to six bytes each: inline would exceed the event budget, so it goes by textUri.
            file(tenant, "t-escaped.pdf", (tenant + "t-escaped").getBytes(StandardCharsets.UTF_8));
            fake.texts.put(tenant + "t-escaped", "\u0001".repeat(60_000));
        }
        discover(storage, shared, dedicated);
        worker(storage, fake, fast(), shared, dedicated);
        await("shared", settled(shared, 4));
        await("dedicated", settled(dedicated, 4));
        for (UUID tenant : List.of(shared, dedicated)) {
            String textBucket = tenant.equals(dedicated) ? "autoreliance-text-ci-" + dedicated : "autoreliance-text-ci";
            for (Outbox o : outbox(tenant, "document.text.extracted")) {
                assertThat(o.payload().getBytes(StandardCharsets.UTF_8).length).isLessThan(262_144);
                JsonNode event = JSON.readTree(o.payload());
                assertThat(EventValidator.validateInbound(event).status().name()).isEqualTo("VALID");
                JsonNode payload = event.get("payload");
                long size = payload.get("textSizeBytes").asLong();
                boolean escaped = size == 60_000;
                if (size <= 65_536 && !escaped) {
                    assertThat(payload.has("extractedText")).as("%d bytes inline", size).isTrue();
                    assertThat(payload.has("textUri")).isFalse();
                    assertThat(payload.get("extractedText").asString().getBytes(StandardCharsets.UTF_8)).hasSize((int) size);
                } else {
                    assertThat(payload.has("extractedText")).as("%d bytes by textUri", size).isFalse();
                    String uri = payload.get("textUri").asString();
                    String key = uri.substring(("s3://" + textBucket + "/").length());
                    assertThat(uri).startsWith("s3://" + textBucket + "/" + tenant + "/text/documents/");
                    String textSha = payload.get("textSha256").asString();
                    assertThat(key).endsWith("/" + textSha + ".txt");
                    Path back = temp.resolveSibling("back-" + UUID.randomUUID() + ".txt");
                    storage.get(tenant, BucketRole.TEXT, new ObjectLocation(textBucket, key), back, textSha);
                    assertThat(Files.size(back)).isEqualTo(size);
                    assertThat(sha(Files.readAllBytes(back))).isEqualTo(textSha);
                    Files.delete(back);
                }
            }
            assertThat(outbox(tenant, "document.text.extracted")).hasSize(4);
            assertThat(extraction(tenant, "t-65537.pdf").textBucket()).isEqualTo(textBucket);
            assertThat(extraction(tenant, "t-65536.pdf").textBucket()).isNull();
        }
    }
    @Test
    void aLowerConfiguredThresholdSendsLargerTextByTextUri() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        FakeExtractor fake = new FakeExtractor();
        file(tenant, "small.pdf", "small".getBytes(StandardCharsets.UTF_8));
        fake.texts.put("small", textOfBytes(1_000));
        file(tenant, "over.pdf", "over".getBytes(StandardCharsets.UTF_8));
        fake.texts.put("over", textOfBytes(1_001));
        discover(storage, tenant);
        worker(storage, fake, fast().withInlineMaxBytes(1_000), tenant);
        await("extraction", settled(tenant, 2));
        assertThat(extraction(tenant, "small.pdf").textKey()).isNull();
        assertThat(extraction(tenant, "over.pdf").textKey()).startsWith(tenant + "/text/documents/");
    }
    @Test
    void poisonPdfsAreRetriedThenDeadLetteredWhileLaterDocumentsStillExtract() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        Path dir = Files.createDirectories(root.resolve(tenant.toString()));
        PdfFixtures.corrupt(dir.resolve("a-corrupt.pdf"));
        PdfFixtures.encrypted(dir.resolve("b-encrypted.pdf"), "fictional-user");
        PdfFixtures.pdf(dir.resolve("c-big.pdf"), java.util.stream.IntStream.range(0, 40).mapToObj(i -> List.of("FICTIONAL big page " + i)).toList());
        PdfFixtures.pages(dir.resolve("d-pages.pdf"), 4);
        PdfFixtures.pdf(dir.resolve("e-text.pdf"), List.of(java.util.stream.IntStream.range(0, 60).mapToObj(i -> "FICTIONAL long line " + i).toList()));
        PdfFixtures.text(dir.resolve("f-good.pdf"), "FICTIONAL document after the poison ones");
        long bigLimit = Files.size(dir.resolve("c-big.pdf")) - 1;
        assertThat(Files.size(dir.resolve("d-pages.pdf"))).isLessThan(bigLimit);
        discover(storage, tenant);
        worker(storage, new PdfBoxTextExtractor(), fast().withLimits(bigLimit, 3, 600), tenant);
        await("extraction", settled(tenant, 6));
        Map<String, String> expected = Map.of("a-corrupt.pdf", "corrupt", "b-encrypted.pdf", "encrypted", "c-big.pdf", "too-large",
                "d-pages.pdf", "too-many-pages", "e-text.pdf", "text-too-large");
        List<Outbox> dead = outbox(tenant, ExtractionJobs.DEAD_LETTER_TOPIC);
        assertThat(dead).hasSize(5);
        for (var e : expected.entrySet()) {
            Extraction row = extraction(tenant, e.getKey());
            assertThat(row.status()).as(e.getKey()).isEqualTo("failed");
            assertThat(row.failureReason()).isEqualTo(e.getValue());
            assertThat(row.attempts()).as("retried up to extraction.max-attempts").isEqualTo(2);
            UUID documentId = EventIds.canonicalDocumentId(tenant, SOURCE_SYSTEM, e.getKey());
            Outbox record = dead.stream().filter(o -> o.payload().contains(documentId.toString())).findFirst().orElseThrow();
            assertThat(record.partitionKey()).isEqualTo(tenant + ":" + documentId);
            JsonNode json = JSON.readTree(record.payload());
            assertThat(extractionFailedSchema.validate(json, ctx -> ctx.executionConfig(c -> c.formatAssertionsEnabled(true)))).as(record.payload()).isEmpty();
            assertThat(json.get("failureReason").asString()).isEqualTo(e.getValue());
            assertThat(json.get("attempts").asInt()).isEqualTo(2);
            assertThat(record.payload()).doesNotContain("FICTIONAL big page").doesNotContain("FICTIONAL long line");
        }
        assertThat(outbox(tenant, "document.text.extracted")).singleElement()
                .satisfies(o -> assertThat(o.payload()).contains("FICTIONAL document after the poison ones"));
    }
    @Test
    void atMostPoolSizeDocumentsAreParsedAtOnceOnExtractionPoolThreads() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        FakeExtractor fake = new FakeExtractor();
        fake.gate = new CountDownLatch(1);
        for (int i = 0; i < 5; i++) {
            file(tenant, "load-" + i + ".pdf", ("load-" + i).getBytes(StandardCharsets.UTF_8));
        }
        discover(storage, tenant);
        ExtractionWorker worker = worker(storage, fake, fast().withPoolMaxSize(2), tenant);
        await("two parses", () -> fake.concurrent.get() == 2);
        Thread.sleep(500);
        assertThat(fake.concurrent.get()).isEqualTo(2);
        assertThat(worker.slotsInUse()).isEqualTo(2);
        fake.gate.countDown();
        await("extraction", settled(tenant, 5));
        assertThat(fake.maxConcurrent.get()).isEqualTo(2);
        assertThat(fake.threads).allSatisfy(t -> assertThat(t).startsWith("extraction-worker-"));
        assertThat(outbox(tenant, "document.text.extracted")).hasSize(5);
    }
    @Test
    void aTimedOutParseFailsAsTimeoutAndKeepsItsSlotUntilItsThreadEnds() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        FakeExtractor fake = new FakeExtractor();
        fake.stubbornMillis = 2_500;
        file(tenant, "a-slow.pdf", "slow".getBytes(StandardCharsets.UTF_8));
        discover(storage, tenant);
        ExtractionWorker worker = worker(storage, fake, fast().withPoolMaxSize(1).withTimeout(Duration.ofMillis(300)).withAttempts(1, Duration.ZERO), tenant);
        long started = System.nanoTime();
        await("timeout", settled(tenant, 1));
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofMillis(2_000));
        assertThat(extraction(tenant, "a-slow.pdf").failureReason()).isEqualTo("timeout");
        assertThat(outbox(tenant, ExtractionJobs.DEAD_LETTER_TOPIC)).hasSize(1);
        assertThat(outbox(tenant, "document.text.extracted")).isEmpty();
        // The stuck thread still holds the only slot: a new document waits until it ends.
        assertThat(worker.slotsInUse()).isEqualTo(1);
        fake.stubbornMillis = 0;
        file(tenant, "b-next.pdf", "next".getBytes(StandardCharsets.UTF_8));
        discover(storage, tenant);
        Thread.sleep(300);
        assertThat(extraction(tenant, "b-next.pdf").status()).isEqualTo("queued");
        await("next", settled(tenant, 2));
        assertThat(extraction(tenant, "b-next.pdf").status()).isEqualTo("extracted");
        assertThat(extraction(tenant, "a-slow.pdf").status()).as("the late result of the timed-out parse is discarded").isEqualTo("failed");
        assertThat(outbox(tenant, "document.text.extracted")).hasSize(1);
    }
    @Test
    void anObjectStoreFailureIsRetriedWithoutCountingAndNeverDeadLettered() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider real = adapter(List.of(tenant), null);
        AtomicBoolean down = new AtomicBoolean(true);
        AtomicInteger gets = new AtomicInteger();
        StorageProvider flaky = new StorageProvider() {
            @Override
            public ObjectLocation locate(UUID t, BucketRole r, String k) {
                return real.locate(t, r, k);
            }
            @Override
            public ObjectInfo put(UUID t, BucketRole r, ObjectLocation l, Path f, String s) {
                return real.put(t, r, l, f, s);
            }
            @Override
            public ObjectInfo get(UUID t, BucketRole r, ObjectLocation l, Path target, String s) {
                gets.incrementAndGet();
                if (down.get()) {
                    throw new StorageException.Unavailable("simulated outage");
                }
                return real.get(t, r, l, target, s);
            }
            @Override
            public Optional<ObjectInfo> head(UUID t, BucketRole r, ObjectLocation l) {
                return real.head(t, r, l);
            }
            @Override
            public void delete(UUID t, BucketRole r, ObjectLocation l) {
                real.delete(t, r, l);
            }
            @Override
            public List<ObjectInfo> listOlderThan(UUID t, BucketRole r, Instant c) {
                return real.listOlderThan(t, r, c);
            }
        };
        file(tenant, "flaky.pdf", "flaky".getBytes(StandardCharsets.UTF_8));
        discover(real, tenant);
        worker(flaky, new FakeExtractor(), fast().withAttempts(1, Duration.ZERO), tenant);
        await("several outage attempts", () -> gets.get() >= 3);
        Extraction during = extraction(tenant, "flaky.pdf");
        assertThat(during.status()).isIn("queued", "running");
        assertThat(during.lastFailure()).isEqualTo("storage-unavailable");
        assertThat(during.attempts()).as("transient failures are not counted").isLessThanOrEqualTo(1);
        assertThat(outbox(tenant, ExtractionJobs.DEAD_LETTER_TOPIC)).isEmpty();
        down.set(false);
        await("extraction", settled(tenant, 1));
        assertThat(extraction(tenant, "flaky.pdf").status()).isEqualTo("extracted");
    }
    /** Real time plus an offset the test moves forward. */
    static final class MovingClock extends Clock {
        volatile Duration offset = Duration.ZERO;
        @Override
        public java.time.ZoneId getZone() {
            return java.time.ZoneOffset.UTC;
        }
        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }
        @Override
        public Instant instant() {
            return Instant.now().plus(offset);
        }
    }
    /** The real adapter, with downloads failing by a chosen StorageException while {@code failure} is set. */
    static final class Failing implements StorageProvider {
        final StorageProvider delegate;
        volatile java.util.function.Supplier<StorageException> failure;
        final AtomicInteger gets = new AtomicInteger();
        Failing(StorageProvider delegate) {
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
            gets.incrementAndGet();
            var f = failure;
            if (f != null) {
                throw f.get();
            }
            return delegate.get(t, r, l, target, s);
        }
        @Override
        public Optional<ObjectInfo> head(UUID t, BucketRole r, ObjectLocation l) {
            return delegate.head(t, r, l);
        }
        @Override
        public void delete(UUID t, BucketRole r, ObjectLocation l) {
            delegate.delete(t, r, l);
        }
        @Override
        public List<ObjectInfo> listOlderThan(UUID t, BucketRole r, Instant c) {
            return delegate.listOlderThan(t, r, c);
        }
    }
    @Test
    void anOutageLongerThanTheTransientBudgetFailsTheJobAsStorageUnavailableAndDeadLettersIt() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider real = adapter(List.of(tenant), null);
        Failing storage = new Failing(real);
        storage.failure = () -> new StorageException.Unavailable("simulated outage");
        file(tenant, "outage.pdf", "outage".getBytes(StandardCharsets.UTF_8));
        discover(real, tenant);
        MovingClock clock = new MovingClock();
        ExtractionWorker worker = new ExtractionWorker(contextDs, storage, new FakeExtractor(),
                fast().withTransientBudget(Duration.ofHours(1), Duration.ofMillis(100)), List.of(tenant), clock, temp);
        workers.add(worker);
        worker.start();
        await("transient failures within the budget", () -> storage.gets.get() >= 3);
        Extraction during = extraction(tenant, "outage.pdf");
        assertThat(during.status()).isIn("queued", "running");
        assertThat(during.lastFailure()).isEqualTo("storage-unavailable");
        assertThat(outbox(tenant, ExtractionJobs.DEAD_LETTER_TOPIC)).isEmpty();
        // The outage outlasts the budget: the next failure ends the job.
        clock.offset = Duration.ofHours(2);
        await("exhausted", settled(tenant, 1));
        Extraction failed = extraction(tenant, "outage.pdf");
        assertThat(failed.status()).isEqualTo("failed");
        assertThat(failed.failureReason()).isEqualTo("storage-unavailable");
        assertThat(failed.attempts()).as("no parse was attempted, the attempt limit is not spent").isEqualTo(1);
        List<Outbox> dead = outbox(tenant, ExtractionJobs.DEAD_LETTER_TOPIC);
        assertThat(dead).hasSize(1);
        JsonNode record = JSON.readTree(dead.get(0).payload());
        assertThat(extractionFailedSchema.validate(record, ctx -> ctx.executionConfig(c -> c.formatAssertionsEnabled(true)))).as(dead.get(0).payload()).isEmpty();
        assertThat(record.get("failureReason").asString()).isEqualTo("storage-unavailable");
        assertThat(worker.transientExhausted()).isEqualTo(1.0);
        int after = storage.gets.get();
        Thread.sleep(500);
        assertThat(storage.gets.get()).as("a failed job is not retried").isEqualTo(after);
        assertThat(outbox(tenant, "document.text.extracted")).isEmpty();
    }
    @Test
    void aStorageRefusalParksTheJobUntilTheNextStartInsteadOfRetrying() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider real = adapter(List.of(tenant), null);
        Failing refused = new Failing(real);
        refused.failure = () -> new StorageException.Refused("LAYOUT_CHANGE_REQUIRES_MIGRATION", "simulated refusal");
        file(tenant, "parked.pdf", "parked".getBytes(StandardCharsets.UTF_8));
        discover(real, tenant);
        ExtractionWorker first = worker(refused, new FakeExtractor(), fast(), tenant);
        await("refused once", () -> refused.gets.get() >= 1);
        Thread.sleep(800);
        assertThat(refused.gets.get()).as("parked: no retry loop").isEqualTo(1);
        Extraction parked = extraction(tenant, "parked.pdf");
        assertThat(parked.status()).isEqualTo("queued");
        assertThat(parked.lastFailure()).isEqualTo("storage-refused");
        assertThat(parked.attempts()).isZero();
        assertThat(outbox(tenant, ExtractionJobs.DEAD_LETTER_TOPIC)).isEmpty();
        // Access denied parks the same way.
        first.stop();
        Failing denied = new Failing(real);
        denied.failure = StorageException.AccessDenied::new;
        worker(denied, new FakeExtractor(), fast(), tenant);
        await("denied once", () -> denied.gets.get() >= 1);
        Thread.sleep(800);
        assertThat(denied.gets.get()).isEqualTo(1);
        // A restart with the refusal gone (the adapter re-initialized) makes the job claimable again, and it is extracted.
        workers.forEach(ExtractionWorker::stop);
        worker(real, new FakeExtractor(), fast(), tenant);
        await("extraction after restart", settled(tenant, 1));
        assertThat(extraction(tenant, "parked.pdf").status()).isEqualTo("extracted");
    }
    @Test
    void theTransientBackoffIsExponentialWithFullJitterUpToTheCeiling() {
        ExtractionWorker worker = new ExtractionWorker(contextDs, adapter(List.of(), null), new FakeExtractor(), ExtractionSettings.DEFAULTS, List.of(),
                Clock.systemUTC(), temp);
        for (int n = 0; n < 40; n++) {
            Duration ceiling = Duration.ofSeconds(30).multipliedBy(1L << Math.min(n, 20));
            Duration bound = ceiling.compareTo(Duration.ofMinutes(15)) < 0 ? ceiling : Duration.ofMinutes(15);
            for (int i = 0; i < 50; i++) {
                Duration d = worker.backoff(n);
                assertThat(d).isBetween(Duration.ZERO, bound);
            }
        }
        long overOneMinute = java.util.stream.IntStream.range(0, 200).filter(i -> worker.backoff(8).compareTo(Duration.ofMinutes(1)) > 0).count();
        assertThat(overOneMinute).as("later failures wait longer").isGreaterThan(100);
        assertThat(ExtractionSettings.DEFAULTS.transientRetryBudget()).isEqualTo(Duration.ofHours(24));
        assertThat(ExtractionSettings.DEFAULTS.transientMaxDelay()).isEqualTo(Duration.ofMinutes(15));
    }
    @Test
    void reExtractionAndRestartGiveOneRowOneEventAndTheSameEventId() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        file(tenant, "once.pdf", "once".getBytes(StandardCharsets.UTF_8));
        discover(storage, tenant);
        ExtractionWorker first = worker(storage, new FakeExtractor(), fast(), tenant);
        await("extraction", settled(tenant, 1));
        first.stop();
        UUID eventId = extraction(tenant, "once.pdf").eventId();
        // Re-extraction of the same content version: the row is queued again by hand and a new worker runs it.
        new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'queued' WHERE tenant_id = ?")) {
                ps.setObject(1, tenant);
                return ps.executeUpdate();
            }
        });
        discover(storage, tenant);
        worker(storage, new FakeExtractor(), fast(), tenant);
        await("re-extraction", settled(tenant, 1));
        assertThat(extractions(tenant)).hasSize(1);
        assertThat(extraction(tenant, "once.pdf").eventId()).isEqualTo(eventId);
        assertThat(outbox(tenant, "document.text.extracted")).singleElement().satisfies(o -> assertThat(o.id()).isEqualTo(eventId));
    }
    @Test
    void aJobLeftRunningByAStoppedProcessIsQueuedAgainOnStart() throws Exception {
        UUID tenant = UUID.randomUUID();
        StorageProvider storage = adapter(List.of(tenant), null);
        file(tenant, "orphan.pdf", "orphan".getBytes(StandardCharsets.UTF_8));
        discover(storage, tenant);
        new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE legacy_integration.document_extraction SET status = 'running', attempts = 1 WHERE tenant_id = ?")) {
                ps.setObject(1, tenant);
                return ps.executeUpdate();
            }
        });
        worker(storage, new FakeExtractor(), fast(), tenant);
        await("extraction", settled(tenant, 1));
        assertThat(extraction(tenant, "orphan.pdf")).satisfies(e -> {
            assertThat(e.status()).isEqualTo("extracted");
            assertThat(e.attempts()).as("the interrupted attempt stays counted").isEqualTo(2);
        });
    }
}
