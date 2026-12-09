package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
/**
 * Task 7.7 integration tests against a Testcontainers GenericContainer of the digest-pinned Garage image read from
 * platform/docker-compose.yml: put, get, head, delete, and listOlderThan through the adapter with the production configuration shape
 * (endpoint, region {@code garage}, path-style), SHA-256 verification on put and get, listOlderThan cutoff and order with pagination and
 * without another tenant's objects, the when-required checksum settings on the wire, and the error mapping. Tenants A, B, D, and E are
 * shared; C is dedicated; the same adapter class serves both layouts. Garage's RPC secret and S3 key are generated at run time inside the
 * throwaway container. All tenant IDs and contents are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class S3StorageProviderGarageTest {
    static final Path SERVICE = Path.of("").toAbsolutePath();
    static final Path REPO = SERVICE.getParent().getParent();
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final UUID C = UUID.fromString("c0ffee00-1d2e-4f30-8a4b-5c6d7e8f9012");
    static final UUID D = UUID.fromString("d0d0d0d0-1111-4222-8333-444455556666");
    static final UUID E = UUID.fromString("e0e0e0e0-1111-4222-8333-444455556666");
    static final String ENV = "ci";
    static final List<String> BUCKETS = List.of("autoreliance-raw-ci", "autoreliance-text-ci", "autoreliance-raw-ci-" + C,
            "autoreliance-text-ci-" + C);
    static GenericContainer<?> garage;
    static StorageSettings settings;
    static StorageCredentials credentials;
    static LayoutResolver resolver;
    static S3StorageProvider adapter;
    static final List<SdkHttpRequest> sent = new CopyOnWriteArrayList<>();
    static final AtomicBoolean corruptNextBody = new AtomicBoolean();
    @TempDir
    Path dir;
    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+(?:profiles:|#).*\\R)*\\s+image:\\s*(\\S+)").matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image in docker-compose.yml");
        }
        return m.group(1);
    }
    @BeforeAll
    static void startGarage() throws Exception {
        byte[] rpc = new byte[32];
        new SecureRandom().nextBytes(rpc);
        String config = """
                metadata_dir = "/tmp/meta"
                data_dir = "/tmp/data"
                db_engine = "sqlite"
                replication_factor = 1
                rpc_bind_addr = "[::]:3901"
                rpc_public_addr = "127.0.0.1:3901"
                rpc_secret = "%s"

                [s3_api]
                s3_region = "garage"
                api_bind_addr = "[::]:3900"
                root_domain = ".s3.garage.localhost"
                """.formatted(HexFormat.of().formatHex(rpc));
        String image = composeImage("garage");
        assertThat(image).contains("@sha256:");
        garage = new GenericContainer<>(DockerImageName.parse(image)).withCopyToContainer(Transferable.of(config), "/etc/garage.toml")
                .withExposedPorts(3900).waitingFor(Wait.forListeningPort());
        garage.start();
        exec("/garage", "layout", "assign", "-z", "dc1", "-c", "1G", awaitNodeId());
        exec("/garage", "layout", "apply", "--version", "1");
        String key = exec("/garage", "key", "create", "legacy-integration-test").getStdout();
        credentials = new StorageCredentials(group(key, "Key ID:\\s*(\\S+)"), group(key, "Secret key:\\s*(\\S+)"));
        for (String bucket : BUCKETS) {
            exec("/garage", "bucket", "create", bucket);
            exec("/garage", "bucket", "allow", "--read", "--write", "--owner", bucket, "--key", "legacy-integration-test");
        }
        Thread.sleep(2000); // layout propagation
        settings = new StorageSettings(URI.create("http://" + garage.getHost() + ":" + garage.getMappedPort(3900)), "garage", true);
        resolver = new LayoutResolver(ENV, List.of(A, B, C, D, E),
                t -> t.equals(C) ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason", "physical-isolation",
                        "storage.layout.approval-ref", "DEC-FICTIONAL-2"), 1) : null,
                Clock.systemUTC());
        ExecutionInterceptor recorder = new ExecutionInterceptor() {
            @Override
            public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
                sent.add(context.httpRequest());
            }
            @Override
            public Optional<RequestBody> modifyHttpContent(Context.ModifyHttpRequest context, ExecutionAttributes attributes) {
                if (context.requestBody().isPresent() && corruptNextBody.compareAndSet(true, false)) {
                    long length = context.requestBody().get().optionalContentLength().orElseThrow();
                    return Optional.of(RequestBody.fromBytes(new byte[(int) length]));
                }
                return context.requestBody();
            }
        };
        adapter = new S3StorageProvider(settings, resolver, t -> credentials, List.of(recorder));
    }
    @AfterAll
    static void stopGarage() {
        if (adapter != null) {
            adapter.close();
        }
        if (garage != null) {
            garage.stop();
        }
    }
    static String awaitNodeId() throws Exception {
        Pattern nodeId = Pattern.compile("([0-9a-f]{16})\\s");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        ExecResult last;
        do {
            last = garage.execInContainer("/garage", "status");
            if (last.getExitCode() == 0) {
                Matcher m = nodeId.matcher(last.getStdout());
                if (m.find()) {
                    return m.group(1);
                }
            }
            Thread.sleep(500);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Garage node did not report its ID within 60 s: " + last.getStdout() + " " + last.getStderr());
    }
    static ExecResult exec(String... cmd) throws Exception {
        ExecResult r = garage.execInContainer(cmd);
        assertThat(r.getExitCode()).as("%s -> %s", String.join(" ", cmd), r.getStderr()).isZero();
        return r;
    }
    static String group(String text, String regex) {
        Matcher m = Pattern.compile(regex).matcher(text);
        assertThat(m.find()).as(regex).isTrue();
        return m.group(1);
    }
    static String sha(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
    Path file(String name, String content) throws Exception {
        return Files.writeString(dir.resolve(name), content, StandardCharsets.UTF_8);
    }
    S3Client direct() {
        return S3Client.builder().region(software.amazon.awssdk.regions.Region.of("garage")).endpointOverride(settings.endpoint())
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(credentials.accessKeyId(), credentials.secretAccessKey())))
                .serviceConfiguration(software.amazon.awssdk.services.s3.S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .requestChecksumCalculation(software.amazon.awssdk.core.checksums.RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(software.amazon.awssdk.core.checksums.ResponseChecksumValidation.WHEN_REQUIRED)
                .httpClientBuilder(software.amazon.awssdk.http.apache5.Apache5HttpClient.builder()).build();
    }
    void roundTrip(UUID tenant, BucketRole role, String expectedBucket) throws Exception {
        String content = "FICTIONAL " + role + " content of tenant " + tenant + " " + UUID.randomUUID();
        Path in = file("in-" + role, content);
        String sha = sha(content.getBytes(StandardCharsets.UTF_8));
        UUID doc = UUID.randomUUID();
        String key = role == BucketRole.RAW ? ObjectKeys.raw(tenant, doc, sha) : ObjectKeys.text(tenant, doc, sha);
        ObjectLocation location = adapter.locate(tenant, role, key);
        assertThat(location.bucket()).isEqualTo(expectedBucket);
        ObjectInfo put = adapter.put(tenant, role, location, in, sha);
        assertThat(put.size()).isEqualTo(Files.size(in));
        ObjectInfo head = adapter.head(tenant, role, location).orElseThrow();
        assertThat(head.sha256()).isEqualTo(sha);
        assertThat(head.size()).isEqualTo(Files.size(in));
        assertThat(head.lastModified()).isNotNull();
        Path out = dir.resolve("out-" + role);
        ObjectInfo got = adapter.get(tenant, role, location, out, sha);
        assertThat(Files.readString(out)).isEqualTo(content);
        assertThat(got.sha256()).isEqualTo(sha);
        adapter.delete(tenant, role, location);
        assertThat(adapter.head(tenant, role, location)).isEmpty();
        assertThatThrownBy(() -> adapter.get(tenant, role, location, dir.resolve("gone"), sha)).isInstanceOf(StorageException.NotFound.class);
        assertThat(dir.resolve("gone")).doesNotExist();
        adapter.delete(tenant, role, location); // deleting an absent object succeeds
    }
    @Test
    void putGetHeadDeleteUnderTheSharedLayout() throws Exception {
        roundTrip(A, BucketRole.RAW, "autoreliance-raw-ci");
        roundTrip(A, BucketRole.TEXT, "autoreliance-text-ci");
    }
    @Test
    void putGetHeadDeleteUnderTheDedicatedLayoutWithTheSameAdapter() throws Exception {
        roundTrip(C, BucketRole.RAW, "autoreliance-raw-ci-" + C);
        roundTrip(C, BucketRole.TEXT, "autoreliance-text-ci-" + C);
    }
    @Test
    void aPutWithAWrongDeclaredSha256UploadsNothing() throws Exception {
        Path in = file("wrong.pdf", "FICTIONAL pdf");
        String declared = sha("something else".getBytes(StandardCharsets.UTF_8));
        ObjectLocation location = adapter.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), declared));
        assertThatThrownBy(() -> adapter.put(A, BucketRole.RAW, location, in, declared)).isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(adapter.head(A, BucketRole.RAW, location)).isEmpty();
    }
    @Test
    void theStoreRejectsAnUploadCorruptedInTransitThroughContentMd5() throws Exception {
        String content = "FICTIONAL pdf body corrupted on the wire";
        Path in = file("corrupt.pdf", content);
        String sha = sha(content.getBytes(StandardCharsets.UTF_8));
        ObjectLocation location = adapter.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), sha));
        corruptNextBody.set(true);
        assertThatThrownBy(() -> adapter.put(A, BucketRole.RAW, location, in, sha)).isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(corruptNextBody.get()).isFalse();
        assertThat(adapter.head(A, BucketRole.RAW, location)).isEmpty();
    }
    @Test
    void aGetVerifiesTheSha256AgainstTheStoredMetadataAndTheExpectedValue() throws Exception {
        String content = "FICTIONAL text body";
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        String sha = sha(bytes);
        String other = sha("other".getBytes(StandardCharsets.UTF_8));
        UUID doc = UUID.randomUUID();
        ObjectLocation good = adapter.locate(A, BucketRole.TEXT, ObjectKeys.text(A, doc, sha));
        adapter.put(A, BucketRole.TEXT, good, file("t.txt", content), sha);
        // The expected value differs from the object's.
        assertThatThrownBy(() -> adapter.get(A, BucketRole.TEXT, good, dir.resolve("x1"), other)).isInstanceOf(StorageException.IntegrityFailure.class);
        assertThat(dir.resolve("x1")).doesNotExist();
        try (S3Client s3 = direct()) {
            // Stored metadata that does not match the bytes (written around the adapter).
            ObjectLocation tampered = adapter.locate(A, BucketRole.TEXT, ObjectKeys.text(A, doc, other));
            s3.putObject(PutObjectRequest.builder().bucket(tampered.bucket()).key(tampered.key()).metadata(Map.of("sha256", other)).build(),
                    RequestBody.fromBytes(bytes));
            assertThatThrownBy(() -> adapter.get(A, BucketRole.TEXT, tampered, dir.resolve("x2"), other))
                    .isInstanceOf(StorageException.IntegrityFailure.class);
            // No stored SHA-256 at all.
            ObjectLocation bare = adapter.locate(A, BucketRole.TEXT, ObjectKeys.text(A, UUID.randomUUID(), sha));
            s3.putObject(PutObjectRequest.builder().bucket(bare.bucket()).key(bare.key()).build(), RequestBody.fromBytes(bytes));
            assertThatThrownBy(() -> adapter.get(A, BucketRole.TEXT, bare, dir.resolve("x3"), sha)).isInstanceOf(StorageException.IntegrityFailure.class)
                    .hasMessageContaining("no stored SHA-256");
            assertThat(dir.resolve("x2")).doesNotExist();
            assertThat(dir.resolve("x3")).doesNotExist();
        }
        try (var files = Files.list(dir)) {
            assertThat(files.map(p -> p.getFileName().toString()).filter(n -> n.endsWith(".part")).toList()).isEmpty();
        }
    }
    @Test
    void listOlderThanReturnsOnlyTheTenantsOlderObjectsOldestFirstAcrossPages() throws Exception {
        List<ObjectInfo> puts = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String content = "FICTIONAL list object " + i;
            String sha = sha(content.getBytes(StandardCharsets.UTF_8));
            ObjectLocation location = adapter.locate(D, BucketRole.RAW, ObjectKeys.raw(D, UUID.randomUUID(), sha));
            adapter.put(D, BucketRole.RAW, location, file("l" + i, content), sha);
            puts.add(adapter.head(D, BucketRole.RAW, location).orElseThrow());
            // Another tenant in the same shared bucket, and the same tenant's other role, interleaved.
            ObjectLocation ofE = adapter.locate(E, BucketRole.RAW, ObjectKeys.raw(E, UUID.randomUUID(), sha));
            adapter.put(E, BucketRole.RAW, ofE, file("e" + i, content), sha);
            ObjectLocation text = adapter.locate(D, BucketRole.TEXT, ObjectKeys.text(D, UUID.randomUUID(), sha));
            adapter.put(D, BucketRole.TEXT, text, file("t" + i, content), sha);
            Thread.sleep(1100);
        }
        adapter.listPageSize = 2;
        try {
            sent.clear();
            Clock afterAll = Clock.fixed(Instant.now().plusSeconds(1), ZoneOffset.UTC);
            List<ObjectInfo> all = adapter.listOlderThan(D, BucketRole.RAW, afterAll.instant());
            assertThat(all).extracting(i -> i.location().key()).containsExactlyElementsOf(puts.stream().map(i -> i.location().key()).toList());
            assertThat(all).allSatisfy(i -> assertThat(i.location().bucket()).isEqualTo("autoreliance-raw-ci"));
            assertThat(sent.stream().filter(r -> r.method().name().equals("GET")).count()).as("pages").isGreaterThanOrEqualTo(3);
            // The cutoff is exclusive and taken from an injectable clock: the third object's last-modified time keeps the first two.
            Clock atThird = Clock.fixed(all.get(2).lastModified(), ZoneOffset.UTC);
            assertThat(adapter.listOlderThan(D, BucketRole.RAW, atThird.instant())).extracting(i -> i.location().key())
                    .containsExactly(all.get(0).location().key(), all.get(1).location().key());
            Clock beforeAll = Clock.fixed(all.get(0).lastModified(), ZoneOffset.UTC);
            assertThat(adapter.listOlderThan(D, BucketRole.RAW, beforeAll.instant())).isEmpty();
            assertThat(adapter.listOlderThan(E, BucketRole.RAW, afterAll.instant())).hasSize(5)
                    .allSatisfy(i -> assertThat(i.location().key()).startsWith(E + "/raw/"));
            assertThat(adapter.listOlderThan(D, BucketRole.TEXT, afterAll.instant())).hasSize(5)
                    .allSatisfy(i -> assertThat(i.location().key()).startsWith(D + "/text/"));
        } finally {
            adapter.listPageSize = null;
        }
    }
    @Test
    void theWhenRequiredChecksumSettingsApplyOnTheWire() throws Exception {
        sent.clear();
        String content = "FICTIONAL checksum probe";
        String sha = sha(content.getBytes(StandardCharsets.UTF_8));
        ObjectLocation location = adapter.locate(B, BucketRole.RAW, ObjectKeys.raw(B, UUID.randomUUID(), sha));
        adapter.put(B, BucketRole.RAW, location, file("c.pdf", content), sha);
        adapter.get(B, BucketRole.RAW, location, dir.resolve("c.out"), sha);
        adapter.delete(B, BucketRole.RAW, location);
        assertThat(sent).hasSize(3);
        SdkHttpRequest put = sent.get(0);
        assertThat(put.method().name()).isEqualTo("PUT");
        assertThat(put.headers().keySet()).noneMatch(h -> h.toLowerCase().startsWith("x-amz-checksum-") || h.equalsIgnoreCase("x-amz-sdk-checksum-algorithm"));
        assertThat(put.firstMatchingHeader("Content-MD5")).isPresent();
        assertThat(put.firstMatchingHeader("x-amz-meta-sha256")).contains(sha);
        assertThat(put.headers().keySet()).noneMatch(h -> h.equalsIgnoreCase("x-amz-acl") || h.equalsIgnoreCase("x-amz-tagging"));
        assertThat(sent.get(1).headers().keySet()).noneMatch(h -> h.equalsIgnoreCase("x-amz-checksum-mode"));
        assertThat(sent.get(2).method().name()).isEqualTo("DELETE");
        assertThat(sent).allSatisfy(r -> assertThat(r.rawQueryParameters().keySet()).doesNotContain("acl", "policy", "versioning", "tagging", "delete"));
        // Path-style addressing: the bucket is the first path segment, not a host label.
        assertThat(put.encodedPath()).startsWith("/autoreliance-raw-ci/");
    }
    @Test
    void anInvalidCredentialIsAccessDeniedAndTheMessageNamesNoCredential() throws Exception {
        StorageCredentials wrong = new StorageCredentials("GKFICTIONAL0000000000000000", "fictional-secret-value-0000000000000000000000");
        try (S3StorageProvider denied = new S3StorageProvider(settings, resolver, t -> wrong)) {
            ObjectLocation location = denied.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), "ab".repeat(32)));
            assertThatThrownBy(() -> denied.head(A, BucketRole.RAW, location)).isInstanceOf(StorageException.AccessDenied.class)
                    .satisfies(e -> assertThat(e.getMessage()).doesNotContain(wrong.accessKeyId(), wrong.secretAccessKey()));
            assertThatThrownBy(() -> denied.listOlderThan(A, BucketRole.RAW, Instant.now())).isInstanceOf(StorageException.AccessDenied.class);
        }
    }
    @Test
    void anUnreachableStoreIsUnavailable() {
        try (S3StorageProvider down = new S3StorageProvider(new StorageSettings(URI.create("http://127.0.0.1:9"), "garage", true), resolver,
                t -> credentials)) {
            ObjectLocation location = down.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), "ab".repeat(32)));
            assertThatThrownBy(() -> down.head(A, BucketRole.RAW, location)).isInstanceOf(StorageException.Unavailable.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo("STORAGE_UNAVAILABLE"));
        }
    }
}
