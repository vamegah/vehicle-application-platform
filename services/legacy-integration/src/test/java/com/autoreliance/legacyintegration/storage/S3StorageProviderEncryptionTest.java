package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
/**
 * Task 7.10: SSE-KMS on the wire, against a local S3 stub on the JDK HTTP server. Under sse-kms every put sends
 * {@code x-amz-server-side-encryption: aws:kms} and the tenant's key id; a store that confirms both is accepted; a store that "forgets"
 * the encryption (no header, AES256, or another key) gets the object deleted and the put fails with STORAGE_ENCRYPTION_NOT_APPLIED; a
 * tenant whose key did not resolve is refused with KMS_KEY_UNRESOLVED before the credential is read or any request is sent. Under mode
 * none no encryption header is sent. Fictional tenants, keys, and credentials only.
 */
class S3StorageProviderEncryptionTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final String KEY_A = KmsStub.arn("aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa");
    static final String OTHER_KEY = KmsStub.arn("cccccccc-3333-4333-8333-cccccccccccc");
    /** One line per request: method, path, and the two SSE request headers. */
    final List<String> requests = new CopyOnWriteArrayList<>();
    /** The SSE headers the stub answers a put with: {algorithm, key id}; null entries are omitted. */
    final AtomicReference<String[]> answer = new AtomicReference<>();
    final AtomicInteger credentialReads = new AtomicInteger();
    HttpServer server;
    LayoutResolver layouts;
    StorageSettings settings;
    @TempDir
    Path dir;
    Path file;
    String sha;
    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            String sse = exchange.getRequestHeaders().getFirst("x-amz-server-side-encryption");
            String key = exchange.getRequestHeaders().getFirst("x-amz-server-side-encryption-aws-kms-key-id");
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath() + " sse=" + sse + " key=" + key);
            int status = 200;
            if ("PUT".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("ETag", "\"fictional\"");
                String[] a = answer.get();
                if (a == null) {
                    a = new String[] {sse, key};
                }
                if (a[0] != null) {
                    exchange.getResponseHeaders().set("x-amz-server-side-encryption", a[0]);
                }
                if (a[1] != null) {
                    exchange.getResponseHeaders().set("x-amz-server-side-encryption-aws-kms-key-id", a[1]);
                }
            } else if ("DELETE".equals(exchange.getRequestMethod())) {
                status = 204;
            }
            try {
                exchange.sendResponseHeaders(status, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();
        settings = new StorageSettings(URI.create("http://127.0.0.1:" + server.getAddress().getPort()), "eu-central-1", true);
        layouts = new LayoutResolver("dev", List.of(A, B), t -> null, Clock.systemUTC());
        file = Files.writeString(dir.resolve("fictional.txt"), "fictional extracted text");
        sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
    }
    @AfterEach
    void tearDown() {
        server.stop(0);
    }
    S3StorageProvider provider(TenantKeys keys) {
        return new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, settings, layouts, t -> {
            credentialReads.incrementAndGet();
            return new StorageCredentials("FICTIONAL-KEY", "FICTIONAL-SECRET");
        }, keys);
    }
    static TenantKeys sseKms(Map<UUID, String> keys) {
        return new TenantKeys(new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null, null,
                Duration.ofSeconds(5)), keys);
    }
    ObjectLocation location(S3StorageProvider p, UUID tenant) {
        return p.locate(tenant, BucketRole.TEXT, ObjectKeys.text(tenant, UUID.nameUUIDFromBytes("fictional".getBytes(StandardCharsets.UTF_8)), sha));
    }
    @Test
    void everyPutUnderSseKmsSendsAwsKmsWithTheTenantsKey() {
        try (S3StorageProvider p = provider(sseKms(Map.of(A, KEY_A)))) {
            ObjectLocation l = location(p, A);
            ObjectInfo info = p.put(A, BucketRole.TEXT, l, file, sha);
            assertThat(info.sha256()).isEqualTo(sha);
            assertThat(requests).containsExactly("PUT /" + l.bucket() + "/" + l.key() + " sse=aws:kms key=" + KEY_A);
        }
    }
    @Test
    void aStoreThatForgetsTheEncryptionGetsTheObjectDeletedAndThePutFails() {
        String[][] forgetful = {{null, null}, {"AES256", null}, {"aws:kms", null}, {"aws:kms", OTHER_KEY}};
        for (String[] a : forgetful) {
            requests.clear();
            answer.set(a);
            try (S3StorageProvider p = provider(sseKms(Map.of(A, KEY_A)))) {
                ObjectLocation l = location(p, A);
                assertThatThrownBy(() -> p.put(A, BucketRole.TEXT, l, file, sha)).as("%s %s", a[0], a[1])
                        .isInstanceOf(StorageException.EncryptionNotApplied.class)
                        .satisfies(e -> {
                            assertThat(((StorageException) e).code()).isEqualTo("STORAGE_ENCRYPTION_NOT_APPLIED");
                            assertThat(e.getMessage()).doesNotContain("arn:aws:kms");
                        });
                assertThat(requests).containsExactly("PUT /" + l.bucket() + "/" + l.key() + " sse=aws:kms key=" + KEY_A,
                        "DELETE /" + l.bucket() + "/" + l.key() + " sse=null key=null");
            }
        }
    }
    @Test
    void aTenantWhoseKeyDidNotResolveIsRefusedWithZeroRequests() {
        try (S3StorageProvider p = provider(sseKms(Map.of(A, KEY_A)))) {
            ObjectLocation l = location(p, B);
            assertThatThrownBy(() -> p.put(B, BucketRole.TEXT, l, file, sha)).isInstanceOf(StorageException.Refused.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo("KMS_KEY_UNRESOLVED"));
        }
        assertThat(requests).isEmpty();
        assertThat(credentialReads).hasValue(0);
    }
    @Test
    void modeNoneSendsNoEncryptionHeader() {
        try (S3StorageProvider p = provider(TenantKeys.NONE)) {
            ObjectLocation l = location(p, A);
            p.put(A, BucketRole.TEXT, l, file, sha);
            assertThat(requests).containsExactly("PUT /" + l.bucket() + "/" + l.key() + " sse=null key=null");
        }
    }
}
