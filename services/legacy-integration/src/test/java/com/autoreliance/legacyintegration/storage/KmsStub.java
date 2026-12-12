package com.autoreliance.legacyintegration.storage;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
/**
 * A local AWS KMS stub for the encryption guard tests (task 7.10), on the JDK HTTP server and speaking the KMS JSON 1.1 protocol for
 * {@code DescribeKey} only. Each known key answers with its state and ARN; an unknown key answers {@code NotFoundException}; a key in
 * {@link #slow} answers after the given delay. All key ARNs are fictional (account 000000000000).
 */
final class KmsStub implements AutoCloseable {
    private static final Pattern KEY_ID = Pattern.compile("\"KeyId\"\\s*:\\s*\"([^\"]*)\"");
    /** Key id as sent, mapped to the ARN and state the stub answers with. */
    final Map<String, String[]> keys = new ConcurrentHashMap<>();
    final Map<String, Duration> slow = new ConcurrentHashMap<>();
    /** The {@code X-Amz-Target} and key id of every request. */
    final List<String> requests = new CopyOnWriteArrayList<>();
    private final HttpServer server;
    KmsStub() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String target = exchange.getRequestHeaders().getFirst("X-Amz-Target");
            Matcher m = KEY_ID.matcher(body);
            String keyId = m.find() ? m.group(1) : "";
            requests.add(target + " " + keyId);
            Duration delay = slow.get(keyId);
            if (delay != null) {
                try {
                    Thread.sleep(delay.toMillis());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            String[] key = keys.get(keyId);
            int status;
            String answer;
            if (!"TrentService.DescribeKey".equals(target)) {
                status = 400;
                answer = "{\"__type\":\"UnsupportedOperationException\",\"message\":\"fictional stub\"}";
            } else if (key == null) {
                status = 400;
                answer = "{\"__type\":\"NotFoundException\",\"message\":\"Key '" + keyId + "' does not exist\"}";
            } else {
                status = 200;
                answer = "{\"KeyMetadata\":{\"AWSAccountId\":\"000000000000\",\"KeyId\":\"" + key[0].substring(key[0].lastIndexOf('/') + 1)
                        + "\",\"Arn\":\"" + key[0] + "\",\"KeyState\":\"" + key[1] + "\",\"Enabled\":" + "Enabled".equals(key[1])
                        + ",\"KeyUsage\":\"ENCRYPT_DECRYPT\",\"KeySpec\":\"SYMMETRIC_DEFAULT\"}}";
            }
            byte[] bytes = answer.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.1");
            try {
                exchange.sendResponseHeaders(status, bytes.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(bytes);
                }
            } catch (IOException e) {
                // the client gave up (timeout test)
            }
        });
        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
        server.start();
    }
    static String arn(String id) {
        return "arn:aws:kms:eu-central-1:000000000000:key/" + id;
    }
    /** Registers an enabled key under its ARN. */
    String enabled(String id) {
        keys.put(arn(id), new String[] {arn(id), "Enabled"});
        return arn(id);
    }
    URI endpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }
    EncryptionSettings settings(Duration timeout) {
        return new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, endpoint(), "eu-central-1", timeout);
    }
    @Override
    public void close() {
        server.stop(0);
    }
}
