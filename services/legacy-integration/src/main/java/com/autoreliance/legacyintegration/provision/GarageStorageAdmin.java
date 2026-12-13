package com.autoreliance.legacyintegration.provision;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@link StorageAdmin} over the Garage admin API v2 (task 7.12b), the same API and the same check-before-create order as the compose
 * bootstrap ({@code platform/garage/bootstrap.sh}): {@code GetBucketInfo} then {@code CreateBucket}; {@code ListKeys} by name then
 * {@code CreateKey} (Garage generates the key) or {@code GetKeyInfo} with the secret; {@code AllowBucketKey} and {@code DenyBucketKey}.
 * The bearer token is the admin token from {@code kv/platform/storage/admin}. An error names the endpoint and the status, never a body
 * that could hold a secret.
 */
public final class GarageStorageAdmin implements StorageAdmin {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private final URI api;
    private final String token;
    private final Duration timeout;
    private final HttpClient http;
    private final Map<String, String> bucketIds = new HashMap<>();
    public GarageStorageAdmin(URI adminUrl, String token, Duration timeout) {
        if (adminUrl == null || token == null || token.isBlank()) {
            throw new IllegalArgumentException("the Garage admin URL and token are required");
        }
        String base = adminUrl.toString();
        this.api = URI.create((base.endsWith("/") ? base : base + "/") + "v2/");
        this.token = token;
        this.timeout = timeout;
        this.http = HttpClient.newBuilder().connectTimeout(timeout).build();
    }
    @Override
    public boolean ensureBucket(String name) {
        JsonNode found = get("GetBucketInfo?globalAlias=" + encode(name));
        if (found != null) {
            bucketIds.put(name, text(found, "id", "GetBucketInfo"));
            return false;
        }
        ObjectNode body = JSON.createObjectNode().put("globalAlias", name);
        bucketIds.put(name, text(post("CreateBucket", body), "id", "CreateBucket"));
        return true;
    }
    @Override
    public Key ensureKey(String name) {
        JsonNode keys = get("ListKeys");
        if (keys == null || !keys.isArray()) {
            throw new IllegalStateException("garage admin: ListKeys did not answer a list");
        }
        List<String> ids = new ArrayList<>();
        for (JsonNode k : keys) {
            if (name.equals(k.path("name").asString(null))) {
                ids.add(text(k, "id", "ListKeys"));
            }
        }
        if (ids.size() > 1) {
            throw new IllegalStateException("garage admin: more than one key is named " + name);
        }
        if (ids.size() == 1) {
            JsonNode info = get("GetKeyInfo?id=" + encode(ids.get(0)) + "&showSecretKey=true");
            if (info == null) {
                throw new IllegalStateException("garage admin: the key named " + name + " disappeared");
            }
            return new Key(text(info, "accessKeyId", "GetKeyInfo"), text(info, "secretAccessKey", "GetKeyInfo"), false);
        }
        JsonNode created = post("CreateKey", JSON.createObjectNode().put("name", name));
        return new Key(text(created, "accessKeyId", "CreateKey"), text(created, "secretAccessKey", "CreateKey"), true);
    }
    @Override
    public void grant(String bucket, String accessKeyId, boolean read, boolean write) {
        String bucketId = bucketIds.get(bucket);
        if (bucketId == null) {
            JsonNode found = get("GetBucketInfo?globalAlias=" + encode(bucket));
            if (found == null) {
                throw new IllegalStateException("garage admin: no bucket " + bucket);
            }
            bucketId = text(found, "id", "GetBucketInfo");
            bucketIds.put(bucket, bucketId);
        }
        // Allow sets the flags that are true; Deny removes the flags that are true. Both are idempotent.
        if (read || write) {
            post("AllowBucketKey", permissions(bucketId, accessKeyId, read, write, false));
        }
        post("DenyBucketKey", permissions(bucketId, accessKeyId, !read, !write, true));
    }
    private static ObjectNode permissions(String bucketId, String keyId, boolean read, boolean write, boolean owner) {
        ObjectNode body = JSON.createObjectNode().put("bucketId", bucketId).put("accessKeyId", keyId);
        body.putObject("permissions").put("read", read).put("write", write).put("owner", owner);
        return body;
    }
    /** The answer of a GET, or null on 404. */
    private JsonNode get(String endpoint) {
        HttpResponse<byte[]> r = send(HttpRequest.newBuilder(api.resolve(endpoint)).GET(), endpoint);
        if (r.statusCode() == 404) {
            return null;
        }
        return parse(r, endpoint);
    }
    private JsonNode post(String endpoint, ObjectNode body) {
        HttpResponse<byte[]> r = send(HttpRequest.newBuilder(api.resolve(endpoint)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body))), endpoint);
        return parse(r, endpoint);
    }
    private HttpResponse<byte[]> send(HttpRequest.Builder request, String endpoint) {
        try {
            return http.send(request.header("Authorization", "Bearer " + token).timeout(timeout).build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException e) {
            throw new IllegalStateException("garage admin: " + name(endpoint) + " could not be reached (" + e.getClass().getSimpleName() + ")");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("garage admin: interrupted");
        }
    }
    private static JsonNode parse(HttpResponse<byte[]> r, String endpoint) {
        if (r.statusCode() / 100 != 2) {
            throw new IllegalStateException("garage admin: " + name(endpoint) + " answered " + r.statusCode());
        }
        return r.body().length == 0 ? JSON.createObjectNode() : JSON.readTree(r.body());
    }
    private static String text(JsonNode node, String field, String endpoint) {
        String value = node.path(field).asString(null);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("garage admin: " + endpoint + " answered no " + field);
        }
        return value;
    }
    private static String name(String endpoint) {
        int q = endpoint.indexOf('?');
        return q < 0 ? endpoint : endpoint.substring(0, q);
    }
    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
