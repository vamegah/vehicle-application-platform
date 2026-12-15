package com.autoreliance.legacyintegration.storage;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * The layout cache registry, {@code platform/layout-cache-registry.yaml} (tasks 6.15 and 7.17; design "Layout read-back"). Every process
 * that caches the per-tenant storage layout is listed, with the base URL of its {@code admin-cache} port (8081/TCP) and a timeout of at
 * most 2000 ms; a StorageProvider adapter refuses to build for a process that is not listed, so no process can cache the layout without
 * being read back. The file's body is JSON (also YAML) after its {@code #} comment lines; the rules equal the Python parser of
 * data-readiness. Its path is {@code AUTORELIANCE_LAYOUT_CACHE_REGISTRY} (the image sets it); in the source tree it is found by looking
 * upward from the working directory for {@code platform/layout-cache-registry.yaml}. A missing or malformed registry refuses everything.
 */
public final class LayoutCacheRegistry {
    public static final String REGISTRY_ENV = "AUTORELIANCE_LAYOUT_CACHE_REGISTRY";
    /** The process of the legacy-integration adapter. */
    public static final String LEGACY_INTEGRATION = "legacy-integration/storage-adapter";
    private static final Pattern PROCESS = Pattern.compile("^[a-z][a-z0-9-]*/[a-z][a-z0-9-]*$");
    private static final Pattern BASE_URL = Pattern.compile("^http://[a-z0-9.-]+:8081$");
    private static final JsonMapper JSON = JsonMapper.builder().build();
    public record Entry(String process, String baseUrl, int timeoutMs) {
    }
    private final Map<String, Entry> entries;
    private LayoutCacheRegistry(Map<String, Entry> entries) {
        this.entries = Collections.unmodifiableMap(entries);
    }
    public Map<String, Entry> entries() {
        return entries;
    }
    public static LayoutCacheRegistry parse(String text) {
        String body = text.lines().filter(l -> !l.stripLeading().startsWith("#")).collect(Collectors.joining("\n"));
        JsonNode caches;
        try {
            caches = JSON.readTree(body).get("caches");
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("the layout cache registry is not valid JSON");
        }
        if (caches == null || !caches.isArray()) {
            throw new IllegalArgumentException("the layout cache registry has no caches list");
        }
        Map<String, Entry> entries = new LinkedHashMap<>();
        for (JsonNode item : caches) {
            JsonNode process = item.get("process");
            JsonNode baseUrl = item.get("baseUrl");
            JsonNode timeout = item.get("timeoutMs");
            if (process == null || !process.isString() || !PROCESS.matcher(process.asString()).matches() || entries.containsKey(process.asString())) {
                throw new IllegalArgumentException("invalid or repeated process id in the layout cache registry: " + process);
            }
            String id = process.asString();
            if (baseUrl == null || !baseUrl.isString() || !BASE_URL.matcher(baseUrl.asString()).matches()) {
                throw new IllegalArgumentException(id + ": the baseUrl must be the admin-cache port 8081");
            }
            if (timeout == null || !timeout.isInt() || timeout.asInt() <= 0 || timeout.asInt() > 2000) {
                throw new IllegalArgumentException(id + ": timeoutMs must be at most 2000");
            }
            entries.put(id, new Entry(id, baseUrl.asString(), timeout.asInt()));
        }
        return new LayoutCacheRegistry(entries);
    }
    public static LayoutCacheRegistry load(Path file) {
        try {
            return parse(Files.readString(file));
        } catch (IOException e) {
            throw new UncheckedIOException("the layout cache registry could not be read", e);
        }
    }
    /** The registry at {@code AUTORELIANCE_LAYOUT_CACHE_REGISTRY}, or the repository file above the working directory. */
    public static LayoutCacheRegistry load() {
        return load(defaultPath());
    }
    static Path defaultPath() {
        String configured = System.getenv(REGISTRY_ENV);
        if (configured == null) {
            configured = System.getProperty(REGISTRY_ENV);
        }
        if (configured != null && !configured.isBlank()) {
            return Path.of(configured);
        }
        for (Path dir = Path.of("").toAbsolutePath(); dir != null; dir = dir.getParent()) {
            Path candidate = dir.resolve("platform/layout-cache-registry.yaml");
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
        }
        throw new IllegalStateException("no layout cache registry: set " + REGISTRY_ENV);
    }
    /** Refuses to build a StorageProvider adapter for a process that is not on the registry. */
    public static void requireRegistered(String processId) {
        requireRegistered(processId, load());
    }
    public static void requireRegistered(String processId, LayoutCacheRegistry registry) {
        if (processId == null || !registry.entries().containsKey(processId)) {
            throw new IllegalStateException("process " + processId + " is not on the layout cache registry; it may not cache the layout");
        }
    }
}
