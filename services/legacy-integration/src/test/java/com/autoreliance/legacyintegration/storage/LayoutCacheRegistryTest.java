package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
/**
 * Task 7.17: the layout cache registry from Java. The repository registry lists exactly the two Phase 1 caches on the admin-cache port
 * with a 2000 ms timeout; a malformed registry is refused with the rules of the Python parser; the adapter and its initialization refuse
 * to build for a process that is not on the registry; and every construction of the adapter in the Java sources names a registered
 * process (a construction that names another process fails the check).
 */
class LayoutCacheRegistryTest {
    static final Path SERVICE = Path.of("").toAbsolutePath();
    static final Pattern CONSTRUCTION = Pattern.compile("(?:new S3StorageProvider|StorageInitializer\\.initialize)\\(\\s*([^,)]+)");
    @Test
    void theRegistryListsTheTwoPhase1CachesOnTheAdminCachePort() {
        LayoutCacheRegistry registry = LayoutCacheRegistry.load();
        assertThat(registry.entries().keySet()).containsExactly("legacy-integration/storage-adapter", "data-readiness/storage-adapter");
        assertThat(registry.entries().get("legacy-integration/storage-adapter").baseUrl()).isEqualTo("http://legacy-integration:8081");
        assertThat(registry.entries().values()).allMatch(e -> e.baseUrl().endsWith(":8081") && e.timeoutMs() == 2000);
    }
    @Test
    void aMalformedRegistryIsRefused() {
        for (String bad : List.of("{\"caches\": [{\"process\": \"x/y\", \"baseUrl\": \"http://x:8000\", \"timeoutMs\": 2000}]}",
                "{\"caches\": [{\"process\": \"x/y\", \"baseUrl\": \"http://x:8081\", \"timeoutMs\": 5000}]}",
                "{\"caches\": [{\"process\": \"x/y\", \"baseUrl\": \"http://x:8081\", \"timeoutMs\": 2000}, {\"process\": \"x/y\", \"baseUrl\": "
                        + "\"http://x:8081\", \"timeoutMs\": 2000}]}",
                "{\"caches\": [{\"process\": \"Not An Id\", \"baseUrl\": \"http://x:8081\", \"timeoutMs\": 2000}]}",
                "{\"caches\": [{\"process\": \"x/y\", \"baseUrl\": \"http://x:8081\", \"timeoutMs\": \"2000\"}]}", "{}", "not json")) {
            assertThatThrownBy(() -> LayoutCacheRegistry.parse(bad)).as(bad).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(LayoutCacheRegistry.parse("# a comment\n{\"caches\": [{\"process\": \"a/b\", \"baseUrl\": \"http://a:8081\", \"timeoutMs\": 1500}]}")
                .entries()).containsOnlyKeys("a/b");
    }
    @Test
    void theAdapterAndItsInitializationRefuseAnUnregisteredProcess() {
        StorageSettings settings = new StorageSettings(URI.create("http://127.0.0.1:9"), "garage", true);
        LayoutResolver layouts = new LayoutResolver("ci", List.of(), t -> null, Clock.systemUTC());
        for (String process : new String[] {"legacy-integration/other-cache", "data-readiness/storage-adapter-2", "", null}) {
            assertThatThrownBy(() -> new S3StorageProvider(process, settings, layouts, t -> null)).as(String.valueOf(process))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("not on the layout cache registry");
            assertThatThrownBy(() -> StorageInitializer.initialize(process, "ci", List.of(), new StorageSecrets() {
                @Override
                public StorageSettings settings() {
                    throw new AssertionError("nothing is read before the registry check");
                }
                @Override
                public StorageCredentials credential(java.util.UUID tenantId) {
                    return null;
                }
                @Override
                public LayoutResolver.Entry layout(java.util.UUID tenantId) {
                    return null;
                }
            }, (t, r, x) -> false, (l, c, m) -> { }, Clock.systemUTC())).isInstanceOf(IllegalStateException.class);
        }
        try (S3StorageProvider ok = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, settings, layouts, t -> null)) {
            assertThat(ok.processId()).isEqualTo("legacy-integration/storage-adapter");
        }
    }
    static List<String> unregisteredConstructions(List<Path> sources, LayoutCacheRegistry registry) throws Exception {
        List<String> offenders = new ArrayList<>();
        for (Path source : sources) {
            String text = Files.readString(source);
            Matcher m = CONSTRUCTION.matcher(text);
            while (m.find()) {
                String argument = m.group(1).strip();
                if (argument.startsWith("String ") || source.getFileName().toString().equals("LayoutCacheRegistryTest.java")) {
                    continue; // a declaration, not a construction; this test's own negative cases
                }
                boolean registered = argument.equals("LayoutCacheRegistry.LEGACY_INTEGRATION") || argument.equals("processId")
                        || (argument.startsWith("\"") && registry.entries().containsKey(argument.replace("\"", "")));
                if (!registered) {
                    offenders.add(SERVICE.relativize(source) + ": " + argument);
                }
            }
        }
        return offenders;
    }
    @Test
    void everyJavaConstructionOfTheAdapterNamesARegisteredProcess() throws Exception {
        List<Path> sources;
        try (Stream<Path> s = Files.walk(SERVICE.resolve("src"))) {
            sources = s.filter(p -> p.toString().endsWith(".java")).toList();
        }
        LayoutCacheRegistry registry = LayoutCacheRegistry.load();
        assertThat(unregisteredConstructions(sources, registry)).isEmpty();
        // The check fails for a construction in an unregistered process.
        Path fixture = Files.createTempFile("UnregisteredAdapter", ".java");
        try {
            Files.writeString(fixture, "class X { Object a = new S3StorageProvider(\"reporting/storage-adapter\", s, l, c); }");
            assertThat(unregisteredConstructions(List.of(fixture), registry)).hasSize(1);
        } finally {
            Files.deleteIfExists(fixture);
        }
    }
}
