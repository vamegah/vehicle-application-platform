package com.autoreliance.legacyintegration.layoutchange;
import static org.assertj.core.api.Assertions.assertThat;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
/**
 * Task 7.14 repository checks: the layout-change scaffolding is wired into nothing. No compiled main class outside
 * {@code layoutchange/} references the package (so the adapter of task 7.7, the storage configuration, and every request path never reach
 * {@link DualWriteStorage}); no class of the package is a Spring bean or configuration; and no configuration value or profile in the
 * service resources, the platform files, or the workflows names it.
 */
class LayoutChangeIsolationTest {
    static final Path SERVICE = Path.of("").toAbsolutePath();
    static final Path REPO = SERVICE.getParent().getParent();
    static final Path CLASSES = SERVICE.resolve("target/classes/com/autoreliance/legacyintegration");
    static final Path SOURCES = SERVICE.resolve("src/main/java/com/autoreliance/legacyintegration");
    static final String PACKAGE = "com/autoreliance/legacyintegration/layoutchange/";
    static List<Path> files(Path root, String suffix) throws Exception {
        try (Stream<Path> s = Files.walk(root)) {
            return s.filter(Files::isRegularFile).filter(p -> p.toString().endsWith(suffix)).toList();
        }
    }
    @Test
    void noCompiledClassOutsideThePackageReferencesIt() throws Exception {
        List<Path> classes = files(CLASSES, ".class");
        assertThat(classes).isNotEmpty();
        assertThat(classes).anyMatch(p -> p.toString().replace('\\', '/').contains("/layoutchange/DualWriteStorage.class"));
        List<String> offenders = new ArrayList<>();
        for (Path c : classes) {
            if (c.startsWith(CLASSES.resolve("layoutchange"))) {
                continue;
            }
            String bytes = new String(Files.readAllBytes(c), StandardCharsets.ISO_8859_1);
            if (bytes.contains(PACKAGE) || bytes.contains("com.autoreliance.legacyintegration.layoutchange")) {
                offenders.add(CLASSES.relativize(c).toString());
            }
        }
        assertThat(offenders).isEmpty();
    }
    @Test
    void theStoragePackageNeverReachesThePort() throws Exception {
        // The adapter of task 7.7 and its configuration: no reference to the port in source or bytecode, so no request path can call it.
        for (String pkg : List.of("storage", "storageconfig", "document", "extraction", "reaper", "web")) {
            for (Path c : files(CLASSES.resolve(pkg), ".class")) {
                String bytes = new String(Files.readAllBytes(c), StandardCharsets.ISO_8859_1);
                assertThat(bytes).as(c.toString()).doesNotContain("DualWriteStorage").doesNotContain("LayoutChangeTransitions");
            }
        }
    }
    @Test
    void noClassOfThePackageIsASpringBeanOrConfiguration() throws Exception {
        Pattern spring = Pattern.compile("@(Component|Service|Repository|Configuration|Bean|ConditionalOn\\w+|Scheduled|RestController|Controller)\\b"
                + "|import org\\.springframework");
        for (Path source : files(SOURCES.resolve("layoutchange"), ".java")) {
            assertThat(spring.matcher(Files.readString(source)).find()).as(source.toString()).isFalse();
        }
    }
    @Test
    void noConfigurationValueOrProfileEnablesIt() throws Exception {
        Pattern key = Pattern.compile("(?i)layout[-_.]?change|dual[-_.]?write|layoutchange");
        // The service's configuration files (the SQL migrations are schema, not configuration: a comment there names the 7.12 refusal).
        List<Path> configuration = new ArrayList<>(files(SERVICE.resolve("src/main/resources"), "").stream()
                .filter(p -> p.getFileName().toString().matches("application.*\\.(ya?ml|properties)")).toList());
        assertThat(configuration).isNotEmpty();
        for (String dir : List.of("platform", ".github")) {
            configuration.addAll(files(REPO.resolve(dir), "").stream().filter(p -> !p.toString().endsWith(".md") && !p.toString().endsWith(".py")
                    && !p.toString().contains("fixtures")).toList());
        }
        List<String> offenders = new ArrayList<>();
        for (Path f : configuration) {
            if (f.toString().endsWith(".pdf") || Files.size(f) > 2_000_000) {
                continue;
            }
            if (key.matcher(Files.readString(f, StandardCharsets.ISO_8859_1)).find()) {
                offenders.add(REPO.relativize(f).toString());
            }
        }
        assertThat(offenders).isEmpty();
    }
}
