package com.autoreliance.legacyintegration.layoutchange;
import static org.assertj.core.api.Assertions.assertThat;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
/**
 * Task 7.16 repository checks of the migration skeleton: no class of the layout-change package deletes anything or is scheduled. Neither
 * the source nor the compiled classes reference {@code DeleteObject}, {@code deleteObject}, or {@code DeleteObjects}, nor the AWS SDK at
 * all, and no source carries {@code @Scheduled}; and nothing in compose or the workflows runs the job.
 */
class LayoutMigrateSafetyTest {
    static final Path SERVICE = Path.of("").toAbsolutePath();
    static final Path REPO = SERVICE.getParent().getParent();
    static final Path SOURCES = SERVICE.resolve("src/main/java/com/autoreliance/legacyintegration/layoutchange");
    static final Path CLASSES = SERVICE.resolve("target/classes/com/autoreliance/legacyintegration/layoutchange");
    static final Pattern DELETE = Pattern.compile("(?i)DeleteObjects?|deleteObject|software/amazon/awssdk|software\\.amazon\\.awssdk");
    static List<Path> files(Path root, String suffix) throws Exception {
        try (Stream<Path> s = Files.walk(root)) {
            return s.filter(p -> p.toString().endsWith(suffix)).toList();
        }
    }
    @Test
    void theJobHasNoDeleteCallAndNoObjectStoreClient() throws Exception {
        List<Path> sources = files(SOURCES, ".java");
        assertThat(sources).anyMatch(p -> p.getFileName().toString().equals("LayoutMigrateCommand.java"));
        for (Path source : sources) {
            assertThat(DELETE.matcher(Files.readString(source)).find()).as(source.toString()).isFalse();
        }
        List<Path> classes = files(CLASSES, ".class");
        assertThat(classes).anyMatch(p -> p.getFileName().toString().equals("LayoutMigrateCommand.class"));
        for (Path c : classes) {
            assertThat(DELETE.matcher(new String(Files.readAllBytes(c), StandardCharsets.ISO_8859_1)).find()).as(c.toString()).isFalse();
        }
    }
    @Test
    void theJobIsNotScheduledOrRunAnywhere() throws Exception {
        for (Path source : files(SOURCES, ".java")) {
            assertThat(Files.readString(source)).as(source.toString()).doesNotContain("@Scheduled").doesNotContain("Scheduler")
                    .doesNotContain("ScheduledExecutorService");
        }
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        assertThat(compose).doesNotContain("LayoutMigrateCommand").doesNotContain("layout-migrate");
        for (Path workflow : files(REPO.resolve(".github/workflows"), ".yml")) {
            assertThat(Files.readString(workflow)).as(workflow.toString()).doesNotContain("LayoutMigrateCommand");
        }
    }
}
