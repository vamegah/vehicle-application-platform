package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
/**
 * Task 7.7 repository test (no database, no Docker): no production code path writes PDF bytes to a database (ADR-012). PDF and text bytes
 * go to the object store only, through the StorageProvider port; PostgreSQL holds metadata and the object URI. The schema side (no
 * {@code bytea}, {@code oid}, or {@code lo} column, no large object) is asserted against the migrated database by LegacyIntegrationSchemaTest.
 */
class NoDocumentBytesInDatabaseTest {
    static final Path SERVICE = Path.of("").toAbsolutePath();
    static final Path MAIN = SERVICE.resolve("src/main");
    static final Path STORAGE = MAIN.resolve("java/com/autoreliance/legacyintegration/storage");
    /** JDBC and SQL forms that put binary content into a database. */
    static final List<Pattern> BINARY_WRITES = List.of(
            Pattern.compile("\\.setBytes\\s*\\("), Pattern.compile("\\.setBinaryStream\\s*\\("), Pattern.compile("\\.setBlob\\s*\\("),
            Pattern.compile("createBlob\\s*\\("), Pattern.compile("SqlLobValue|LobHandler|LobCreator"), Pattern.compile("LargeObject"),
            Pattern.compile("(?i)\\bbytea\\b"), Pattern.compile("(?i)\\blo_(import|from_bytea|put|create)\\b"), Pattern.compile("(?i)\\boid\\s+(NOT\\s+)?NULL"));
    static List<Path> files(Path root, String regex) throws Exception {
        try (Stream<Path> all = Files.walk(root)) {
            return all.filter(Files::isRegularFile).filter(p -> p.toString().matches(regex)).toList();
        }
    }
    @Test
    void noProductionSourceOrMigrationWritesBinaryContentToTheDatabase() throws Exception {
        List<String> offenders = new ArrayList<>();
        for (Path f : files(MAIN, ".*\\.(java|sql)$")) {
            List<String> lines = Files.readAllLines(f);
            for (int i = 0; i < lines.size(); i++) {
                String line = lines.get(i);
                if (line.strip().startsWith("--") || line.strip().startsWith("*") || line.strip().startsWith("//")) {
                    continue; // comments that explain the rule
                }
                for (Pattern p : BINARY_WRITES) {
                    if (p.matcher(line).find()) {
                        offenders.add(SERVICE.relativize(f) + ":" + (i + 1) + ": " + line.strip());
                    }
                }
            }
        }
        assertThat(offenders).isEmpty();
        assertThat(files(MAIN, ".*\\.sql$")).isNotEmpty();
    }
    @Test
    void theStoragePackageNeverTouchesTheDatabase() throws Exception {
        List<String> offenders = new ArrayList<>();
        for (Path f : files(STORAGE, ".*\\.java$")) {
            String text = Files.readString(f);
            for (String db : List.of("java.sql", "javax.sql", "org.springframework.jdbc", "LegacyIntegrationPersistence", "TenantTransactions")) {
                if (text.contains(db)) {
                    offenders.add(SERVICE.relativize(f) + ": " + db);
                }
            }
        }
        assertThat(offenders).isEmpty();
        assertThat(files(STORAGE, ".*S3StorageProvider\\.java$")).hasSize(1);
    }
}
