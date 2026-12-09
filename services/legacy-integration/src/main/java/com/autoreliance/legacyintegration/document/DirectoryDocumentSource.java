package com.autoreliance.legacyintegration.document;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Stream;
/**
 * The Phase 1 document source (task 7.5a): a read-only directory with one subdirectory per tenant, {@code <root>/<tenantId>/}. Every
 * regular {@code .pdf} file below it (any case, at most 16 levels deep) is a document; its key is its path relative to the tenant's
 * directory with {@code /} separators. Symbolic links are neither followed nor listed, so no document comes from outside the tenant's
 * directory, and a tenant's listing never includes another tenant's directory. Compose mounts FICTIONAL fixture PDFs here (task 7.5c); the
 * mount is input only, and stored bytes go to the object store.
 */
public final class DirectoryDocumentSource implements DocumentSource {
    private static final Pattern SOURCE_SYSTEM = Pattern.compile("^[a-z][a-z0-9-]{0,63}$");
    private static final int MAX_DEPTH = 16;
    private final Path root;
    private final String sourceSystem;
    public DirectoryDocumentSource(Path root, String sourceSystem) {
        if (sourceSystem == null || !SOURCE_SYSTEM.matcher(sourceSystem).matches()) {
            throw new IllegalArgumentException("a source system is 1 to 64 lowercase letters, digits, or hyphens, starting with a letter");
        }
        this.root = root.toAbsolutePath().normalize();
        this.sourceSystem = sourceSystem;
    }
    @Override
    public String sourceSystem() {
        return sourceSystem;
    }
    @Override
    public List<SourceDocument> list(UUID tenantId) {
        Path tenantDir = root.resolve(tenantId.toString());
        if (!Files.isDirectory(tenantDir, LinkOption.NOFOLLOW_LINKS)) {
            return List.of();
        }
        List<SourceDocument> documents = new ArrayList<>();
        // No FileVisitOption.FOLLOW_LINKS: a symbolic link to a directory is not entered.
        try (Stream<Path> files = Files.walk(tenantDir, MAX_DEPTH)) {
            for (Path file : files.sorted().toList()) {
                if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || !file.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".pdf")) {
                    continue;
                }
                String key = tenantDir.relativize(file).toString().replace(file.getFileSystem().getSeparator(), "/");
                if (key.isBlank() || !key.equals(key.strip()) || key.length() > 512) {
                    continue; // not a valid source document key; never guessed or rewritten
                }
                documents.add(new SourceDocument(key, file));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("the document directory of tenant " + tenantId + " could not be listed", e);
        }
        return documents;
    }
}
