package com.autoreliance.legacyintegration.document;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
/** Task 7.5a unit tests (no Docker) of the directory document source. All files are fictional. */
class DirectoryDocumentSourceTest {
    static final UUID A = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID B = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    @TempDir
    Path root;
    @Test
    void everyPdfBelowTheTenantsDirectoryIsADocumentKeyedByItsRelativePath() throws Exception {
        Path a = Files.createDirectories(root.resolve(A.toString()).resolve("specs/ecu"));
        Files.writeString(a.resolve("brake-controller.pdf"), "FICTIONAL");
        Files.writeString(root.resolve(A.toString()).resolve("Release Notes.PDF"), "FICTIONAL");
        Files.writeString(root.resolve(A.toString()).resolve("notes.txt"), "not a pdf");
        Files.createDirectories(root.resolve(A.toString()).resolve("empty-dir.pdf"));
        Files.createDirectories(root.resolve(B.toString()));
        Files.writeString(root.resolve(B.toString()).resolve("other-tenant.pdf"), "FICTIONAL");
        DirectoryDocumentSource source = new DirectoryDocumentSource(root, "fictional-dms");
        assertThat(source.sourceSystem()).isEqualTo("fictional-dms");
        assertThat(source.list(A)).extracting(DocumentSource.SourceDocument::sourceDocumentKey)
                .containsExactly("Release Notes.PDF", "specs/ecu/brake-controller.pdf");
        assertThat(source.list(A)).allSatisfy(d -> assertThat(d.file()).startsWith(root.resolve(A.toString())));
        assertThat(source.list(B)).extracting(DocumentSource.SourceDocument::sourceDocumentKey).containsExactly("other-tenant.pdf");
    }
    @Test
    void aTenantWithoutADirectoryHasNoDocuments() {
        assertThat(new DirectoryDocumentSource(root, "fictional-dms").list(A)).isEmpty();
    }
    @Test
    void theSourceSystemAndTheKeyAreValidated() {
        for (String bad : new String[] {"", "Fictional", "1dms", "dms|x", "a".repeat(65)}) {
            assertThatThrownBy(() -> new DirectoryDocumentSource(root, bad)).isInstanceOf(IllegalArgumentException.class);
        }
        for (String bad : new String[] {"", " x", "x ", "a".repeat(513)}) {
            assertThatThrownBy(() -> new DocumentSource.SourceDocument(bad, root)).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
