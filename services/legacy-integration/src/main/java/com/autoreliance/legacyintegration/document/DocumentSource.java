package com.autoreliance.legacyintegration.document;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
/**
 * Where document discovery finds a tenant's PDFs (task 7.5a, ADR-008). The source names its source system (the {@code sourceSystem} of
 * {@code document.text.extracted} and the first segment of its {@code naturalKey}) and lists each document with its key in the source
 * (SOURCE_DOC_KEY) and a readable file. A source only reads; it never writes, moves, or deletes a document.
 */
public interface DocumentSource {
    String sourceSystem();
    /** The tenant's documents, in a stable order; an empty list when the tenant has none. */
    List<SourceDocument> list(UUID tenantId);
    /** One document: its key in the source (1 to 512 characters, trimmed) and the file holding its bytes. */
    record SourceDocument(String sourceDocumentKey, Path file) {
        public SourceDocument {
            if (sourceDocumentKey == null || sourceDocumentKey.isBlank() || !sourceDocumentKey.equals(sourceDocumentKey.strip())
                    || sourceDocumentKey.length() > 512) {
                throw new IllegalArgumentException("a source document key is 1 to 512 characters without surrounding whitespace");
            }
        }
    }
}
