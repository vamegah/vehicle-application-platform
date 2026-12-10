package com.autoreliance.legacyintegration.extraction;
import java.nio.file.Path;
/**
 * Extracts the text of one PDF file within the limits (task 7.5b). Runs only on an extraction-pool thread. An interrupt (the per-document
 * timeout) ends the extraction as soon as the implementation notices it.
 */
public interface PdfTextExtractor {
    record Extracted(String text, int pageCount) {
    }
    Extracted extract(Path pdf, ExtractionSettings limits) throws ExtractionFailure, InterruptedException;
    /** The extractorVersion of the event and the dead-letter record, for example {@code pdfbox-3.0.8}. */
    String version();
}
