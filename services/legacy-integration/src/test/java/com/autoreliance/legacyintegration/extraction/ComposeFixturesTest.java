package com.autoreliance.legacyintegration.extraction;
import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
/**
 * Task 7.5c (no Docker): the FICTIONAL compose fixture PDFs under platform/fixtures/documents/ (written by
 * platform/tests/fictional_pdf.py) parse with the real PDFBox extractor within the default limits, one page each, and their text keeps the
 * line format the data-readiness document parser reads (VIN, model year, trim).
 */
class ComposeFixturesTest {
    static final Path FIXTURES = Path.of("").toAbsolutePath().getParent().getParent().resolve("platform/fixtures/documents");
    @Test
    void everyComposeFixtureExtractsWithItsLines() throws Exception {
        List<Path> pdfs;
        try (Stream<Path> files = Files.walk(FIXTURES)) {
            // Task 7.13: a transient onboarding-smoke document of scripts/verify-tenant-onboarding is not a fixture.
            pdfs = files.filter(p -> p.toString().endsWith(".pdf") && !p.toString().contains("onboarding-smoke")).sorted().toList();
        }
        assertThat(pdfs).hasSize(2);
        PdfBoxTextExtractor extractor = new PdfBoxTextExtractor();
        for (Path pdf : pdfs) {
            PdfTextExtractor.Extracted extracted = extractor.extract(pdf, ExtractionSettings.DEFAULTS);
            assertThat(extracted.pageCount()).isEqualTo(1);
            String text = extracted.text().replace("\r\n", "\n");
            assertThat(text).as(pdf.toString()).contains("FICTIONAL service bulletin").contains("(seed data, not real)")
                    .containsPattern("(?m)^VIN: [A-HJ-NPR-Z0-9]{17}$").contains("\nModel year: 2027\n").containsPattern("(?m)^Trim: FICT-TRIM-SEED-[AB]1$");
        }
    }
}
