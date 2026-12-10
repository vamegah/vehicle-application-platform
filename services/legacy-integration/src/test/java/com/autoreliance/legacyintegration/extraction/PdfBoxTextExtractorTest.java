package com.autoreliance.legacyintegration.extraction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
/**
 * Task 7.5b fixture-based unit tests (no Docker) of the PDFBox extractor: the text of a fixture matches; each limit and each poison kind
 * gives its contract failure reason; an interrupt stops the extraction. All fixtures are fictional and generated at test time.
 */
class PdfBoxTextExtractorTest {
    final PdfBoxTextExtractor extractor = new PdfBoxTextExtractor();
    final ExtractionSettings limits = ExtractionSettings.DEFAULTS;
    @TempDir
    Path dir;
    static ExtractionFailure.Reason reasonOf(ThrowingRun run) {
        try {
            run.run();
        } catch (ExtractionFailure f) {
            return f.reason();
        } catch (Exception e) {
            throw new AssertionError("not an extraction failure", e);
        }
        throw new AssertionError("no failure");
    }
    interface ThrowingRun {
        void run() throws Exception;
    }
    @Test
    void theTextOfAFixtureMatchesWithItsPageCountAndVersion() throws Exception {
        Path pdf = PdfFixtures.pdf(dir.resolve("spec.pdf"), List.of(List.of("FICTIONAL brake controller specification", "Revision C, caf\u00e9 \u20ac 12"),
                List.of("Second page: torque limit 40 Nm")));
        PdfTextExtractor.Extracted extracted = extractor.extract(pdf, limits);
        assertThat(extracted.pageCount()).isEqualTo(2);
        assertThat(extracted.text().replace("\r\n", "\n")).contains("FICTIONAL brake controller specification\nRevision C, caf\u00e9 \u20ac 12")
                .contains("Second page: torque limit 40 Nm");
        assertThat(extractor.version()).isEqualTo("pdfbox-3.0.8");
    }
    @Test
    void eachLimitAndPoisonKindHasItsReason() throws Exception {
        Path normal = PdfFixtures.text(dir.resolve("normal.pdf"), "FICTIONAL normal text");
        assertThat(reasonOf(() -> extractor.extract(normal, limits.withLimits(Files.size(normal) - 1, 500, 1_000))))
                .isEqualTo(ExtractionFailure.Reason.TOO_LARGE);
        Path many = PdfFixtures.pages(dir.resolve("many.pdf"), 6);
        assertThat(reasonOf(() -> extractor.extract(many, limits.withLimits(26_214_400L, 5, 16_777_216L)))).isEqualTo(ExtractionFailure.Reason.TOO_MANY_PAGES);
        assertThat(extractor.extract(many, limits.withLimits(26_214_400L, 6, 16_777_216L)).pageCount()).isEqualTo(6);
        List<String> lines = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            lines.add("FICTIONAL line " + i + " of a long text block");
        }
        Path long_ = PdfFixtures.pdf(dir.resolve("long.pdf"), List.of(lines));
        assertThat(reasonOf(() -> extractor.extract(long_, limits.withLimits(26_214_400L, 500, 200)))).isEqualTo(ExtractionFailure.Reason.TEXT_TOO_LARGE);
        assertThat(reasonOf(() -> extractor.extract(PdfFixtures.corrupt(dir.resolve("corrupt.pdf")), limits))).isEqualTo(ExtractionFailure.Reason.CORRUPT);
        Files.writeString(dir.resolve("not-a-pdf.pdf"), "FICTIONAL plain text, not a PDF");
        assertThat(reasonOf(() -> extractor.extract(dir.resolve("not-a-pdf.pdf"), limits))).isEqualTo(ExtractionFailure.Reason.CORRUPT);
        assertThat(reasonOf(() -> extractor.extract(PdfFixtures.encrypted(dir.resolve("user.pdf"), "fictional-user"), limits)))
                .isEqualTo(ExtractionFailure.Reason.ENCRYPTED);
        // Owner-only encryption opens with an empty user password; it is refused all the same.
        assertThat(reasonOf(() -> extractor.extract(PdfFixtures.encrypted(dir.resolve("owner.pdf"), ""), limits)))
                .isEqualTo(ExtractionFailure.Reason.ENCRYPTED);
    }
    @Test
    void aFailureDetailNeverHoldsDocumentContent() throws Exception {
        Path long_ = PdfFixtures.text(dir.resolve("secret.pdf"), "FICTIONAL-CONTENT-MARKER " + "x".repeat(300));
        try {
            extractor.extract(long_, limits.withLimits(26_214_400L, 500, 100));
            throw new AssertionError("no failure");
        } catch (ExtractionFailure f) {
            assertThat(f.detail()).doesNotContain("FICTIONAL-CONTENT-MARKER");
        }
    }
    @Test
    void anInterruptStopsTheExtraction() throws Exception {
        List<String> lines = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            lines.add("FICTIONAL interrupted line " + i);
        }
        Path pdf = PdfFixtures.pdf(dir.resolve("interrupted.pdf"), List.of(lines, lines, lines));
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> extractor.extract(pdf, limits.withTimeout(Duration.ofSeconds(1)))).isInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
        }
    }
    @Test
    void anInlineThresholdAboveTheContractCeilingIsRefused() {
        assertThatThrownBy(() -> ExtractionSettings.DEFAULTS.withInlineMaxBytes(65_537)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("65536");
        assertThat(ExtractionSettings.DEFAULTS.withInlineMaxBytes(0).inlineMaxBytes()).isZero();
        assertThat(ExtractionSettings.DEFAULTS).satisfies(d -> {
            assertThat(d.poolMaxSize()).isEqualTo(2);
            assertThat(d.maxPdfBytes()).isEqualTo(26_214_400L);
            assertThat(d.maxPages()).isEqualTo(500);
            assertThat(d.perDocumentTimeout()).isEqualTo(Duration.ofSeconds(60));
            assertThat(d.maxTextBytes()).isEqualTo(16_777_216L);
            assertThat(d.maxAttempts()).isEqualTo(2);
            assertThat(d.inlineMaxBytes()).isEqualTo(65_536);
        });
    }
}
