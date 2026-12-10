package com.autoreliance.legacyintegration.extraction;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.encryption.AccessPermission;
import org.apache.pdfbox.pdmodel.encryption.StandardProtectionPolicy;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts;
/**
 * FICTIONAL fixture PDFs, generated at test time with PDFBox so no binary is committed (task 7.5b, decided by the user on 2026-12-09):
 * text pages, many pages, user-password and owner-only encryption, and a truncated (corrupt) file.
 */
final class PdfFixtures {
    private PdfFixtures() {
    }
    /** One page per entry of {@code pages}, each line of the page written top to bottom in Helvetica. */
    static Path pdf(Path file, List<List<String>> pages) throws Exception {
        try (PDDocument document = new PDDocument()) {
            PDType1Font font = new PDType1Font(Standard14Fonts.FontName.HELVETICA);
            for (List<String> lines : pages) {
                PDPage page = new PDPage();
                document.addPage(page);
                try (PDPageContentStream content = new PDPageContentStream(document, page)) {
                    content.beginText();
                    content.setFont(font, 10);
                    content.newLineAtOffset(40, 750);
                    content.setLeading(12);
                    for (String line : lines) {
                        content.showText(line);
                        content.newLine();
                    }
                    content.endText();
                }
            }
            document.save(file.toFile());
        }
        return file;
    }
    static Path text(Path file, String... lines) throws Exception {
        return pdf(file, List.of(Arrays.asList(lines)));
    }
    static Path pages(Path file, int count) throws Exception {
        List<List<String>> pages = new java.util.ArrayList<>();
        for (int i = 1; i <= count; i++) {
            pages.add(List.of("FICTIONAL page " + i));
        }
        return pdf(file, pages);
    }
    static Path encrypted(Path file, String userPassword) throws Exception {
        try (PDDocument document = new PDDocument()) {
            PDPage page = new PDPage();
            document.addPage(page);
            try (PDPageContentStream content = new PDPageContentStream(document, page)) {
                content.beginText();
                content.setFont(new PDType1Font(Standard14Fonts.FontName.HELVETICA), 10);
                content.newLineAtOffset(40, 750);
                content.showText("FICTIONAL encrypted content");
                content.endText();
            }
            StandardProtectionPolicy policy = new StandardProtectionPolicy("fictional-owner", userPassword, new AccessPermission());
            policy.setEncryptionKeyLength(256);
            document.protect(policy);
            document.save(file.toFile());
        }
        return file;
    }
    static Path corrupt(Path file) throws Exception {
        Path whole = text(file.resolveSibling("whole-" + file.getFileName()), "FICTIONAL text that will be cut");
        byte[] bytes = Files.readAllBytes(whole);
        Files.write(file, Arrays.copyOf(bytes, bytes.length / 3));
        Files.delete(whole);
        return file;
    }
}
