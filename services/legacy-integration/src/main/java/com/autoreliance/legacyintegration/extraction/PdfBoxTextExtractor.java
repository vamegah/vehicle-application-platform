package com.autoreliance.legacyintegration.extraction;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.io.IOUtils;
import org.apache.pdfbox.io.RandomAccessReadBufferedFile;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.encryption.InvalidPasswordException;
import org.apache.pdfbox.text.PDFTextStripper;
import org.apache.pdfbox.util.Version;
/**
 * The Apache PDFBox extractor (task 7.5b). It reads the PDF from a temp file with a temp-file-only stream cache (no whole-document buffer in
 * memory), and enforces the limits in order: file size ({@code too-large}) before parsing; a parse error ({@code corrupt}); any encryption,
 * even one that opens with an empty password ({@code encrypted}; Bouncy Castle is not on the classpath and nothing is decrypted); the page
 * count ({@code too-many-pages}); and the UTF-8 size of the text while it is written ({@code text-too-large}). The text writer checks for
 * an interrupt on every write, so the per-document timeout ends the extraction at the next text chunk.
 */
public final class PdfBoxTextExtractor implements PdfTextExtractor {
    @Override
    public String version() {
        return "pdfbox-" + Version.getVersion();
    }
    @Override
    public Extracted extract(Path pdf, ExtractionSettings limits) throws ExtractionFailure, InterruptedException {
        long size;
        try {
            size = Files.size(pdf);
        } catch (IOException e) {
            throw new ExtractionFailure(ExtractionFailure.Reason.CORRUPT, "the PDF file could not be read");
        }
        if (size > limits.maxPdfBytes()) {
            throw new ExtractionFailure(ExtractionFailure.Reason.TOO_LARGE, "the PDF has " + size + " bytes (limit " + limits.maxPdfBytes() + ")");
        }
        PDDocument document;
        try {
            document = Loader.loadPDF(new RandomAccessReadBufferedFile(pdf.toFile()), "", IOUtils.createTempFileOnlyStreamCache());
        } catch (InvalidPasswordException e) {
            throw new ExtractionFailure(ExtractionFailure.Reason.ENCRYPTED, "the PDF is encrypted with a user password");
        } catch (InterruptedIOException e) {
            throw interrupted();
        } catch (IOException | RuntimeException e) {
            if (interruptedBy(e)) {
                throw interrupted();
            }
            throw new ExtractionFailure(ExtractionFailure.Reason.CORRUPT, "the PDF could not be parsed (" + e.getClass().getSimpleName() + ")");
        } catch (NoClassDefFoundError e) {
            // public-key encryption needs Bouncy Castle, which is deliberately absent
            throw new ExtractionFailure(ExtractionFailure.Reason.ENCRYPTED, "the PDF uses an encryption that is not supported");
        }
        try (document) {
            if (document.isEncrypted()) {
                throw new ExtractionFailure(ExtractionFailure.Reason.ENCRYPTED, "the PDF is encrypted");
            }
            int pages = document.getNumberOfPages();
            if (pages > limits.maxPages()) {
                throw new ExtractionFailure(ExtractionFailure.Reason.TOO_MANY_PAGES, "the PDF has " + pages + " pages (limit " + limits.maxPages() + ")");
            }
            BoundedText text = new BoundedText(limits.maxTextBytes());
            try {
                new PDFTextStripper().writeText(document, text);
            } catch (BoundedText.TooLarge e) {
                throw new ExtractionFailure(ExtractionFailure.Reason.TEXT_TOO_LARGE, "the text exceeds " + limits.maxTextBytes() + " UTF-8 bytes");
            } catch (InterruptedIOException e) {
                throw interrupted();
            } catch (IOException | RuntimeException e) {
                if (interruptedBy(e)) {
                    throw interrupted();
                }
                throw new ExtractionFailure(ExtractionFailure.Reason.CORRUPT, "the PDF text could not be read (" + e.getClass().getSimpleName() + ")");
            }
            return new Extracted(text.toString(), pages);
        } catch (IOException e) {
            throw new ExtractionFailure(ExtractionFailure.Reason.CORRUPT, "the PDF could not be closed (" + e.getClass().getSimpleName() + ")");
        }
    }
    /** An interrupt surfaces from file reads as ClosedByInterruptException (or another exception) with the interrupt flag set. */
    private static boolean interruptedBy(Exception e) {
        return Thread.currentThread().isInterrupted() || e instanceof java.nio.channels.ClosedByInterruptException;
    }
    private static InterruptedException interrupted() {
        Thread.currentThread().interrupt();
        return new InterruptedException("the extraction was interrupted");
    }
    /** A writer that counts the UTF-8 bytes of what it receives, fails past the limit, and stops on an interrupt. */
    static final class BoundedText extends Writer {
        static final class TooLarge extends IOException {
            TooLarge() {
                super("the text limit is exceeded");
            }
        }
        private final long maxBytes;
        private final StringBuilder text = new StringBuilder();
        private long bytes;
        BoundedText(long maxBytes) {
            this.maxBytes = maxBytes;
        }
        @Override
        public void write(char[] buffer, int offset, int length) throws IOException {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedIOException("interrupted");
            }
            for (int i = offset; i < offset + length; i++) {
                char c = buffer[i];
                bytes += c < 0x80 ? 1 : c < 0x800 ? 2 : Character.isHighSurrogate(c) ? 4 : Character.isLowSurrogate(c) ? 0 : 3;
            }
            if (bytes > maxBytes) {
                throw new TooLarge();
            }
            text.append(buffer, offset, length);
        }
        @Override
        public void flush() {
        }
        @Override
        public void close() {
        }
        @Override
        public String toString() {
            return text.toString();
        }
    }
}
