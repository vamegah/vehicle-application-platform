package com.autoreliance.legacyintegration.extraction;
import java.time.Duration;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
/**
 * The extraction limits (task 7.5b, design "Legacy Integration"), with the design defaults. {@code inlineMaxBytes} is between 0 and
 * 65,536 (the contract ceiling); a higher value is refused at startup. {@code retryDelay} is the wait before a failed attempt is retried
 * and {@code pollInterval} the dispatcher's wait when no job is queued. A transient (object-store or database) failure is retried with
 * exponential backoff and full jitter from {@code retryDelay} up to {@code transientMaxDelay} (default PT15M) for at most
 * {@code transientRetryBudget} (default PT24H), then the job fails as storage-unavailable.
 */
public record ExtractionSettings(int poolMaxSize, long maxPdfBytes, int maxPages, Duration perDocumentTimeout, long maxTextBytes,
        int maxAttempts, int inlineMaxBytes, Duration pollInterval, Duration retryDelay, Duration transientRetryBudget,
        Duration transientMaxDelay) {
    public static final int CONTRACT_INLINE_MAX_BYTES = 65_536;
    public static final ExtractionSettings DEFAULTS = new ExtractionSettings(2, 26_214_400L, 500, Duration.ofSeconds(60), 16_777_216L, 2,
            CONTRACT_INLINE_MAX_BYTES, Duration.ofSeconds(1), Duration.ofSeconds(30), Duration.ofHours(24), Duration.ofMinutes(15));
    public ExtractionSettings {
        if (inlineMaxBytes < 0 || inlineMaxBytes > CONTRACT_INLINE_MAX_BYTES) {
            throw new IllegalStateException("extraction.text.inline-max-bytes is between 0 and 65536; " + inlineMaxBytes + " is refused");
        }
        if (poolMaxSize < 1 || maxPdfBytes < 1 || maxPages < 1 || maxTextBytes < 1 || maxAttempts < 1) {
            throw new IllegalStateException("extraction.pool.max-size, max-pdf-bytes, max-pages, max-text-bytes, and max-attempts are at least 1");
        }
        if (perDocumentTimeout.isNegative() || perDocumentTimeout.isZero() || pollInterval.isNegative() || pollInterval.isZero()
                || retryDelay.isNegative()) {
            throw new IllegalStateException("extraction.per-document-timeout and the poll interval are positive; the retry delay is not negative");
        }
        if (transientRetryBudget.isNegative() || transientRetryBudget.isZero() || transientMaxDelay.isNegative() || transientMaxDelay.isZero()) {
            throw new IllegalStateException("extraction.transient-retry-budget and extraction.transient-max-delay are positive");
        }
    }
    /** Reads the {@code extraction.*} properties through Spring Boot's binder (durations as {@code PT60S} or {@code 60s}). */
    public static ExtractionSettings from(Environment env) {
        Binder binder = Binder.get(env);
        ExtractionSettings d = DEFAULTS;
        return new ExtractionSettings(binder.bind("extraction.pool.max-size", Integer.class).orElse(d.poolMaxSize()),
                binder.bind("extraction.max-pdf-bytes", Long.class).orElse(d.maxPdfBytes()),
                binder.bind("extraction.max-pages", Integer.class).orElse(d.maxPages()),
                binder.bind("extraction.per-document-timeout", Duration.class).orElse(d.perDocumentTimeout()),
                binder.bind("extraction.max-text-bytes", Long.class).orElse(d.maxTextBytes()),
                binder.bind("extraction.max-attempts", Integer.class).orElse(d.maxAttempts()),
                binder.bind("extraction.text.inline-max-bytes", Integer.class).orElse(d.inlineMaxBytes()),
                binder.bind("extraction.poll-interval", Duration.class).orElse(d.pollInterval()),
                binder.bind("extraction.retry-delay", Duration.class).orElse(d.retryDelay()),
                binder.bind("extraction.transient-retry-budget", Duration.class).orElse(d.transientRetryBudget()),
                binder.bind("extraction.transient-max-delay", Duration.class).orElse(d.transientMaxDelay()));
    }
    public ExtractionSettings withPoolMaxSize(int value) {
        return new ExtractionSettings(value, maxPdfBytes, maxPages, perDocumentTimeout, maxTextBytes, maxAttempts, inlineMaxBytes, pollInterval, retryDelay, transientRetryBudget, transientMaxDelay);
    }
    public ExtractionSettings withLimits(long pdfBytes, int pages, long textBytes) {
        return new ExtractionSettings(poolMaxSize, pdfBytes, pages, perDocumentTimeout, textBytes, maxAttempts, inlineMaxBytes, pollInterval, retryDelay, transientRetryBudget, transientMaxDelay);
    }
    public ExtractionSettings withTimeout(Duration value) {
        return new ExtractionSettings(poolMaxSize, maxPdfBytes, maxPages, value, maxTextBytes, maxAttempts, inlineMaxBytes, pollInterval, retryDelay, transientRetryBudget, transientMaxDelay);
    }
    public ExtractionSettings withAttempts(int attempts, Duration retry) {
        return new ExtractionSettings(poolMaxSize, maxPdfBytes, maxPages, perDocumentTimeout, maxTextBytes, attempts, inlineMaxBytes, pollInterval, retry, transientRetryBudget, transientMaxDelay);
    }
    public ExtractionSettings withInlineMaxBytes(int value) {
        return new ExtractionSettings(poolMaxSize, maxPdfBytes, maxPages, perDocumentTimeout, maxTextBytes, maxAttempts, value, pollInterval, retryDelay, transientRetryBudget, transientMaxDelay);
    }
    public ExtractionSettings withTransientBudget(Duration budget, Duration maxDelay) {
        return new ExtractionSettings(poolMaxSize, maxPdfBytes, maxPages, perDocumentTimeout, maxTextBytes, maxAttempts, inlineMaxBytes, pollInterval, retryDelay,
                budget, maxDelay);
    }
    public ExtractionSettings withPollInterval(Duration value) {
        return new ExtractionSettings(poolMaxSize, maxPdfBytes, maxPages, perDocumentTimeout, maxTextBytes, maxAttempts, inlineMaxBytes, value, retryDelay, transientRetryBudget, transientMaxDelay);
    }
}
