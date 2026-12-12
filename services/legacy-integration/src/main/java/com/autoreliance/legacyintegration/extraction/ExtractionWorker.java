package com.autoreliance.legacyintegration.extraction;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.ObjectKeys;
import com.autoreliance.legacyintegration.storage.ObjectLocation;
import com.autoreliance.legacyintegration.storage.StorageException;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import tools.jackson.databind.node.ObjectNode;
/**
 * The bounded PDF extraction worker (task 7.5b, ADR-008). One dispatcher thread ({@code extraction-dispatcher}) claims queued jobs and
 * hands each to the extraction pool ({@code extraction-worker-N}, {@code extraction.pool.max-size} threads); PDFBox runs only there, never
 * on an HTTP request thread or the scheduler thread. A slot (one semaphore permit) is taken before a job is claimed and given back only when
 * the pool thread has finished with it, so at most {@code max-size} PDFs are parsed at once, including a timed-out parse whose thread has
 * not yet stopped.
 *
 * <p>A job: download the PDF to a temp file (verified against {@code contentSha256}), extract, then either deliver the text inline or upload
 * it to the tenant's text location first, then commit the result row and the {@code document.text.extracted} outbox row in one
 * transaction. The per-document timeout is enforced by a watchdog that records the {@code timeout} failure and interrupts the pool thread;
 * whichever of the two settles the job first records it, the other changes nothing. A counted failure is retried until
 * {@code extraction.max-attempts}, then the job fails and its dead-letter record is written with the failure. An object-store failure is
 * transient: retried later, not counted, never dead-lettered. The text is inline only when its UTF-8 size is at most the inline threshold
 * and the serialized event stays within {@link #EVENT_BUDGET_BYTES}, so every event stays far below the topic's 262,144-byte limit.
 */
public final class ExtractionWorker implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(ExtractionWorker.class);
    /** Above this serialized size an inline event is sent with textUri instead (the topic limit is 262,144 bytes). */
    static final int EVENT_BUDGET_BYTES = 200_000;
    private final ExtractionJobs jobs;
    private final StorageProvider storage;
    private final PdfTextExtractor extractor;
    private final ExtractionSettings settings;
    private final List<UUID> tenants;
    private final Clock clock;
    private final Path tempDir;
    private final Semaphore slots;
    private final SecureRandom random = new SecureRandom();
    private final java.util.concurrent.atomic.AtomicLong transientExhausted = new java.util.concurrent.atomic.AtomicLong();
    private volatile boolean running;
    private Thread dispatcher;
    private ThreadPoolExecutor pool;
    private ScheduledExecutorService watchdog;
    public ExtractionWorker(javax.sql.DataSource dataSource, StorageProvider storage, PdfTextExtractor extractor, ExtractionSettings settings,
            List<UUID> tenants, Clock clock, Path tempDir) {
        this.jobs = new ExtractionJobs(dataSource);
        this.storage = Objects.requireNonNull(storage);
        this.extractor = Objects.requireNonNull(extractor);
        this.settings = Objects.requireNonNull(settings);
        this.tenants = List.copyOf(tenants);
        this.clock = Objects.requireNonNull(clock);
        this.tempDir = Objects.requireNonNull(tempDir);
        this.slots = new Semaphore(settings.poolMaxSize());
    }
    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        for (UUID tenant : tenants) {
            try {
                int requeued = jobs.requeueRunning(tenant);
                if (requeued > 0) {
                    LOG.info("extraction: {} interrupted jobs of tenant {} are queued again", requeued, tenant);
                }
            } catch (SQLException | RuntimeException e) {
                LOG.warn("extraction: the running jobs of tenant {} could not be queued again", tenant, e);
            }
        }
        AtomicInteger n = new AtomicInteger();
        pool = new ThreadPoolExecutor(settings.poolMaxSize(), settings.poolMaxSize(), 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                r -> {
                    Thread t = new Thread(r, "extraction-worker-" + n.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                });
        watchdog = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "extraction-watchdog");
            t.setDaemon(true);
            return t;
        });
        running = true;
        dispatcher = new Thread(this::dispatch, "extraction-dispatcher");
        dispatcher.setDaemon(true);
        dispatcher.start();
    }
    @Override
    public synchronized void stop() {
        running = false;
        if (dispatcher != null) {
            dispatcher.interrupt();
        }
        if (pool != null) {
            pool.shutdownNow();
        }
        if (watchdog != null) {
            watchdog.shutdownNow();
        }
    }
    @Override
    public boolean isRunning() {
        return running;
    }
    /** The number of pool slots in use right now (a parse, or a timed-out parse whose thread has not stopped). */
    int slotsInUse() {
        return settings.poolMaxSize() - slots.availablePermits();
    }
    private void dispatch() {
        int next = 0;
        while (running) {
            try {
                slots.acquire();
            } catch (InterruptedException e) {
                return;
            }
            Optional<ExtractionJobs.Job> job = Optional.empty();
            try {
                for (int i = 0; i < tenants.size() && job.isEmpty(); i++) {
                    UUID tenant = tenants.get((next + i) % tenants.size());
                    job = jobs.claim(tenant, clock.instant());
                }
                next = tenants.isEmpty() ? 0 : (next + 1) % tenants.size();
            } catch (SQLException | RuntimeException e) {
                LOG.warn("extraction: a job could not be claimed", e);
            }
            if (job.isEmpty()) {
                slots.release();
                try {
                    Thread.sleep(settings.pollInterval().toMillis());
                } catch (InterruptedException e) {
                    return;
                }
                continue;
            }
            ExtractionJobs.Job claimed = job.get();
            try {
                pool.execute(() -> run(claimed));
            } catch (RuntimeException e) {
                slots.release();
                LOG.warn("extraction: job {} could not be started; it is queued again on restart", claimed.id(), e);
            }
        }
    }
    private void run(ExtractionJobs.Job job) {
        AtomicBoolean settled = new AtomicBoolean();
        TraceContext trace = newTrace();
        Thread self = Thread.currentThread();
        ScheduledFuture<?> timeout = watchdog.schedule(() -> {
            if (settled.compareAndSet(false, true)) {
                failCounted(job, new ExtractionFailure(ExtractionFailure.Reason.TIMEOUT,
                        "the extraction took longer than " + settings.perDocumentTimeout()), trace);
                self.interrupt();
            }
        }, settings.perDocumentTimeout().toMillis(), TimeUnit.MILLISECONDS);
        Path pdf = null;
        Path text = null;
        try {
            if (job.sizeBytes() > settings.maxPdfBytes()) {
                throw new ExtractionFailure(ExtractionFailure.Reason.TOO_LARGE,
                        "the PDF has " + job.sizeBytes() + " bytes (limit " + settings.maxPdfBytes() + ")");
            }
            pdf = Files.createTempFile(tempDir, "extraction-", ".pdf");
            try {
                storage.get(job.tenantId(), BucketRole.RAW, new ObjectLocation(job.objectBucket(), job.objectKey()), pdf, job.contentSha256());
            } catch (StorageException.NotFound | StorageException.IntegrityFailure e) {
                throw new ExtractionFailure(ExtractionFailure.Reason.CORRUPT, "the stored PDF is missing or does not match its SHA-256 (" + e.code() + ")");
            }
            PdfTextExtractor.Extracted extracted = extractor.extract(pdf, settings);
            byte[] bytes = extracted.text().getBytes(StandardCharsets.UTF_8);
            if (bytes.length > settings.maxTextBytes()) {
                throw new ExtractionFailure(ExtractionFailure.Reason.TEXT_TOO_LARGE, "the text exceeds " + settings.maxTextBytes() + " UTF-8 bytes");
            }
            String textSha256 = sha256(bytes);
            var now = clock.instant();
            ObjectNode event = null;
            String textBucket = null;
            String textKey = null;
            if (bytes.length <= settings.inlineMaxBytes()) {
                event = ExtractionEvents.documentTextExtracted(job, extractor.version(), extracted.pageCount(), textSha256, bytes.length,
                        extracted.text(), null, now);
                if (ExtractionEvents.JSON.writeValueAsBytes(event).length > EVENT_BUDGET_BYTES) {
                    event = null; // escaping made the inline event too large: deliver by textUri
                }
            }
            if (event == null) {
                ObjectLocation location = storage.locate(job.tenantId(), BucketRole.TEXT, ObjectKeys.text(job.tenantId(), job.documentId(), textSha256));
                text = Files.createTempFile(tempDir, "extraction-", ".txt");
                Files.write(text, bytes);
                storage.put(job.tenantId(), BucketRole.TEXT, location, text, textSha256);
                textBucket = location.bucket();
                textKey = location.key();
                event = ExtractionEvents.documentTextExtracted(job, extractor.version(), extracted.pageCount(), textSha256, bytes.length, null,
                        location.uri(), now);
            }
            if (settled.compareAndSet(false, true)) {
                ExtractionJobs.Result result = new ExtractionJobs.Result(extractor.version(), extracted.pageCount(), textSha256, bytes.length,
                        textBucket, textKey, UUID.fromString(event.get("eventId").asString()), now);
                try {
                    if (!jobs.complete(job, result, event, trace)) {
                        LOG.warn("extraction: job {} was no longer running; its result is discarded", job.id());
                    }
                } catch (SQLException | RuntimeException e) {
                    LOG.warn("extraction: the result of job {} could not be committed; it is queued again", job.id(), e);
                    retryTransient(job, "database", trace);
                }
            }
        } catch (ExtractionFailure f) {
            if (settled.compareAndSet(false, true)) {
                failCounted(job, f, trace);
            }
        } catch (InterruptedException e) {
            // the watchdog settled the job (timeout) or the worker is stopping; the job is queued again on restart if unsettled
        } catch (StorageException.Refused | StorageException.AccessDenied | StorageException.EncryptionNotApplied e) {
            if (settled.compareAndSet(false, true)) {
                park(job, e.code());
            }
        } catch (StorageException e) {
            if (settled.compareAndSet(false, true)) {
                retryTransient(job, e.code(), trace);
            }
        } catch (IOException e) {
            if (settled.compareAndSet(false, true)) {
                retryTransient(job, "temp-file " + e.getClass().getSimpleName(), trace);
            }
        } catch (RuntimeException e) {
            if (settled.compareAndSet(false, true)) {
                failCounted(job, new ExtractionFailure(ExtractionFailure.Reason.CORRUPT, "the extraction failed (" + e.getClass().getSimpleName() + ")"),
                        trace);
            }
        } finally {
            timeout.cancel(false);
            Thread.interrupted(); // clear a late interrupt before the thread goes back to the pool
            deleteQuietly(pdf);
            deleteQuietly(text);
            slots.release();
        }
    }
    private void failCounted(ExtractionJobs.Job job, ExtractionFailure failure, TraceContext trace) {
        var now = clock.instant();
        try {
            boolean last = jobs.fail(job, failure.reason(), settings.maxAttempts(), now, now.plus(settings.retryDelay()), extractor.version(),
                    ExtractionEvents.extractionFailed(job, failure.reason(), failure.detail(), extractor.version(), now), trace);
            LOG.info("extraction: job {} of tenant {} failed ({}, attempt {} of {}){}", job.id(), job.tenantId(), failure.reason().value,
                    job.attempts(), settings.maxAttempts(), last ? "; recorded on " + ExtractionJobs.DEAD_LETTER_TOPIC : "; it is retried");
        } catch (SQLException | RuntimeException e) {
            LOG.warn("extraction: the failure of job {} could not be recorded; it is queued again on restart", job.id(), e);
        }
    }
    /**
     * A transient failure (object store or database; decided by the user on 2026-12-10): retried with exponential backoff and full jitter,
     * {@code random(0, min(transientMaxDelay, retryDelay * 2^n))} for the n-th failure of the outage episode, until the episode is older than
     * {@code transientRetryBudget}; then the job fails as storage-unavailable, its dead-letter record is written, and the exhaustion is
     * logged at ERROR and counted, so an alert can fire.
     */
    private void retryTransient(ExtractionJobs.Job job, String what, TraceContext trace) {
        var now = clock.instant();
        try {
            if (job.firstTransientFailureAt() != null && !now.isBefore(job.firstTransientFailureAt().plus(settings.transientRetryBudget()))) {
                ObjectNode record = ExtractionEvents.extractionFailed(job, ExtractionFailure.Reason.STORAGE_UNAVAILABLE,
                        "the object store or the database was unavailable for " + settings.transientRetryBudget() + " (" + what + ")", extractor.version(), now);
                if (jobs.exhaustTransient(job, now, extractor.version(), record, trace)) {
                    transientExhausted.incrementAndGet();
                    LOG.error("extraction: job {} of tenant {} failed as storage-unavailable after {} transient failures over {}; recorded on {}",
                            job.id(), job.tenantId(), job.transientFailures() + 1, settings.transientRetryBudget(), ExtractionJobs.DEAD_LETTER_TOPIC);
                }
                return;
            }
            jobs.retryTransient(job, now, now.plus(backoff(job.transientFailures())));
            LOG.info("extraction: job {} of tenant {} is retried after a transient failure ({}, failure {} of this outage)", job.id(), job.tenantId(),
                    what, job.transientFailures() + 1);
        } catch (SQLException | RuntimeException e) {
            LOG.warn("extraction: job {} could not be queued again; it is queued again on restart", job.id(), e);
        }
    }
    /** Full-jitter exponential backoff for the n-th (0-based) transient failure. */
    Duration backoff(int failures) {
        long base = Math.max(1, settings.retryDelay().toMillis());
        long cap = settings.transientMaxDelay().toMillis();
        long ceiling = failures >= 30 ? cap : Math.min(cap, base << failures);
        return Duration.ofMillis(random.nextLong(ceiling + 1));
    }
    /** A storage refusal or an access denial changes only when the adapter is re-initialized: the job is parked until the next start. */
    private void park(ExtractionJobs.Job job, String code) {
        try {
            jobs.park(job);
            LOG.warn("extraction: job {} of tenant {} is parked until the next start: the storage adapter refused it ({})", job.id(), job.tenantId(), code);
        } catch (SQLException | RuntimeException e) {
            LOG.warn("extraction: job {} could not be parked; it is queued again on restart", job.id(), e);
        }
    }
    /** Jobs failed as storage-unavailable after the transient retry budget, since start (for the exhaustion metric). */
    double transientExhausted() {
        return transientExhausted.get();
    }
    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
    private static void deleteQuietly(Path file) {
        if (file != null) {
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
                // a temp file in the extraction temp directory; it holds no credential
            }
        }
    }
    private TraceContext newTrace() {
        byte[] traceId = new byte[16];
        byte[] spanId = new byte[8];
        random.nextBytes(traceId);
        random.nextBytes(spanId);
        traceId[0] |= 1;
        spanId[0] |= 1;
        return new TraceContext("00-" + HexFormat.of().formatHex(traceId) + "-" + HexFormat.of().formatHex(spanId) + "-01", null);
    }
}
