package com.autoreliance.legacyintegration.document;
import com.autoreliance.events.EventIds;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.ObjectKeys;
import com.autoreliance.legacyintegration.storage.ObjectLocation;
import com.autoreliance.legacyintegration.storage.StorageException;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
/**
 * Document discovery (task 7.5a, ADR-008, ADR-012). For each tenant and each document of the source: compute {@code contentSha256},
 * assign {@code canonicalDocumentId} (UUIDv5 of tenant, source system, and source document key; it is the {@code documentId}), and, when
 * that content version is not stored yet, upload the bytes through the StorageProvider to the tenant's raw location and then commit, in one
 * tenant transaction, the {@code document} row and a {@code queued} {@code document_extraction} row (the extraction job). Upload then
 * commit: a failed upload writes no row; a failed commit leaves the object for the reaper (task 7.8) and writes no row.
 *
 * <p>Backpressure: the waiting jobs ({@code queued} or {@code running}) of all tenants are counted at the start of a tick; when they reach
 * {@code queueCapacity} the tick stops discovering. A document not yet stored is simply found again on a later tick, so nothing is dropped,
 * and the primary key and the unique extraction key mean nothing is stored or queued twice. A failure of one document does not stop the
 * tick. Nothing here logs document content.
 */
public final class DocumentDiscovery {
    private static final Logger LOG = LoggerFactory.getLogger(DocumentDiscovery.class);
    /** The result of one tick. {@code paused} is true when the tick stopped at the queue capacity. */
    public record Tick(int stored, int unchanged, int failed, boolean paused) {
    }
    enum Outcome {
        STORED, UNCHANGED, FAILED
    }
    private final TenantTransactions tx;
    private final StorageProvider storage;
    private final DocumentSource source;
    private final List<UUID> tenants;
    private final int queueCapacity;
    private final Clock clock;
    public DocumentDiscovery(DataSource dataSource, StorageProvider storage, DocumentSource source, List<UUID> tenants, int queueCapacity,
            Clock clock) {
        if (queueCapacity < 1) {
            throw new IllegalArgumentException("extraction.queue.capacity is at least 1");
        }
        this.tx = new TenantTransactions(dataSource);
        this.storage = Objects.requireNonNull(storage);
        this.source = Objects.requireNonNull(source);
        this.tenants = List.copyOf(tenants);
        this.queueCapacity = queueCapacity;
        this.clock = Objects.requireNonNull(clock);
    }
    public Tick run() {
        int stored = 0;
        int unchanged = 0;
        int failed = 0;
        int waiting;
        try {
            waiting = waitingJobs();
        } catch (SQLException e) {
            LOG.warn("document discovery: the waiting extraction jobs could not be counted; the tick is skipped", e);
            return new Tick(0, 0, 0, true);
        }
        for (UUID tenant : tenants) {
            List<DocumentSource.SourceDocument> documents;
            try {
                documents = source.list(tenant);
            } catch (RuntimeException e) {
                LOG.warn("document discovery: the {} source of tenant {} could not be listed ({})", source.sourceSystem(), tenant, e.getClass().getSimpleName());
                failed++;
                continue;
            }
            for (DocumentSource.SourceDocument document : documents) {
                if (waiting >= queueCapacity) {
                    LOG.info("document discovery paused: {} extraction jobs are waiting (capacity {})", waiting, queueCapacity);
                    return new Tick(stored, unchanged, failed, true);
                }
                Outcome outcome;
                try {
                    outcome = discover(tenant, document);
                } catch (StorageException.Refused e) {
                    // The tenant is refused by the adapter (for example LAYOUT_CHANGE_REQUIRES_MIGRATION): none of its documents is served.
                    LOG.warn("document discovery: tenant {} is refused by the storage adapter ({}); its documents are skipped", tenant, e.code());
                    failed++;
                    break;
                }
                switch (outcome) {
                    case STORED -> {
                        stored++;
                        waiting++;
                    }
                    case UNCHANGED -> unchanged++;
                    case FAILED -> failed++;
                }
            }
        }
        return new Tick(stored, unchanged, failed, false);
    }
    Outcome discover(UUID tenant, DocumentSource.SourceDocument document) {
        UUID documentId = EventIds.canonicalDocumentId(tenant, source.sourceSystem(), document.sourceDocumentKey());
        String sha256;
        long size;
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            size = 0;
            try (InputStream in = Files.newInputStream(document.file())) {
                byte[] buffer = new byte[64 * 1024];
                for (int n; (n = in.read(buffer)) > 0;) {
                    digest.update(buffer, 0, n);
                    size += n;
                }
            }
            sha256 = HexFormat.of().formatHex(digest.digest());
        } catch (IOException e) {
            LOG.warn("document discovery: document {} of tenant {} could not be read", documentId, tenant);
            return Outcome.FAILED;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        if (size == 0) {
            LOG.warn("document discovery: document {} of tenant {} is empty and is not stored", documentId, tenant);
            return Outcome.FAILED;
        }
        try {
            if (stored(tenant, documentId, sha256)) {
                return Outcome.UNCHANGED;
            }
        } catch (SQLException e) {
            LOG.warn("document discovery: document {} of tenant {} could not be looked up", documentId, tenant, e);
            return Outcome.FAILED;
        }
        ObjectLocation location = storage.locate(tenant, BucketRole.RAW, ObjectKeys.raw(tenant, documentId, sha256));
        try {
            storage.put(tenant, BucketRole.RAW, location, document.file(), sha256);
        } catch (StorageException.Refused e) {
            throw e;
        } catch (StorageException e) {
            LOG.warn("document discovery: document {} of tenant {} was not uploaded ({}); nothing is committed", documentId, tenant, e.code());
            return Outcome.FAILED;
        }
        try {
            commit(tenant, documentId, sha256, size, location, document.sourceDocumentKey());
            return Outcome.STORED;
        } catch (SQLException e) {
            LOG.warn("document discovery: the metadata of document {} of tenant {} was not committed; the uploaded object is left for the reaper",
                    documentId, tenant, e);
            return Outcome.FAILED;
        }
    }
    private boolean stored(UUID tenant, UUID documentId, String sha256) throws SQLException {
        return tx.inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT EXISTS (SELECT 1 FROM legacy_integration.document WHERE tenant_id = ? "
                    + "AND document_id = ? AND content_sha256 = ?)")) {
                ps.setObject(1, tenant);
                ps.setObject(2, documentId);
                ps.setString(3, sha256);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getBoolean(1);
                }
            }
        });
    }
    private void commit(UUID tenant, UUID documentId, String sha256, long size, ObjectLocation location, String sourceDocumentKey)
            throws SQLException {
        Timestamp now = Timestamp.from(clock.instant());
        tx.inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO legacy_integration.document (tenant_id, document_id, content_sha256, "
                    + "object_bucket, object_key, content_type, size_bytes, source_system, source_document_key, discovered_at) "
                    + "VALUES (?, ?, ?, ?, ?, 'application/pdf', ?, ?, ?, ?) ON CONFLICT DO NOTHING")) {
                ps.setObject(1, tenant);
                ps.setObject(2, documentId);
                ps.setString(3, sha256);
                ps.setString(4, location.bucket());
                ps.setString(5, location.key());
                ps.setLong(6, size);
                ps.setString(7, source.sourceSystem());
                ps.setString(8, sourceDocumentKey);
                ps.setTimestamp(9, now);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO legacy_integration.document_extraction (id, tenant_id, document_id, "
                    + "content_sha256, status) VALUES (?, ?, ?, ?, 'queued') ON CONFLICT DO NOTHING")) {
                ps.setObject(1, UUID.randomUUID());
                ps.setObject(2, tenant);
                ps.setObject(3, documentId);
                ps.setString(4, sha256);
                ps.executeUpdate();
            }
            return null;
        });
    }
    /** The extraction jobs still waiting ({@code queued} or {@code running}) over all tenants, each counted under its own tenant's RLS. */
    private int waitingJobs() throws SQLException {
        int waiting = 0;
        for (UUID tenant : tenants) {
            waiting += tx.inTenant(tenant.toString(), c -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM legacy_integration.document_extraction WHERE tenant_id = ? "
                        + "AND status IN ('queued', 'running')")) {
                    ps.setObject(1, tenant);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        return rs.getInt(1);
                    }
                }
            });
        }
        return waiting;
    }
}
