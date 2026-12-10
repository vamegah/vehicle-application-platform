package com.autoreliance.legacyintegration.reaper;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.ObjectInfo;
import com.autoreliance.legacyintegration.storage.StorageException;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
/**
 * The orphaned-object reaper (task 7.8; decided by the user on 2026-12-10). For each tenant and each bucket role it lists, through the
 * StorageProvider, the objects under the tenant's {@code <tenantId>/<role>/} prefix in the bucket its layout resolves to that are older than
 * the grace period, and deletes, one object per {@code DeleteObject}, each one that no committed row references: a raw object is referenced
 * by a {@code document} row with the same bucket and key, a text object by a {@code document_extraction} row with the same text bucket and
 * key. The reference is checked again in its own tenant transaction immediately before each delete, so a metadata commit that lands between
 * the list and the delete keeps its object; an object younger than the grace period (an upload not yet committed) is never a candidate.
 * Time comes from the injected clock. A failure on one object, one listing, or one tenant is logged and counted and does not stop the run.
 * Each deleted key is logged; a key holds no document content or credential.
 */
public final class OrphanReaper {
    private static final Logger LOG = LoggerFactory.getLogger(OrphanReaper.class);
    public static final String DELETED_METRIC = "legacy_integration_reaper_deleted_objects";
    public static final String FAILED_METRIC = "legacy_integration_reaper_failures";
    /** The outcome of one run: objects deleted per role, objects kept because they are referenced, and failures. */
    public record Run(int deletedRaw, int deletedText, int referenced, int failures) {
    }
    private final TenantTransactions tx;
    private final StorageProvider storage;
    private final List<UUID> tenants;
    private final Duration gracePeriod;
    private final Clock clock;
    private final Map<BucketRole, Counter> deleted = new EnumMap<>(BucketRole.class);
    private final Counter failed;
    public OrphanReaper(DataSource dataSource, StorageProvider storage, List<UUID> tenants, Duration gracePeriod, Clock clock, MeterRegistry metrics) {
        if (gracePeriod.isNegative() || gracePeriod.isZero()) {
            throw new IllegalArgumentException("storage.reaper.grace-period is positive");
        }
        this.tx = new TenantTransactions(dataSource);
        this.storage = Objects.requireNonNull(storage);
        this.tenants = List.copyOf(tenants);
        this.gracePeriod = gracePeriod;
        this.clock = Objects.requireNonNull(clock);
        for (BucketRole role : BucketRole.values()) {
            deleted.put(role, Counter.builder(DELETED_METRIC).description("Unreferenced objects the reaper deleted").tag("role", role.segment)
                    .register(metrics));
        }
        this.failed = Counter.builder(FAILED_METRIC).description("Reaper listings and deletes that failed").register(metrics);
    }
    public Duration gracePeriod() {
        return gracePeriod;
    }
    public Run run() {
        Instant cutoff = clock.instant().minus(gracePeriod);
        int[] counts = new int[4]; // raw, text, referenced, failures
        for (UUID tenant : tenants) {
            for (BucketRole role : BucketRole.values()) {
                List<ObjectInfo> older;
                try {
                    older = storage.listOlderThan(tenant, role, cutoff);
                } catch (StorageException.Refused e) {
                    LOG.warn("reaper: tenant {} is refused by the storage adapter ({}); it is skipped", tenant, e.code());
                    break;
                } catch (RuntimeException e) {
                    fail(counts, "reaper: the {} objects of tenant {} could not be listed ({})", role.segment, tenant, e);
                    continue;
                }
                for (ObjectInfo object : older) {
                    try {
                        if (referenced(tenant, role, object)) {
                            counts[2]++;
                            continue;
                        }
                        storage.delete(tenant, role, object.location());
                        deleted.get(role).increment();
                        counts[role == BucketRole.RAW ? 0 : 1]++;
                        LOG.info("reaper: deleted unreferenced {} object {} of tenant {} (last modified {})", role.segment, object.location().uri(), tenant,
                                object.lastModified());
                    } catch (SQLException | RuntimeException e) {
                        fail(counts, "reaper: object {} of tenant {} was not deleted ({})", object.location().uri(), tenant, e);
                    }
                }
            }
        }
        return new Run(counts[0], counts[1], counts[2], counts[3]);
    }
    private void fail(int[] counts, String message, Object what, UUID tenant, Exception e) {
        counts[3]++;
        failed.increment();
        LOG.warn(message, what, tenant, e instanceof StorageException s ? s.code() : e.getClass().getSimpleName());
    }
    /** Whether a committed row references the object, read in its own tenant transaction just before the delete. */
    private boolean referenced(UUID tenant, BucketRole role, ObjectInfo object) throws SQLException {
        String sql = role == BucketRole.RAW
                ? "SELECT EXISTS (SELECT 1 FROM legacy_integration.document WHERE tenant_id = ? AND object_bucket = ? AND object_key = ?)"
                : "SELECT EXISTS (SELECT 1 FROM legacy_integration.document_extraction WHERE tenant_id = ? AND text_object_bucket = ? AND text_object_key = ?)";
        return tx.inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, tenant);
                ps.setString(2, object.location().bucket());
                ps.setString(3, object.location().key());
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getBoolean(1);
                }
            }
        });
    }
}
