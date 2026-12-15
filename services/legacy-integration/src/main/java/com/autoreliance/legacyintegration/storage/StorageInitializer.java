package com.autoreliance.legacyintegration.storage;
import java.time.Clock;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
/**
 * Adapter initialization (task 7.7b, ADR-021, ADR-022). Reads the backend settings and every tenant's layout entry once, validates the
 * layouts (an invalid dedicated entry fails startup), reads each served tenant's credential into the cache, and applies the Phase 1
 * dedicated-bucket restriction: a tenant whose entry is {@code dedicated} while it has stored objects under the shared layout (committed
 * {@code document} or {@code document_extraction} rows that name a shared bucket, or an object under its prefix in a shared bucket) is
 * refused with {@code LAYOUT_CHANGE_REQUIRES_MIGRATION}, gets one audit event, and is never served from the old layout. Other tenants are
 * served. Before any of this, the encryption guard (task 7.10, {@link EncryptionGuard}) resolves the tenants' SSE-KMS keys and, under the
 * {@code prod} profile, refuses to start unless every tenant has a verified, enabled key. Nothing here logs a credential or a key id.
 */
public final class StorageInitializer {
    private static final Logger LOG = LoggerFactory.getLogger(StorageInitializer.class);
    public static final String LAYOUT_CHANGE_REQUIRES_MIGRATION = "LAYOUT_CHANGE_REQUIRES_MIGRATION";
    public static final String MIGRATION_MESSAGE = "the tenant's layout entry is dedicated but it has stored objects under the shared layout, "
            + "and Phase 1 does not move stored objects; the resolution is the Phase 2 migration path of ADR-022 (three-phase dual-write, "
            + "verified migration, then the flag flip) with its own dated decision; until then the tenant is refused and nothing falls back "
            + "to the shared layout";
    /** Whether committed metadata rows of the tenant name one of the shared buckets (implemented over the context's own schema). */
    @FunctionalInterface
    public interface StoredMetadata {
        boolean hasCommittedObjects(UUID tenantId, String sharedRawBucket, String sharedTextBucket);
    }
    /** Records the refusal of one tenant (implemented with {@code audit.event.recorded} through the outbox). */
    @FunctionalInterface
    public interface LayoutAudit {
        void layoutRefused(TenantLayout layout, String code, String message);
    }
    public record Initialized(S3StorageProvider provider, LayoutResolver layouts, CachedStorageCredentials credentials, TenantKeys keys) {
    }
    /**
     * The encryption inputs of initialization (task 7.10): whether the {@code prod} profile is active, the encryption settings, and the KMS
     * key check, created only when the guard verifies keys.
     */
    public record Encryption(boolean prod, EncryptionSettings settings, Supplier<KmsKeyVerifier> verifier) {
        /** Not prod, mode none, strategy none: nothing is encrypted and no key is checked. */
        public static final Encryption NONE = new Encryption(false, EncryptionSettings.NONE, () -> {
            throw new IllegalStateException("no KMS key check outside prod");
        });
    }
    private StorageInitializer() {
    }
    public static Initialized initialize(String processId, String env, Collection<UUID> tenants, StorageSecrets secrets, StoredMetadata metadata,
            LayoutAudit audit, Clock clock) {
        return initialize(processId, env, tenants, secrets, metadata, audit, clock, Encryption.NONE, List.of());
    }
    public static Initialized initialize(String processId, String env, Collection<UUID> tenants, StorageSecrets secrets, StoredMetadata metadata,
            LayoutAudit audit, Clock clock, Encryption encryption) {
        return initialize(processId, env, tenants, secrets, metadata, audit, clock, encryption, List.of());
    }
    static Initialized initialize(String processId, String env, Collection<UUID> tenants, StorageSecrets secrets, StoredMetadata metadata,
            LayoutAudit audit, Clock clock, List<ExecutionInterceptor> interceptors) {
        return initialize(processId, env, tenants, secrets, metadata, audit, clock, Encryption.NONE, interceptors);
    }
    static Initialized initialize(String processId, String env, Collection<UUID> tenants, StorageSecrets secrets, StoredMetadata metadata,
            LayoutAudit audit, Clock clock, Encryption encryption, List<ExecutionInterceptor> interceptors) {
        LayoutCacheRegistry.requireRegistered(processId);
        TenantKeys keys = EncryptionGuard.check(encryption.prod(), encryption.settings(), tenants, secrets, encryption.verifier());
        StorageSettings settings = secrets.settings();
        if (settings == null) {
            throw new IllegalStateException("no object-store settings are stored");
        }
        LayoutResolver resolver = new LayoutResolver(env, tenants, secrets::layout, clock);
        CachedStorageCredentials credentials = new CachedStorageCredentials(secrets, CachedStorageCredentials.DEFAULT_TTL, clock);
        List<UUID> dedicated = resolver.snapshot().values().stream().filter(l -> l.layout() == TenantLayout.Layout.DEDICATED)
                .map(TenantLayout::tenantId).sorted().toList();
        Map<UUID, String> refused = new LinkedHashMap<>();
        if (!dedicated.isEmpty()) {
            // The old (shared) location of each dedicated tenant, read with the same adapter code and the tenant's own credential.
            LayoutResolver shared = new LayoutResolver(env, dedicated, t -> null, clock);
            try (S3StorageProvider old = new S3StorageProvider(processId, settings, shared, credentials, interceptors)) {
                for (UUID tenant : dedicated) {
                    TenantLayout before = shared.layout(tenant);
                    if (metadata.hasCommittedObjects(tenant, before.bucket(BucketRole.RAW), before.bucket(BucketRole.TEXT))
                            || hasObject(old, tenant, BucketRole.RAW) || hasObject(old, tenant, BucketRole.TEXT)) {
                        refused.put(tenant, MIGRATION_MESSAGE);
                        audit.layoutRefused(resolver.layout(tenant), LAYOUT_CHANGE_REQUIRES_MIGRATION, MIGRATION_MESSAGE);
                        LOG.warn("storage: tenant {} refused ({}): {}", tenant, LAYOUT_CHANGE_REQUIRES_MIGRATION, MIGRATION_MESSAGE);
                    }
                }
            }
        }
        LayoutResolver served = resolver.refusing(refused);
        credentials.prefetch(resolver.snapshot().keySet().stream().filter(t -> !refused.containsKey(t)).toList());
        for (TenantLayout layout : resolver.snapshot().values()) {
            if (!refused.containsKey(layout.tenantId())) {
                LOG.info("storage: tenant {} layout {} (layout entry version {})", layout.tenantId(), layout.layout().value, layout.vaultVersion());
            }
        }
        return new Initialized(new S3StorageProvider(processId, settings, served, credentials, keys, interceptors), served, credentials, keys);
    }
    /**
     * Whether the tenant has an object under {@code <tenantId>/raw/} or {@code <tenantId>/text/} in the shared buckets, listed with the given
     * credential (task 7.12b: {@code storage-provision} runs the same check as initialization, with the tenant's current credential). A
     * denied listing counts as none (the committed metadata rows are then the check); any other store failure throws.
     */
    public static boolean hasSharedObject(String env, StorageSettings settings, UUID tenant, StorageCredentials credential) {
        LayoutResolver shared = new LayoutResolver(env, List.of(tenant), t -> null, Clock.systemUTC());
        try (S3StorageProvider old = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, settings, shared, t -> credential)) {
            return hasObject(old, tenant, BucketRole.RAW) || hasObject(old, tenant, BucketRole.TEXT);
        }
    }
    /**
     * Whether the tenant has an object under its prefix in a shared bucket. When the store denies the listing (a dedicated tenant's
     * credential scoped to its own buckets, as on AWS S3 and Ceph RGW), the adapter cannot see that prefix and the committed metadata rows
     * are the check; any other store failure fails initialization.
     */
    private static boolean hasObject(S3StorageProvider old, UUID tenant, BucketRole role) {
        try {
            return old.hasAnyObject(tenant, role);
        } catch (StorageException.AccessDenied e) {
            LOG.info("storage: tenant {} cannot list its shared {} prefix (access denied); the metadata rows are the check", tenant, role.segment);
            return false;
        } catch (StorageException e) {
            throw new IllegalStateException("storage: the shared-layout check of tenant " + tenant + " failed (" + e.code() + ")");
        }
    }
}
