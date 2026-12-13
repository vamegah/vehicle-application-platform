package com.autoreliance.legacyintegration.provision;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
/**
 * The {@code storage-provision} procedure for one tenant (task 7.12b; ADR-018, ADR-021, ADR-022; decided by the user on 2026-12-13). In
 * order, and every check before anything is created:
 * <ol>
 * <li>The tenant's layout entry must be a valid {@code dedicated} entry (reason, decision-record ID, approval date) and each bucket name at
 * most 63 characters; otherwise it is refused.</li>
 * <li>The backend of {@code kv/platform/storage/admin} must be {@code garage}; AWS S3 and Ceph RGW are refused (open items).</li>
 * <li>The tenant must have zero stored objects: no committed {@code document} or {@code document_extraction} row naming a shared bucket,
 * and no object under its prefixes in the shared buckets (listed with the tenant's current credential; a tenant without one has never
 * been served). Otherwise the change is refused with {@code LAYOUT_CHANGE_REQUIRES_MIGRATION} and the adapter's message, one
 * {@code storage.layout-refused} event is recorded, and nothing is created.</li>
 * <li>Create, each only when missing: the two dedicated buckets; the keys {@code legacy-integration-<tenantId>} (read and write on both)
 * and {@code data-readiness-<tenantId>} (read on the text bucket only, nothing on raw); never the owner permission.</li>
 * <li>Write each key to {@code kv/tenants/<tenantId>/storage/<role>} when the stored value differs. The tenant's shared-bucket
 * credential is replaced, so a dedicated tenant keeps no access to the shared buckets.</li>
 * <li>On the first provisioning only, the {@code storage_provisioning} row and one {@code storage.dedicated-provisioned} event, in one
 * transaction. A re-run checks every resource again and emits no event.</li>
 * </ol>
 * The exception takes effect only after a controlled rollout of {@code data-platform} (ADR-021). Nothing here logs or returns a secret.
 */
public final class StorageProvision {
    public static final String BACKEND_GARAGE = "garage";
    public enum Outcome { PROVISIONED, UNCHANGED, REFUSED }
    /** The outcome, a stable code for a refusal (null otherwise), and a one-line message with no secret. */
    public record Result(Outcome outcome, String code, String message) {
    }
    /** The shared-prefix listing of the stored-objects check, with the tenant's current credential. */
    @FunctionalInterface
    public interface SharedObjects {
        boolean has(UUID tenant, StorageCredentials credential);
    }
    private final String env;
    private final ProvisionSecrets secrets;
    private final Function<Map<String, String>, StorageAdmin> admins;
    private final StorageInitializer.StoredMetadata metadata;
    private final SharedObjects sharedObjects;
    private final ProvisionRecords records;
    private final Clock clock;
    public StorageProvision(String env, ProvisionSecrets secrets, Function<Map<String, String>, StorageAdmin> admins,
            StorageInitializer.StoredMetadata metadata, SharedObjects sharedObjects, ProvisionRecords records, Clock clock) {
        this.env = Objects.requireNonNull(env);
        this.secrets = Objects.requireNonNull(secrets);
        this.admins = Objects.requireNonNull(admins);
        this.metadata = Objects.requireNonNull(metadata);
        this.sharedObjects = Objects.requireNonNull(sharedObjects);
        this.records = Objects.requireNonNull(records);
        this.clock = Objects.requireNonNull(clock);
    }
    /** The Garage admin of an admin credential with backend {@code garage} (adminUrl, adminToken); the timeout bounds each call. */
    public static StorageAdmin garage(Map<String, String> admin, Duration timeout) {
        return new GarageStorageAdmin(URI.create(admin.get("adminUrl")), admin.get("adminToken"), timeout);
    }
    public Result run(UUID tenant, String operator) {
        Objects.requireNonNull(tenant, "tenant");
        // 1. The layout entry.
        TenantLayout layout;
        try {
            layout = new LayoutResolver(env, List.of(tenant), secrets::layout, clock).layout(tenant);
        } catch (IllegalStateException | IllegalArgumentException e) {
            return refused("LAYOUT_INVALID", e.getMessage());
        }
        if (layout.layout() != TenantLayout.Layout.DEDICATED) {
            return refused("LAYOUT_NOT_DEDICATED", "tenant " + tenant + ": the layout entry is not dedicated; nothing is provisioned");
        }
        String raw = layout.bucket(BucketRole.RAW);
        String text = layout.bucket(BucketRole.TEXT);
        if (raw.length() > 63 || text.length() > 63) {
            return refused("BUCKET_NAME_TOO_LONG", "tenant " + tenant + ": a dedicated bucket name is longer than 63 characters");
        }
        // 2. The backend.
        Map<String, String> admin = secrets.admin();
        if (admin == null) {
            throw new IllegalStateException("no storage admin credential is stored at kv/platform/storage/admin");
        }
        if (!BACKEND_GARAGE.equals(admin.get("backend"))) {
            return refused("BACKEND_NOT_SUPPORTED", "the storage admin backend is not supported in Phase 1 (garage only; AWS S3 and Ceph RGW are "
                    + "open items)");
        }
        // 3. Zero stored objects.
        TenantLayout shared = new LayoutResolver(env, List.of(tenant), t -> null, clock).layout(tenant);
        StorageCredentials current = secrets.credential(tenant, ProvisionSecrets.LEGACY_INTEGRATION);
        boolean stored = metadata.hasCommittedObjects(tenant, shared.bucket(BucketRole.RAW), shared.bucket(BucketRole.TEXT))
                || (current != null && sharedObjects.has(tenant, current));
        if (stored) {
            records.refused(layout, StorageInitializer.LAYOUT_CHANGE_REQUIRES_MIGRATION, StorageInitializer.MIGRATION_MESSAGE);
            return refused(StorageInitializer.LAYOUT_CHANGE_REQUIRES_MIGRATION, "tenant " + tenant + ": " + StorageInitializer.MIGRATION_MESSAGE);
        }
        // 4. Buckets, keys, and grants.
        StorageAdmin store = admins.apply(admin);
        List<String> changed = new ArrayList<>();
        if (store.ensureBucket(raw)) {
            changed.add("bucket " + raw);
        }
        if (store.ensureBucket(text)) {
            changed.add("bucket " + text);
        }
        StorageAdmin.Key li = store.ensureKey(ProvisionSecrets.LEGACY_INTEGRATION + "-" + tenant);
        StorageAdmin.Key dr = store.ensureKey(ProvisionSecrets.DATA_READINESS + "-" + tenant);
        if (li.created()) {
            changed.add("key " + ProvisionSecrets.LEGACY_INTEGRATION + "-" + tenant);
        }
        if (dr.created()) {
            changed.add("key " + ProvisionSecrets.DATA_READINESS + "-" + tenant);
        }
        store.grant(raw, li.accessKeyId(), true, true);
        store.grant(text, li.accessKeyId(), true, true);
        store.grant(text, dr.accessKeyId(), true, false);
        store.grant(raw, dr.accessKeyId(), false, false);
        // 5. The tenant's two credentials in Vault.
        if (write(tenant, ProvisionSecrets.LEGACY_INTEGRATION, li)) {
            changed.add("credential " + ProvisionSecrets.LEGACY_INTEGRATION);
        }
        if (write(tenant, ProvisionSecrets.DATA_READINESS, dr)) {
            changed.add("credential " + ProvisionSecrets.DATA_READINESS);
        }
        // 6. The record and the audit event, once.
        if (!records.recorded(tenant) && records.record(new ProvisionRecords.Provisioned(layout, raw, text, operator))) {
            return new Result(Outcome.PROVISIONED, null, "tenant " + tenant + ": provisioned " + raw + " and " + text + " (" + layout.approvalRef()
                    + "); roll out data-platform for the exception to take effect");
        }
        return new Result(Outcome.UNCHANGED, null, "tenant " + tenant + ": already provisioned"
                + (changed.isEmpty() ? "; nothing changed" : "; repaired: " + String.join(", ", changed)));
    }
    private boolean write(UUID tenant, String role, StorageAdmin.Key key) {
        StorageCredentials stored = secrets.credential(tenant, role);
        if (stored != null && stored.accessKeyId().equals(key.accessKeyId()) && stored.secretAccessKey().equals(key.secretAccessKey())) {
            return false;
        }
        secrets.writeCredential(tenant, role, new StorageCredentials(key.accessKeyId(), key.secretAccessKey()));
        return true;
    }
    private static Result refused(String code, String message) {
        return new Result(Outcome.REFUSED, code, message);
    }
}
