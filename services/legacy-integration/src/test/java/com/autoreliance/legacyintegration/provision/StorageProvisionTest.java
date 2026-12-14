package com.autoreliance.legacyintegration.provision;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
/**
 * Task 7.12b unit tests of the storage-provision procedure with fakes (no Docker): every refusal is decided before anything is created
 * (an invalid or shared entry, an unsupported backend, committed rows naming a shared bucket, a listed shared object), a stored-objects
 * refusal records exactly one {@code storage.layout-refused} event; the first run creates the two buckets, the two keys with exactly the
 * designed grants, the two Vault credentials (replacing the shared one), and one record; a re-run creates nothing, writes nothing, and
 * records nothing; no result message carries a secret. All tenants, keys, and decisions are fictional.
 */
class StorageProvisionTest {
    static final UUID T = UUID.fromString("5e1f0c2a-7b3d-4e8f-9a6b-1c2d3e4f5a6b");
    static final String RAW = "autoreliance-raw-ci-" + T;
    static final String TEXT = "autoreliance-text-ci-" + T;
    static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-13T10:00:00Z"), ZoneOffset.UTC);
    static final Map<String, String> DEDICATED = Map.of("storage.layout", "dedicated", "storage.layout.reason", "retention-profile",
            "storage.layout.approval-ref", "DEC-2026-12-13-fictional-retention", "storage.layout.approved-at", "2026-12-13");
    /** Records every admin call in order; keys are generated once per name. */
    static final class FakeAdmin implements StorageAdmin {
        final List<String> calls = new ArrayList<>();
        final Map<String, Key> keys = new LinkedHashMap<>();
        final List<String> buckets = new ArrayList<>();
        int n;
        @Override
        public boolean ensureBucket(String name) {
            calls.add("bucket " + name);
            if (buckets.contains(name)) {
                return false;
            }
            buckets.add(name);
            return true;
        }
        @Override
        public Key ensureKey(String name) {
            calls.add("key " + name);
            Key existing = keys.get(name);
            if (existing != null) {
                return new Key(existing.accessKeyId(), existing.secretAccessKey(), false);
            }
            Key k = new Key("GKFICTIONAL" + (++n), "FICTIONAL-SECRET-" + n + "-" + UUID.randomUUID(), true);
            keys.put(name, k);
            return k;
        }
        @Override
        public void grant(String bucket, String accessKeyId, boolean read, boolean write) {
            calls.add("grant " + bucket + " " + accessKeyId + " r=" + read + " w=" + write);
        }
    }
    static final class FakeSecrets implements ProvisionSecrets {
        Map<String, String> admin = new HashMap<>(Map.of("backend", "garage", "adminUrl", "http://127.0.0.1:9", "adminToken", "FICTIONAL-ADMIN"));
        Map<String, String> layout = DEDICATED;
        final Map<String, StorageCredentials> credentials = new HashMap<>();
        final List<String> writes = new ArrayList<>();
        @Override
        public Map<String, String> admin() {
            return admin;
        }
        @Override
        public StorageSettings settings() {
            return new StorageSettings(URI.create("http://127.0.0.1:9"), "garage", true);
        }
        @Override
        public LayoutResolver.Entry layout(UUID tenantId) {
            return layout == null ? null : new LayoutResolver.Entry(layout, 4);
        }
        @Override
        public StorageCredentials credential(UUID tenantId, String role) {
            return credentials.get(role);
        }
        @Override
        public void writeCredential(UUID tenantId, String role, StorageCredentials credential) {
            writes.add(role);
            credentials.put(role, credential);
        }
    }
    static final class FakeRecords implements ProvisionRecords {
        final List<Provisioned> recorded = new ArrayList<>();
        final List<String> refusals = new ArrayList<>();
        boolean concurrent;
        @Override
        public boolean recorded(UUID tenantId) {
            return !recorded.isEmpty();
        }
        @Override
        public boolean record(Provisioned provisioned) {
            if (concurrent) {
                return false;
            }
            recorded.add(provisioned);
            return true;
        }
        @Override
        public void refused(TenantLayout layout, String code, String message) {
            refusals.add(code + " " + layout.tenantId() + " " + layout.approvalRef());
        }
    }
    FakeAdmin admin;
    FakeSecrets secrets;
    FakeRecords records;
    boolean committedRows;
    boolean sharedObject;
    final AtomicInteger adminsBuilt = new AtomicInteger();
    final List<String> metadataChecks = new ArrayList<>();
    final List<StorageCredentials> listedWith = new ArrayList<>();
    @BeforeEach
    void setUp() {
        admin = new FakeAdmin();
        secrets = new FakeSecrets();
        records = new FakeRecords();
    }
    StorageProvision provision() {
        return new StorageProvision("ci", secrets, a -> {
            adminsBuilt.incrementAndGet();
            assertThat(a).containsEntry("backend", "garage");
            return admin;
        }, (t, raw, text) -> {
            metadataChecks.add(raw + " " + text);
            return committedRows;
        }, (t, c) -> {
            listedWith.add(c);
            return sharedObject;
        }, records, CLOCK);
    }
    StorageProvision.Result run() {
        return provision().run(T, "fictional-operator@example.invalid");
    }
    void assertRefusedBeforeAnything(StorageProvision.Result r, String code) {
        assertThat(r.outcome()).isEqualTo(StorageProvision.Outcome.REFUSED);
        assertThat(r.code()).isEqualTo(code);
        assertThat(r.message()).contains(code.equals("BACKEND_NOT_SUPPORTED") ? "garage only" : T.toString());
        assertThat(admin.calls).as("admin calls").isEmpty();
        assertThat(adminsBuilt).hasValue(0);
        assertThat(secrets.writes).as("Vault writes").isEmpty();
        assertThat(records.recorded).isEmpty();
    }
    @Test
    void anInvalidEntryIsRefused() {
        secrets.layout = Map.of("storage.layout", "dedicated", "storage.layout.reason", "retention-profile", "storage.layout.approval-ref",
                "DEC-2026-12-13-fictional");
        assertRefusedBeforeAnything(run(), "LAYOUT_INVALID");
        assertThat(records.refusals).isEmpty();
    }
    @Test
    void aSharedOrMissingEntryIsRefused() {
        secrets.layout = null;
        assertRefusedBeforeAnything(run(), "LAYOUT_NOT_DEDICATED");
        secrets.layout = Map.of("storage.layout", "shared");
        assertRefusedBeforeAnything(run(), "LAYOUT_NOT_DEDICATED");
        assertThat(metadataChecks).isEmpty();
    }
    @Test
    void anUnsupportedBackendIsRefused() {
        for (String backend : new String[] {"aws-s3", "ceph-rgw", "", "Garage"}) {
            secrets.admin.put("backend", backend);
            assertRefusedBeforeAnything(run(), "BACKEND_NOT_SUPPORTED");
        }
        secrets.admin.remove("backend");
        assertRefusedBeforeAnything(run(), "BACKEND_NOT_SUPPORTED");
        assertThat(metadataChecks).isEmpty();
    }
    @Test
    void aMissingAdminCredentialFails() {
        secrets.admin = null;
        assertThatThrownBy(this::run).isInstanceOf(IllegalStateException.class).hasMessageContaining("kv/platform/storage/admin");
        assertThat(admin.calls).isEmpty();
    }
    @Test
    void committedRowsNamingASharedBucketRefuseTheChangeWithOneAuditEventAndCreateNothing() {
        committedRows = true;
        StorageProvision.Result r = run();
        assertRefusedBeforeAnything(r, StorageInitializer.LAYOUT_CHANGE_REQUIRES_MIGRATION);
        assertThat(r.message()).contains(StorageInitializer.MIGRATION_MESSAGE).contains("ADR-022");
        assertThat(metadataChecks).containsExactly("autoreliance-raw-ci autoreliance-text-ci");
        assertThat(records.refusals).containsExactly("LAYOUT_CHANGE_REQUIRES_MIGRATION " + T + " DEC-2026-12-13-fictional-retention");
    }
    @Test
    void aSharedObjectListedWithTheTenantsCurrentCredentialRefusesTheChange() {
        StorageCredentials shared = new StorageCredentials("GKSHAREDFICTIONAL", "FICTIONAL-SHARED-SECRET");
        secrets.credentials.put(ProvisionSecrets.LEGACY_INTEGRATION, shared);
        sharedObject = true;
        assertRefusedBeforeAnything(run(), StorageInitializer.LAYOUT_CHANGE_REQUIRES_MIGRATION);
        assertThat(listedWith).containsExactly(shared);
        assertThat(records.refusals).hasSize(1);
    }
    @Test
    void aTenantWithoutACredentialHasNeverBeenServedSoTheRowsAreTheWholeCheck() {
        sharedObject = true; // would refuse, but there is no credential to list with
        StorageProvision.Result r = run();
        assertThat(r.outcome()).isEqualTo(StorageProvision.Outcome.PROVISIONED);
        assertThat(listedWith).isEmpty();
    }
    @Test
    void theFirstRunCreatesTheBucketsKeysGrantsAndCredentialsThenRecordsOnce() {
        StorageCredentials shared = new StorageCredentials("GKSHAREDFICTIONAL", "FICTIONAL-SHARED-SECRET");
        secrets.credentials.put(ProvisionSecrets.LEGACY_INTEGRATION, shared);
        secrets.credentials.put(ProvisionSecrets.DATA_READINESS, new StorageCredentials("GKSHAREDREADER", "FICTIONAL-READER-SECRET"));
        StorageProvision.Result r = run();
        assertThat(r.outcome()).isEqualTo(StorageProvision.Outcome.PROVISIONED);
        assertThat(r.message()).contains(RAW, TEXT, "DEC-2026-12-13-fictional-retention", "roll out data-platform");
        String li = admin.keys.get("legacy-integration-" + T).accessKeyId();
        String dr = admin.keys.get("data-readiness-" + T).accessKeyId();
        assertThat(admin.calls).containsExactly("bucket " + RAW, "bucket " + TEXT, "key legacy-integration-" + T, "key data-readiness-" + T,
                "grant " + RAW + " " + li + " r=true w=true", "grant " + TEXT + " " + li + " r=true w=true",
                "grant " + TEXT + " " + dr + " r=true w=false", "grant " + RAW + " " + dr + " r=false w=false");
        // The shared credentials are replaced: a dedicated tenant keeps no access to the shared buckets.
        assertThat(secrets.writes).containsExactly(ProvisionSecrets.LEGACY_INTEGRATION, ProvisionSecrets.DATA_READINESS);
        assertThat(secrets.credentials.get(ProvisionSecrets.LEGACY_INTEGRATION).accessKeyId()).isEqualTo(li);
        assertThat(secrets.credentials.get(ProvisionSecrets.DATA_READINESS).accessKeyId()).isEqualTo(dr);
        assertThat(records.recorded).hasSize(1);
        ProvisionRecords.Provisioned p = records.recorded.get(0);
        assertThat(List.of(p.rawBucket(), p.textBucket(), p.operator(), p.layout().reason(), p.layout().approvalRef(), p.layout().approvedAt()))
                .containsExactly(RAW, TEXT, "fictional-operator@example.invalid", "retention-profile", "DEC-2026-12-13-fictional-retention",
                        "2026-12-13");
        assertThat(records.refusals).isEmpty();
        assertNoSecretIn(r);
    }
    @Test
    void aReRunCreatesNothingWritesNothingAndRecordsNothing() {
        run();
        admin.calls.clear();
        secrets.writes.clear();
        StorageProvision.Result again = run();
        assertThat(again.outcome()).isEqualTo(StorageProvision.Outcome.UNCHANGED);
        assertThat(again.message()).endsWith("already provisioned; nothing changed");
        assertThat(secrets.writes).isEmpty();
        assertThat(records.recorded).hasSize(1);
        assertThat(admin.calls).filteredOn(c -> c.startsWith("grant")).hasSize(4); // the grants are set again, idempotently
        assertNoSecretIn(again);
    }
    @Test
    void aReRunRepairsADriftedCredentialWithoutASecondRecord() {
        run();
        secrets.credentials.put(ProvisionSecrets.DATA_READINESS, new StorageCredentials("GKSTALE", "FICTIONAL-STALE"));
        secrets.writes.clear();
        StorageProvision.Result again = run();
        assertThat(again.outcome()).isEqualTo(StorageProvision.Outcome.UNCHANGED);
        assertThat(again.message()).contains("repaired: credential data-readiness");
        assertThat(secrets.writes).containsExactly(ProvisionSecrets.DATA_READINESS);
        assertThat(records.recorded).hasSize(1);
    }
    @Test
    void aConcurrentRunThatRecordedFirstLeavesThisRunUnchanged() {
        records.concurrent = true;
        assertThat(run().outcome()).isEqualTo(StorageProvision.Outcome.UNCHANGED);
    }
    void assertNoSecretIn(StorageProvision.Result r) {
        for (StorageAdmin.Key k : admin.keys.values()) {
            assertThat(r.message()).doesNotContain(k.secretAccessKey()).doesNotContain(k.accessKeyId());
        }
        assertThat(r.message()).doesNotContain("FICTIONAL-ADMIN");
    }
}
