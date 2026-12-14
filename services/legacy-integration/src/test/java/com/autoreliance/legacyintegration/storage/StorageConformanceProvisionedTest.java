package com.autoreliance.legacyintegration.storage;
import com.autoreliance.legacyintegration.provision.ProvisionRecords;
import com.autoreliance.legacyintegration.provision.ProvisionSecrets;
import com.autoreliance.legacyintegration.provision.StorageProvision;
import com.autoreliance.legacyintegration.storage.conformance.Backend;
import com.autoreliance.legacyintegration.storage.conformance.Backend.Layout;
import com.autoreliance.legacyintegration.storage.conformance.ComposeGarage;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.testcontainers.junit.jupiter.Testcontainers;
/**
 * The conformance suite on a dedicated bucket pair created by storage-provision (task 7.12c; the checks are in
 * {@link StorageConformanceSuite}). Garage runs as compose runs it (bootstrap.sh unchanged, the two shared buckets and the two dev keys);
 * the dedicated pair, its two keys, and their grants are made by {@link StorageProvision} with the Garage admin API, as the
 * {@code storage-provision} command makes them, and the dedicated tenant's credentials are the ones the procedure wrote (to an in-memory
 * stand-in for Vault; the Vault path itself is covered by {@code StorageProvisionEndToEndTest}). Only the over-broad negative fixtures are
 * made with the Garage CLI. Results: {@code java-garage-provisioned.json}.
 */
@Testcontainers(disabledWithoutDocker = true)
class StorageConformanceProvisionedTest extends StorageConformanceSuite {
    static final String ENV = "dev";
    ComposeGarage garage;
    UUID dedicated;
    final Map<String, StorageCredentials> written = new HashMap<>();
    @Override
    Backend backend() {
        return Backend.GARAGE;
    }
    @Override
    ConformanceResults newResults() {
        return new ConformanceResults("java-garage-provisioned");
    }
    @Override
    StorageSettings provision() throws Exception {
        garage = ComposeGarage.start();
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        scenarios.put(Layout.SHARED, new Scenario(Layout.SHARED, a, b, "autoreliance-raw-dev", "autoreliance-text-dev"));
        dedicated = UUID.randomUUID();
        Map<String, String> entry = Map.of("storage.layout", "dedicated", "storage.layout.reason", "physical-isolation",
                "storage.layout.approval-ref", "DEC-2026-12-14-fictional-conformance", "storage.layout.approved-at", "2026-12-14");
        StorageSettings settings = garage.settings();
        ProvisionSecrets secrets = new ProvisionSecrets() {
            @Override
            public Map<String, String> admin() {
                return Map.of("backend", "garage", "adminUrl", garage.adminUrl().toString(), "adminToken", garage.adminToken());
            }
            @Override
            public StorageSettings settings() {
                return settings;
            }
            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return new LayoutResolver.Entry(entry, 1);
            }
            @Override
            public StorageCredentials credential(UUID tenantId, String role) {
                return written.get(role);
            }
            @Override
            public void writeCredential(UUID tenantId, String role, StorageCredentials credential) {
                written.put(role, credential);
            }
        };
        ProvisionRecords records = new ProvisionRecords() {
            boolean recorded;
            @Override
            public boolean recorded(UUID tenantId) {
                return recorded;
            }
            @Override
            public boolean record(Provisioned provisioned) {
                recorded = true;
                return true;
            }
            @Override
            public void refused(TenantLayout layout, String code, String message) {
                throw new AssertionError("a fresh tenant is not refused: " + code);
            }
        };
        StorageProvision.Result result = new StorageProvision(ENV, secrets, admin -> StorageProvision.garage(admin, Duration.ofSeconds(10)),
                (t, raw, text) -> false, (t, c) -> false, records, Clock.systemUTC()).run(dedicated, "fictional-conformance-operator");
        if (result.outcome() != StorageProvision.Outcome.PROVISIONED) {
            throw new IllegalStateException("storage-provision did not provision the dedicated tenant: " + result.code());
        }
        Thread.sleep(2000); // grant propagation
        scenarios.put(Layout.DEDICATED, new Scenario(Layout.DEDICATED, dedicated, UUID.randomUUID(), "autoreliance-raw-dev-" + dedicated,
                "autoreliance-text-dev-" + dedicated));
        return settings;
    }
    @Override
    String env() {
        return ENV;
    }
    @Override
    UUID dedicatedTenant() {
        return dedicated;
    }
    @Override
    StorageSettings adapterSettings() {
        return garage.settings();
    }
    @Override
    StorageCredentials legacyIntegration(UUID tenant) {
        return tenant.equals(dedicated) ? written.get(ProvisionSecrets.LEGACY_INTEGRATION) : garage.legacyIntegration;
    }
    @Override
    StorageCredentials otherTenantCredential(Layout layout) {
        return garage.legacyIntegration;
    }
    @Override
    StorageCredentials dataReadiness(Layout layout) {
        return layout == Layout.DEDICATED ? written.get(ProvisionSecrets.DATA_READINESS) : garage.dataReadiness;
    }
    @Override
    StorageCredentials overBroadDataReadiness() throws Exception {
        StorageCredentials overBroad = garage.createKey("data-readiness-over-broad");
        Scenario s = scenarios.get(Layout.SHARED);
        garage.allow(s.rawBucket(), overBroad, true, false);
        garage.allow(s.textBucket(), overBroad, true, true);
        return overBroad;
    }
    @Override
    Fixture overBroadTenant() throws Exception {
        StorageCredentials overBroad = garage.createKey("tenant-b-over-broad");
        garage.allow(scenarios.get(Layout.DEDICATED).textBucket(), overBroad, true, false);
        return new Fixture(Layout.DEDICATED, overBroad);
    }
    @Override
    boolean cleanUp() {
        return false;
    }
    @Override
    void release() {
        if (garage != null) {
            garage.close();
        }
    }
}
