package com.autoreliance.legacyintegration.storage;
import com.autoreliance.legacyintegration.storage.conformance.Backend;
import com.autoreliance.legacyintegration.storage.conformance.Backend.Layout;
import com.autoreliance.legacyintegration.storage.conformance.ComposeGarage;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults;
import java.util.UUID;
import org.testcontainers.junit.jupiter.Testcontainers;
/**
 * The conformance suite of the legacy-integration adapter against Garage (task 7.9a; the checks are in {@link StorageConformanceSuite}).
 * Garage runs as compose runs it and platform/garage/bootstrap.sh creates the two shared buckets and the two dev keys, unchanged; the
 * dedicated bucket pair, its key, and the negative-fixture keys are made with the Garage CLI in the throwaway container. In dev every tenant
 * shares the one legacy-integration key and the one data-readiness key, as in compose. Results: {@code java-garage.json}.
 */
@Testcontainers(disabledWithoutDocker = true)
class StorageConformanceGarageTest extends StorageConformanceSuite {
    static final String ENV = "dev";
    ComposeGarage garage;
    UUID dedicated;
    StorageCredentials dedicatedKey;
    @Override
    Backend backend() {
        return Backend.GARAGE;
    }
    @Override
    ConformanceResults newResults() {
        return new ConformanceResults("java-garage");
    }
    @Override
    StorageSettings provision() throws Exception {
        garage = ComposeGarage.start();
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        scenarios.put(Layout.SHARED, new Scenario(Layout.SHARED, a, b, "autoreliance-raw-dev", "autoreliance-text-dev"));
        // Dedicated: an approved exception tenant with its own bucket pair and key, beside a shared tenant on the dev key. data-readiness
        // gets read on the dedicated text bucket only, as storage-provision would grant.
        dedicated = UUID.randomUUID();
        String raw = "autoreliance-raw-dev-" + dedicated;
        String text = "autoreliance-text-dev-" + dedicated;
        garage.createBucket(raw);
        garage.createBucket(text);
        dedicatedKey = garage.createKey("tenant-" + dedicated.toString().substring(0, 8));
        garage.allow(raw, dedicatedKey, true, true);
        garage.allow(text, dedicatedKey, true, true);
        garage.allow(text, garage.dataReadiness, true, false);
        scenarios.put(Layout.DEDICATED, new Scenario(Layout.DEDICATED, dedicated, UUID.randomUUID(), raw, text));
        return garage.settings();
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
        return tenant.equals(dedicated) ? dedicatedKey : garage.legacyIntegration;
    }
    @Override
    StorageCredentials otherTenantCredential(Layout layout) {
        return garage.legacyIntegration; // tenant B's dev credential
    }
    @Override
    StorageCredentials dataReadiness(Layout layout) {
        return garage.dataReadiness;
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
