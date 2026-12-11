package com.autoreliance.legacyintegration.storage;
import com.autoreliance.legacyintegration.storage.conformance.Backend;
import com.autoreliance.legacyintegration.storage.conformance.Backend.Layout;
import com.autoreliance.legacyintegration.storage.conformance.ConformanceResults;
import com.autoreliance.legacyintegration.storage.conformance.ExternalBackend;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
/**
 * The conformance suite of the legacy-integration adapter against an external backend (task 7.9d; the checks are in
 * {@link StorageConformanceSuite}), for the pre-production runs against Ceph RGW and AWS S3. The backend is the file named by
 * {@code STORAGE_CONFORMANCE_BACKEND} ({@link ExternalBackend}); without it the suite does not run (every check is skipped as NOT RUN, and no
 * results file is written, so nothing is reported passed). Everything is pre-provisioned with the production policies of the design; the
 * suite creates no bucket, key, or policy, and deletes every object it wrote. Results: {@code java-<name>.json}.
 */
class StorageConformanceExternalTest extends StorageConformanceSuite {
    ExternalBackend config;
    /** The backend description; the SeaweedFS end-to-end test overrides it with one it provisions itself. */
    ExternalBackend config() throws Exception {
        return ExternalBackend.fromEnvironment(System::getenv).orElse(null);
    }
    ConformanceResults label(ExternalBackend c) {
        String evidence = c.smokeTest() ? ConformanceResults.SMOKE_TEST
                : "conformance on the external backend " + c.name() + (c.production() ? " (the production backend type)" : "");
        return new ConformanceResults("java-" + c.name(), evidence);
    }
    @Override
    ConformanceResults newResults() {
        return null; // created once the configuration is known, in provision()
    }
    @Override
    StorageSettings provision() throws Exception {
        config = config();
        Assumptions.assumeTrue(config != null, "NOT RUN: " + ExternalBackend.VARIABLE + " is not set");
        results = label(config);
        String env = config.env();
        scenarios.put(Layout.SHARED, new Scenario(Layout.SHARED, config.tenantA(), config.tenantB(), "autoreliance-raw-" + env,
                "autoreliance-text-" + env));
        scenarios.put(Layout.DEDICATED, new Scenario(Layout.DEDICATED, config.dedicated(), config.tenantB(),
                "autoreliance-raw-" + env + "-" + config.dedicated(), "autoreliance-text-" + env + "-" + config.dedicated()));
        return config.settings();
    }
    @Override
    Backend backend() {
        return config.backend();
    }
    @Override
    String env() {
        return config.env();
    }
    @Override
    UUID dedicatedTenant() {
        return config.dedicated();
    }
    @Override
    StorageSettings adapterSettings() {
        return config.settings();
    }
    String slot(UUID tenant) {
        return tenant.equals(config.tenantA()) ? "a" : tenant.equals(config.tenantB()) ? "b" : "dedicated";
    }
    @Override
    StorageCredentials legacyIntegration(UUID tenant) {
        return config.credential("legacy-integration:" + slot(tenant));
    }
    @Override
    StorageCredentials otherTenantCredential(Layout layout) {
        return config.credential("legacy-integration:b");
    }
    @Override
    StorageCredentials dataReadiness(Layout layout) {
        return config.credential(layout == Layout.SHARED ? "data-readiness:a" : "data-readiness:dedicated");
    }
    @Override
    StorageCredentials overBroadDataReadiness() {
        return config.credential("negative:data-readiness-over-broad");
    }
    @Override
    Fixture overBroadTenant() {
        return new Fixture(Layout.SHARED, config.credential("negative:tenant-b-over-broad"));
    }
    @Override
    boolean cleanUp() {
        return true;
    }
    @Override
    void release() {
    }
}
