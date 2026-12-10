package com.autoreliance.legacyintegration.storage.conformance;
/**
 * A backend of the conformance suite with its declared capability (task 7.9, ADR-014 as amended by ADR-018, ADR-020): {@code prefixPolicies}
 * is whether the store can scope a credential to a key prefix inside a bucket. False for Garage (per-bucket permissions only), true for
 * SeaweedFS, Ceph RGW, and AWS S3. The adapters never see it: it decides only which store-level tests apply.
 */
public record Backend(String name, boolean prefixPolicies) {
    public static final Backend GARAGE = new Backend("garage", false);
    public static final Backend SEAWEEDFS = new Backend("seaweedfs", true);
    public enum Layout {
        SHARED, DEDICATED
    }
    /**
     * Whether the store-level cross-tenant test applies. Under the dedicated layout tenants are separated by bucket grants, which every
     * backend has; under the shared layout only by prefix policies.
     */
    public boolean storeCrossTenantApplies(Layout layout) {
        return layout == Layout.DEDICATED || prefixPolicies;
    }
}
