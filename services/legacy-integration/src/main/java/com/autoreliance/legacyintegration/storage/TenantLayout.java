package com.autoreliance.legacyintegration.storage;
import java.time.Instant;
import java.util.UUID;
/**
 * The resolved storage layout of one tenant (task 7.7, ADR-018, ADR-021): {@code shared} (the default) puts the tenant under its own key
 * prefix in the two environment buckets {@code autoreliance-raw-<env>} and {@code autoreliance-text-<env>}; {@code dedicated} (an approved
 * exception) gives it {@code autoreliance-raw-<env>-<tenantId>} and {@code autoreliance-text-<env>-<tenantId>}. The key form is the same for
 * both, so the layout changes resolved configuration only, never a code path. {@code vaultVersion} and {@code loadedAt} are what the layout
 * cache endpoint reports (task 7.17).
 */
public record TenantLayout(UUID tenantId, Layout layout, String env, Integer vaultVersion, Instant loadedAt, String reason, String approvalRef,
        String approvedAt) {
    public enum Layout {
        SHARED("shared"), DEDICATED("dedicated");
        public final String value;
        Layout(String value) {
            this.value = value;
        }
    }
    public String bucket(BucketRole role) {
        return "autoreliance-" + role.segment + "-" + env + (layout == Layout.DEDICATED ? "-" + tenantId : "");
    }
    /** The key prefix of the tenant in a role's bucket: {@code <tenantId>/<role>/}. */
    public String prefix(BucketRole role) {
        return tenantId + "/" + role.segment + "/";
    }
}
