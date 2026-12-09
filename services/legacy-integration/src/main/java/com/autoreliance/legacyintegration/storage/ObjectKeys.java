package com.autoreliance.legacyintegration.storage;
import java.util.UUID;
import java.util.regex.Pattern;
/**
 * The one key builder (task 7.7, ADR-018), for both layouts: {@code <tenantId>/raw/documents/<documentId>/<contentSha256>.pdf} and
 * {@code <tenantId>/text/documents/<documentId>/<textSha256>.txt}, and the per-operation key check of the adapter.
 */
public final class ObjectKeys {
    private static final Pattern SHA256 = Pattern.compile("^[0-9a-f]{64}$");
    private ObjectKeys() {
    }
    public static String raw(UUID tenantId, UUID documentId, String contentSha256) {
        return tenantId + "/raw/documents/" + documentId + "/" + sha(contentSha256) + ".pdf";
    }
    public static String text(UUID tenantId, UUID documentId, String textSha256) {
        return tenantId + "/text/documents/" + documentId + "/" + sha(textSha256) + ".txt";
    }
    private static String sha(String value) {
        if (value == null || !SHA256.matcher(value).matches()) {
            throw new IllegalArgumentException("a SHA-256 is 64 lowercase hex characters");
        }
        return value;
    }
    /**
     * Refuses a location whose bucket is not exactly the one the layout resolves to for the role (another tenant's bucket, the other role's
     * bucket, or a name that only shares a prefix with it), or whose key fails {@link #check(TenantLayout, BucketRole, String)}.
     */
    static void check(TenantLayout layout, BucketRole role, ObjectLocation location) {
        if (location == null || !layout.bucket(role).equals(location.bucket())) {
            throw new StorageException.Refused("BUCKET_NOT_TENANTS", "the bucket is not the tenant's " + role.segment + " bucket");
        }
        check(layout, role, location.key());
    }
    /**
     * Refuses a key outside {@code <tenantId>/<role>/}: one that does not start with the prefix, or that holds an empty, {@code .}, or
     * {@code ..} segment, a backslash, or a control character (so no traversal can leave the prefix).
     */
    static void check(TenantLayout layout, BucketRole role, String key) {
        if (key == null || !key.startsWith(layout.prefix(role)) || key.length() <= layout.prefix(role).length() || key.length() > 1024) {
            throw new StorageException.Refused("KEY_NOT_TENANTS", "the key is not under the tenant's " + role.segment + " prefix");
        }
        if (key.indexOf('\\') >= 0 || key.chars().anyMatch(ch -> ch < 0x20 || ch == 0x7f)) {
            throw new StorageException.Refused("KEY_NOT_TENANTS", "the key holds a backslash or a control character");
        }
        for (String segment : key.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                throw new StorageException.Refused("KEY_NOT_TENANTS", "the key holds an empty, . or .. segment");
            }
        }
    }
}
