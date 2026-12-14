package com.autoreliance.legacyintegration.provision;
/**
 * The object-store administration that {@code storage-provision} needs for one dedicated bucket pair (task 7.12b, ADR-018). Every
 * operation checks before it creates, so a second run changes nothing. Phase 1 implements Garage only ({@link GarageStorageAdmin}); on
 * AWS S3 (a Terraform module beside {@code tenant-policy}) and Ceph RGW the command refuses, as open items. No implementation logs a
 * secret.
 */
public interface StorageAdmin {
    /** A key of the store: its access key id and secret, and whether this call created it. {@link #toString()} hides both values. */
    record Key(String accessKeyId, String secretAccessKey, boolean created) {
        @Override
        public String toString() {
            return "Key[redacted, created=" + created + "]";
        }
    }
    /** Creates the bucket when it does not exist; returns whether it was created. */
    boolean ensureBucket(String name);
    /** The key with this name, created when none exists; more than one key with the name is an error (fail closed). */
    Key ensureKey(String name);
    /** Sets the key's permissions on the bucket to exactly {@code read} and {@code write}; the owner permission is always removed. */
    void grant(String bucket, String accessKeyId, boolean read, boolean write);
}
