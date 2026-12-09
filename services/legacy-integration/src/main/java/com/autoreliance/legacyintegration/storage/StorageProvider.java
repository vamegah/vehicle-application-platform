package com.autoreliance.legacyintegration.storage;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
/**
 * The object-store port of legacy-integration (task 7.7, ADR-012, ADR-018). Every operation takes the tenant the request runs for and a
 * bucket role, and refuses ({@link StorageException.Refused}) before any request a bucket that is not the one the tenant's layout resolves
 * to for the role, or a key outside {@code <tenantId>/<role>/}. Objects move as files, so a PDF is never held whole in memory.
 */
public interface StorageProvider {
    /** The location of {@code key} in the bucket the tenant's layout resolves to for the role (checked like every operation). */
    ObjectLocation locate(UUID tenantId, BucketRole role, String key);
    /** Uploads {@code file}, whose SHA-256 must be {@code sha256}; the SHA-256 is stored as object metadata. */
    ObjectInfo put(UUID tenantId, BucketRole role, ObjectLocation location, Path file, String sha256);
    /** Downloads the object to {@code target}, verifying its SHA-256 against the stored metadata and {@code expectedSha256}. */
    ObjectInfo get(UUID tenantId, BucketRole role, ObjectLocation location, Path target, String expectedSha256);
    /** The object's metadata, or empty when it does not exist. */
    Optional<ObjectInfo> head(UUID tenantId, BucketRole role, ObjectLocation location);
    /** Deletes one object (single-object DeleteObject); deleting an absent object succeeds. */
    void delete(UUID tenantId, BucketRole role, ObjectLocation location);
    /** The objects under the tenant's {@code <tenantId>/<role>/} prefix last modified before {@code cutoff}, oldest first. */
    List<ObjectInfo> listOlderThan(UUID tenantId, BucketRole role, Instant cutoff);
}
