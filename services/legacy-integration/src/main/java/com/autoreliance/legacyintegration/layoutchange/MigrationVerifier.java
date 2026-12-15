package com.autoreliance.legacyintegration.layoutchange;
import java.util.List;
import java.util.Map;
import java.util.Objects;
/**
 * The verification contract of the background migration, phase (b) of the three-phase layout change (task 7.16; design "Tenant storage
 * onboarding and layout change", ADR-022). For each object under the tenant's old layout, the job copies the object to the new layout, then
 * reads both back and compares three SHA-256 values: the old object's, the new object's, and the one recorded in the {@code document} or
 * {@code document_extraction} metadata row. The migration is verified only when every object has three equal hashes and the new layout
 * holds no object that the old layout lacks. Any mismatch, missing object, or read error leaves it unverified and lists the offending keys.
 * <p>
 * The key form is the same under both layouts ({@code <tenantId>/<role>/documents/...}); only the bucket differs, so the three inputs are
 * keyed by the object key. Phase 1 ships this contract and its pure implementation ({@link HashVerification}); the copy itself is not
 * implemented ({@link LayoutMigrateCommand} refuses to run).
 */
@FunctionalInterface
public interface MigrationVerifier {
    /** One object as listed and read back: its SHA-256 (64 lowercase hex), or a read error. */
    record Read(String sha256, String error) {
        public static Read hash(String sha256) {
            return new Read(Objects.requireNonNull(sha256), null);
        }
        public static Read failed(String error) {
            return new Read(null, Objects.requireNonNull(error));
        }
        public boolean failed() {
            return error != null;
        }
    }
    enum Reason {
        /** The old and the new object's SHA-256 differ. */
        OLD_NEW_MISMATCH,
        /** The recorded metadata SHA-256 differs from the objects'. */
        METADATA_MISMATCH,
        /** The old layout has the object and the new one does not. */
        MISSING_NEW,
        /** No metadata row records the old object. */
        MISSING_METADATA,
        /** A metadata row records an object the old layout does not have (decided by the user on 2026-12-15). */
        MISSING_OLD,
        /** The new layout has an object the old layout does not. */
        EXTRA_NEW,
        /** The old or the new object could not be read. */
        READ_ERROR
    }
    record Offence(String key, Reason reason) {
    }
    /** Verified only when {@link #offences()} is empty. */
    record Result(boolean verified, List<Offence> offences) {
    }
    /**
     * @param oldObjects the objects under the old layout, by key
     * @param newObjects the objects under the new layout, by key
     * @param metadata   the SHA-256 recorded in the metadata rows, by object key
     */
    Result verify(Map<String, Read> oldObjects, Map<String, Read> newObjects, Map<String, String> metadata);
}
