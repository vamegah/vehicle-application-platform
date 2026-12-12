package com.autoreliance.legacyintegration.storage;
/**
 * A StorageProvider failure with a stable code (task 7.7). {@link Refused} is raised before any request is sent; the other kinds come from
 * the store. A message names the code and never a credential, a bucket owner's value, or object content.
 */
public class StorageException extends RuntimeException {
    private final String code;
    StorageException(String code, String message) {
        super(code + ": " + message);
        this.code = code;
    }
    public String code() {
        return code;
    }
    /** The adapter refused the operation before sending a request (wrong bucket, wrong key, unknown tenant, invalid layout). */
    public static final class Refused extends StorageException {
        public Refused(String code, String message) {
            super(code, message);
        }
    }
    /** The store denied the request (403, or an unknown or invalid credential). */
    public static final class AccessDenied extends StorageException {
        public AccessDenied() {
            super("STORAGE_ACCESS_DENIED", "the object store denied the request");
        }
    }
    /** The object does not exist. */
    public static final class NotFound extends StorageException {
        public NotFound() {
            super("STORAGE_NOT_FOUND", "no such object");
        }
    }
    /** The object's SHA-256 is not the expected one, on put or on get. */
    public static final class IntegrityFailure extends StorageException {
        public IntegrityFailure(String message) {
            super("STORAGE_INTEGRITY_FAILURE", message);
        }
    }
    /**
     * Under SSE-KMS, the store's put response did not confirm {@code aws:kms} with the tenant's key (task 7.10). The object was deleted and
     * the put failed; retrying does not help until the store's configuration is corrected.
     */
    public static final class EncryptionNotApplied extends StorageException {
        public EncryptionNotApplied() {
            super("STORAGE_ENCRYPTION_NOT_APPLIED", "the object store did not confirm SSE-KMS with the tenant's key; the object was deleted");
        }
    }
    /** The store rejected the request with a client error other than access denied, not found, or a digest mismatch. */
    public static final class RequestFailed extends StorageException {
        public RequestFailed(String message) {
            super("STORAGE_REQUEST_FAILED", message);
        }
    }
    /** The store could not be reached or answered with a server error. */
    public static final class Unavailable extends StorageException {
        public Unavailable(String message) {
            super("STORAGE_UNAVAILABLE", message);
        }
    }
}
