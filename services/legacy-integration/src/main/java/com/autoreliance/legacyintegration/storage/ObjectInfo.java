package com.autoreliance.legacyintegration.storage;
import java.time.Instant;
/** What the store reports for one object: its location, size, the SHA-256 stored as object metadata (null when absent), and last-modified time. */
public record ObjectInfo(ObjectLocation location, long size, String sha256, Instant lastModified) {
}
