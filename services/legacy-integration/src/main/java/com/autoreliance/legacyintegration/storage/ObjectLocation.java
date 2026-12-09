package com.autoreliance.legacyintegration.storage;
/** A bucket and key, as the metadata columns ({@code object_bucket}, {@code object_key}) hold them; {@link #uri()} is the event's objectStoreUri. */
public record ObjectLocation(String bucket, String key) {
    public String uri() {
        return "s3://" + bucket + "/" + key;
    }
}
