package com.autoreliance.legacyintegration.storage;
/** The two bucket roles of the object store (ADR-018): raw holds the original PDFs, text the large extracted text. */
public enum BucketRole {
    RAW("raw"), TEXT("text");
    public final String segment;
    BucketRole(String segment) {
        this.segment = segment;
    }
}
