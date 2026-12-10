package com.autoreliance.legacyintegration.extraction;
/**
 * A poison-PDF failure with one of the six reasons of the {@code dlt.legacy-integration-extraction} contract (task 7.5b). Each counts
 * toward {@code extraction.max-attempts}. The detail is a short diagnostic (at most 1,024 characters) and never document content.
 */
public final class ExtractionFailure extends Exception {
    public enum Reason {
        CORRUPT("corrupt"), ENCRYPTED("encrypted"), TOO_LARGE("too-large"), TOO_MANY_PAGES("too-many-pages"), TIMEOUT("timeout"),
        TEXT_TOO_LARGE("text-too-large"),
        /** Not a poison PDF: the store or the database stayed unavailable for the whole transient retry budget. */
        STORAGE_UNAVAILABLE("storage-unavailable");
        public final String value;
        Reason(String value) {
            this.value = value;
        }
    }
    private final Reason reason;
    public ExtractionFailure(Reason reason, String detail) {
        super(detail.length() > 1024 ? detail.substring(0, 1024) : detail);
        this.reason = reason;
    }
    public Reason reason() {
        return reason;
    }
    public String detail() {
        return getMessage();
    }
}
