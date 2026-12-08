package com.autoreliance.legacyintegration.acl;
/**
 * The Anti_Corruption_Layer refused a legacy record (task 7.2a): a key column missing or empty, a code with no mapping, a value of the wrong
 * shape, or a record kind with no mapper. The reason is a stable code naming the column, never its value. A rejected record is counted by
 * the run and never forwarded.
 */
public final class RecordRejected extends Exception {
    private final String reason;
    public RecordRejected(String reason) {
        super(reason);
        this.reason = reason;
    }
    public String reason() {
        return reason;
    }
}
