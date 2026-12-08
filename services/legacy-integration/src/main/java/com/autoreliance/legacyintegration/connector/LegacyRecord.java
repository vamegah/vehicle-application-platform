package com.autoreliance.legacyintegration.connector;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
/**
 * One record as a legacy source system delivers it (task 7.2a): the source system, the record kind (which tells the Anti_Corruption_Layer
 * which mapper applies, for example {@code erp.material}), the legacy columns by their legacy names, and the record version when the
 * source provides one. A legacy record never leaves the context: only the ACL's contract payload does. Values are strings, numbers,
 * lists of column maps (for line items), or null.
 */
public record LegacyRecord(String sourceSystem, String kind, Map<String, Object> columns, Long sourceVersion) {
    public LegacyRecord {
        Objects.requireNonNull(sourceSystem, "sourceSystem");
        Objects.requireNonNull(kind, "kind");
        columns = Collections.unmodifiableMap(new HashMap<>(Objects.requireNonNull(columns, "columns"))); // a legacy value may be null
        if (sourceVersion != null && sourceVersion < 1) {
            throw new IllegalArgumentException("a source record version is a positive integer");
        }
    }
    public static LegacyRecord of(String sourceSystem, String kind, Map<String, Object> columns) {
        return new LegacyRecord(sourceSystem, kind, columns, null);
    }
    /** The columns are fictional legacy data, never a credential; still, they are not printed. */
    @Override
    public String toString() {
        return "LegacyRecord[" + sourceSystem + ", " + kind + ", " + columns.size() + " columns, version " + sourceVersion + "]";
    }
}
