package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
/**
 * Reads legacy column values for the Anti_Corruption_Layer (task 7.2a). Legacy values are trimmed; an empty value is missing. The fictional
 * legacy formats are translated to the contract's: timestamps {@code yyyy-MM-dd HH:mm:ss} in UTC become RFC 3339 instants with {@code Z},
 * dates {@code yyyyMMdd} become ISO dates, and legacy codes go through each mapper's own table. No method returns a legacy column name.
 */
final class Columns {
    private static final DateTimeFormatter LEGACY_TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DateTimeFormatter LEGACY_DATE = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final DateTimeFormatter RFC3339 = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'");
    private final Map<String, Object> columns;
    private Columns(Map<String, Object> columns) {
        this.columns = columns;
    }
    static Columns of(LegacyRecord record) {
        return new Columns(record.columns());
    }
    static Columns of(Map<String, Object> columns) {
        return new Columns(columns);
    }
    /** A required text column; rejected as {@code missing-column:<name>} when absent or empty after trimming. */
    String required(String name) throws RecordRejected {
        String value = optional(name);
        if (value == null) {
            throw new RecordRejected("missing-column:" + name.toLowerCase());
        }
        return value;
    }
    /** An optional text column, trimmed; null when absent or empty. */
    String optional(String name) throws RecordRejected {
        Object value = columns.get(name);
        if (value == null) {
            return null;
        }
        if (!(value instanceof String) && !(value instanceof Number)) {
            throw new RecordRejected("malformed-column:" + name.toLowerCase());
        }
        String text = value.toString().strip();
        return text.isEmpty() ? null : text;
    }
    long requiredInteger(String name, long min) throws RecordRejected {
        String text = required(name);
        try {
            long value = Long.parseLong(text);
            if (value < min) {
                throw new RecordRejected("malformed-column:" + name.toLowerCase());
            }
            return value;
        } catch (NumberFormatException e) {
            throw new RecordRejected("malformed-column:" + name.toLowerCase());
        }
    }
    String requiredTimestamp(String name) throws RecordRejected {
        String text = required(name);
        try {
            return LocalDateTime.parse(text, LEGACY_TIMESTAMP).atOffset(ZoneOffset.UTC).format(RFC3339);
        } catch (DateTimeParseException e) {
            throw new RecordRejected("malformed-column:" + name.toLowerCase());
        }
    }
    String optionalDate(String name) throws RecordRejected {
        String text = optional(name);
        if (text == null) {
            return null;
        }
        try {
            return LocalDate.parse(text, LEGACY_DATE).toString();
        } catch (DateTimeParseException e) {
            throw new RecordRejected("malformed-column:" + name.toLowerCase());
        }
    }
    /** A required legacy code translated through the mapper's table; an unknown code is {@code unmapped-code:<name>}. */
    String code(String name, Map<String, String> table) throws RecordRejected {
        String code = required(name);
        String mapped = table.get(code.toUpperCase());
        if (mapped == null) {
            throw new RecordRejected("unmapped-code:" + name.toLowerCase());
        }
        return mapped;
    }
    /** A list of line-item column maps; an absent list is empty. */
    @SuppressWarnings("unchecked")
    List<Columns> items(String name) throws RecordRejected {
        Object value = columns.get(name);
        if (value == null) {
            return List.of();
        }
        if (!(value instanceof List<?> list)) {
            throw new RecordRejected("malformed-column:" + name.toLowerCase());
        }
        List<Columns> out = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> map)) {
                throw new RecordRejected("malformed-column:" + name.toLowerCase());
            }
            out.add(new Columns((Map<String, Object>) map));
        }
        return out;
    }
}
