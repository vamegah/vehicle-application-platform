package com.autoreliance.events;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * RFC 8785 (JSON Canonicalization Scheme) form and the contentHash (design "Source key strategy").
 *
 * <p>Object members sorted by the UTF-16 code units of their names ({@link String#compareTo}), no insignificant
 * whitespace, strings escaped as in RFC 8785 section 3.2.2.2, and integers in decimal. The contracts carry only
 * strings, integers, booleans, arrays, and objects, so fractional numbers are rejected, integers outside the I-JSON
 * range (|n| greater than 2^53 - 1) are rejected, and lone surrogates are rejected. No third-party canonicalizer.
 */
public final class CanonicalJson {

    static final BigInteger MAX_SAFE = BigInteger.valueOf(9007199254740991L);

    private CanonicalJson() {
    }

    public static String canonical(JsonNode node) {
        StringBuilder out = new StringBuilder();
        write(node, out);
        return out.toString();
    }

    /** SHA-256, lowercase hex, of the RFC 8785 form of the payload, UTF-8 encoded. */
    public static String contentHash(JsonNode payload) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical(payload).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void write(JsonNode node, StringBuilder out) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            out.append("null");
        } else if (node.isBoolean()) {
            out.append(node.booleanValue() ? "true" : "false");
        } else if (node.isIntegralNumber()) {
            BigInteger value = node.bigIntegerValue();
            if (value.abs().compareTo(MAX_SAFE) > 0) {
                throw new IllegalArgumentException("canonical JSON: integer " + value + " is outside the I-JSON range");
            }
            out.append(value.toString());
        } else if (node.isNumber()) {
            throw new IllegalArgumentException("canonical JSON: fractional numbers are not supported (no contract payload has one)");
        } else if (node.isString()) {
            string(node.stringValue(), out);
        } else if (node.isArray()) {
            out.append('[');
            for (int i = 0; i < node.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                write(node.get(i), out);
            }
            out.append(']');
        } else if (node.isObject()) {
            List<String> names = new ArrayList<>(node.propertyNames());
            names.sort(String::compareTo); // UTF-16 code unit order
            out.append('{');
            for (int i = 0; i < names.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                string(names.get(i), out);
                out.append(':');
                write(node.get(names.get(i)), out);
            }
            out.append('}');
        } else {
            throw new IllegalArgumentException("canonical JSON: unsupported node type " + node.getNodeType());
        }
    }

    private static void string(String s, StringBuilder out) {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (i + 1 >= s.length() || !Character.isLowSurrogate(s.charAt(i + 1))) {
                    throw new IllegalArgumentException("canonical JSON: a string contains a lone surrogate");
                }
                out.append(c).append(s.charAt(++i));
                continue;
            }
            if (Character.isLowSurrogate(c)) {
                throw new IllegalArgumentException("canonical JSON: a string contains a lone surrogate");
            }
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }
}
