package com.autoreliance.configurationassurance.rules;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A version range of a DEPENDS_ON relationship (task 10.2): comma-separated comparators, each one of {@code >=}, {@code >}, {@code <=},
 * {@code <}, {@code =} and a dotted version, all of which must hold, for example {@code >=4.2.0,<5.0.0}. Versions compare segment by segment,
 * numerically when both segments are numbers and as text otherwise; a missing segment counts as 0. {@link #parse} is empty for a malformed
 * range, which the rule records as missing data rather than guessing.
 */
final class VersionRange {

    private static final Pattern COMPARATOR = Pattern.compile("^(>=|<=|>|<|=)\\s*([0-9A-Za-z][0-9A-Za-z.+-]{0,63})$");

    private record Comparator(String op, String version) {
    }

    private final List<Comparator> comparators;

    private VersionRange(List<Comparator> comparators) {
        this.comparators = comparators;
    }

    static Optional<VersionRange> parse(String text) {
        List<Comparator> out = new ArrayList<>();
        for (String part : text.split(",")) {
            Matcher m = COMPARATOR.matcher(part.strip());
            if (!m.matches()) {
                return Optional.empty();
            }
            out.add(new Comparator(m.group(1), m.group(2)));
        }
        return out.isEmpty() ? Optional.empty() : Optional.of(new VersionRange(List.copyOf(out)));
    }

    boolean contains(String version) {
        for (Comparator c : comparators) {
            int cmp = compare(version, c.version());
            boolean ok = switch (c.op()) {
                case ">=" -> cmp >= 0;
                case ">" -> cmp > 0;
                case "<=" -> cmp <= 0;
                case "<" -> cmp < 0;
                default -> cmp == 0;
            };
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    static int compare(String a, String b) {
        String[] x = a.split("\\.");
        String[] y = b.split("\\.");
        for (int i = 0; i < Math.max(x.length, y.length); i++) {
            String p = i < x.length ? x[i] : "0";
            String q = i < y.length ? y[i] : "0";
            int c = p.matches("\\d{1,9}") && q.matches("\\d{1,9}") ? Integer.compare(Integer.parseInt(p), Integer.parseInt(q)) : p.compareTo(q);
            if (c != 0) {
                return c;
            }
        }
        return 0;
    }
}
