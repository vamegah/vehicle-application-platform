package com.autoreliance.configurationassurance.rules;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * A tenant's effective rule set (task 10.2, Req 7.8; decided by the user on 2026-12-24): the six built-in rules, each enabled unless the
 * tenant's configuration disables it. The version is derived from the definition, {@code rs-} and the first 12 hex digits of the SHA-256
 * of its canonical text, so any change to a rule's identity, category, description, or enabled flag yields a new version and the same
 * definition always yields the same version. At least one rule must stay enabled.
 */
public record RuleSet(String version, List<Entry> rules) {

    /** One rule of the set as the contract's RuleSet lists it. */
    public record Entry(String ruleId, String ruleCategory, boolean enabled, String description) {
    }

    /** The built-in rules, in rule ID order. */
    public static final List<Rule> CATALOG = List.of(new CalibrationPresenceRule(), new FirmwareDependencyRule(), new HardwareRevisionCompatibilityRule(),
            new ProgrammingReadinessRule(), new CommunicationProtocolRule(), new RegionalConfigurationRule()).stream()
            .sorted(Comparator.comparing(Rule::id)).toList();

    static final Map<String, Rule> BY_ID = CATALOG.stream().collect(Collectors.toUnmodifiableMap(Rule::id, Function.identity()));

    /** The effective rule set with {@code disabled} rule IDs switched off. */
    public static RuleSet effective(Set<String> disabled) {
        for (String id : disabled) {
            if (!BY_ID.containsKey(id)) {
                throw new IllegalArgumentException("no built-in rule " + id + " to disable");
            }
        }
        List<Entry> entries = CATALOG.stream().map(r -> new Entry(r.id(), r.category(), !disabled.contains(r.id()), r.description())).toList();
        if (entries.stream().noneMatch(Entry::enabled)) {
            throw new IllegalArgumentException("a rule set needs at least one enabled rule");
        }
        return new RuleSet(version(entries), entries);
    }

    /** The canonical text of a definition: one line per rule in rule ID order. */
    static String canonical(List<Entry> entries) {
        StringBuilder out = new StringBuilder();
        entries.stream().sorted(Comparator.comparing(Entry::ruleId))
                .forEach(e -> out.append(e.ruleId()).append('|').append(e.ruleCategory()).append('|').append(e.enabled()).append('|').append(e.description())
                        .append('\n'));
        return out.toString();
    }

    static String version(List<Entry> entries) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical(entries).getBytes(StandardCharsets.UTF_8));
            return "rs-" + HexFormat.of().formatHex(digest).substring(0, 12);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The enabled rules, in rule ID order. */
    public List<Rule> enabledRules() {
        return rules.stream().filter(Entry::enabled).map(e -> BY_ID.get(e.ruleId())).toList();
    }
}
