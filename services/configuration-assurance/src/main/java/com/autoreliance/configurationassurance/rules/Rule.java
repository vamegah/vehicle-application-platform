package com.autoreliance.configurationassurance.rules;

import com.autoreliance.configurationassurance.rules.RuleInput.Facts;
import com.autoreliance.configurationassurance.rules.RuleInput.Node;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * One validation rule of the Config_Rule_Engine (task 10.2, Req 7.2, 7.3, 7.5, 7.7): a pure, deterministic function of a {@link RuleInput}.
 * Each rule collects the entities that definitely fail and the data it needs but does not have. The outcome is the same for every rule:
 * {@code fail} when any entity fails (with the offending entities and any missing data), otherwise {@code not-evaluable} when anything
 * needed is missing (with the missing data), otherwise {@code pass}. So missing data never yields a pass and is always recorded. Without graph facts every rule is not-evaluable, naming
 * the reason. Outputs are sorted, so the same input gives the same outcome.
 */
public abstract class Rule {

    public static final String PASS = "pass";
    public static final String FAIL = "fail";
    public static final String NOT_EVALUABLE = "not-evaluable";

    /** A rule's outcome: the status, the offending entities (fail), and the missing data (not-evaluable). */
    public record Outcome(String status, List<UUID> offending, List<String> missing) {
    }

    public abstract String id();

    public abstract String category();

    public abstract String description();

    /** Adds to {@code findings} what this rule finds in the facts. */
    protected abstract void check(RuleInput.Snapshot snapshot, Facts facts, Findings findings);

    public final Outcome evaluate(RuleInput input) {
        if (input.facts().isEmpty()) {
            return new Outcome(NOT_EVALUABLE, List.of(), List.of("graph-facts: " + input.unavailableReason()));
        }
        Findings findings = new Findings();
        Facts facts = input.facts().get();
        for (UUID artifact : input.snapshot().artifactIds()) {
            if (facts.node(artifact, "software-artifact").isEmpty()) {
                findings.missing("software-artifact:" + artifact);
            }
        }
        check(input.snapshot(), facts, findings);
        return findings.outcome();
    }

    /** The offending entities and missing data a rule has found so far. */
    protected static final class Findings {
        private final Set<UUID> offending = new TreeSet<>(Comparator.comparing(UUID::toString));
        private final Set<String> missing = new TreeSet<>();

        public void offending(UUID... ids) {
            offending.addAll(Arrays.asList(ids));
        }

        public void missing(String what) {
            missing.add(what);
        }

        Outcome outcome() {
            if (!offending.isEmpty()) {
                // Task 10.4 (decided by the user on 2026-12-24): a definite failure wins, and the missing data is still recorded (Req 7.5).
                return new Outcome(FAIL, List.copyOf(offending), List.copyOf(missing));
            }
            if (!missing.isEmpty()) {
                return new Outcome(NOT_EVALUABLE, List.of(), List.copyOf(missing));
            }
            return new Outcome(PASS, List.of(), List.of());
        }
    }

    // ------------------------------------------------------------------ shared helpers

    /** The artifacts of the snapshot that are in the facts, in Canonical_ID order. */
    protected static List<Node> artifacts(RuleInput.Snapshot snapshot, Facts facts) {
        List<Node> out = new ArrayList<>();
        for (UUID id : snapshot.artifactIds()) {
            facts.node(id, "software-artifact").ifPresent(out::add);
        }
        return out;
    }

    /** The ECU an artifact is installed on, or null (recorded as missing) when the facts name none. */
    protected static Node ecuOf(Node artifact, Facts facts, Findings findings) {
        List<RuleInput.Edge> installed = facts.outgoing(artifact.id(), "installed-on", "ecu");
        if (installed.isEmpty()) {
            findings.missing("software-artifact:" + artifact.id() + ".installed-on");
            return null;
        }
        return facts.nodes().get(installed.get(0).to());
    }

    /** An attribute of a node, or null (recorded as missing) when it is absent or blank. */
    protected static String attribute(Node node, String name, Findings findings) {
        String value = node.attributes().get(name);
        if (value == null || value.isBlank()) {
            findings.missing(node.type() + ":" + node.id() + "." + name);
            return null;
        }
        return value.strip();
    }

    /** A comma-separated attribute as a set of trimmed, non-empty values. */
    protected static Set<String> list(String value) {
        return Arrays.stream(value.split(",")).map(String::strip).filter(s -> !s.isEmpty()).collect(Collectors.toCollection(TreeSet::new));
    }
}
