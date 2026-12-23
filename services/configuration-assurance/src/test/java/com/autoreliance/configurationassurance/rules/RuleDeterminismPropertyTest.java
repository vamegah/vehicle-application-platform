package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphNode;
import com.autoreliance.contracts.integration.v1.GraphRelationship;
import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

/**
 * Task 10.3 property test (jqwik, 100 tries), Property 13: rule evaluation is deterministic (Req 7.7). For any configuration snapshot and
 * any fixed rule-set version, evaluating the snapshot against that rule set always gives the same per-rule statuses and overall status.
 * A generated scenario is a snapshot (region, software artifacts, sometimes an artifact the facts lack) with its graph facts: ECUs,
 * calibration files, and artifacts whose attributes are each present, absent, blank, or varied, and INSTALLED_ON, CALIBRATED_BY,
 * DEPENDS_ON (valid, malformed, or absent ranges, sometimes to an artifact outside the snapshot), and COMMUNICATES_WITH relationships;
 * plus a random set of disabled rules (at least one rule stays enabled). The same scenario is evaluated three times: twice from
 * separately built inputs in generation order, and once from an input whose nodes, relationships, snapshot artifact list, and attribute
 * insertion order are shuffled (the same snapshot delivered differently). Every evaluation must be equal: the rule-set version, the
 * overall status, and each rule's ID, status, offending entities, and missing data. The rule set is also rebuilt from the same disabled
 * set and must carry the same version. All data is fictional.
 */
class RuleDeterminismPropertyTest {
    // Feature: autoreliance-phase1-foundation-release-wedge, Property 13: Rule evaluation is deterministic

    static final List<String> REGIONS = List.of("FIC-EU", "FIC-US", "FIC-APAC");
    static final List<String> REVISIONS = List.of("A1", "B1", "B2");
    static final List<String> PROTOCOLS = List.of("CAN", "CAN-FD", "FIC-ETH");
    static final List<String> STATES = List.of("ready", "pending", "locked");
    static final List<String> VERSIONS = List.of("1.0", "1.2.0", "2.0", "2.1.3");
    static final List<String> RANGES = List.of(">=1.0", ">=1.0,<2.0", "=2.0", ">2.1", "not-a-range", "");

    record NodeSpec(UUID id, NodeType type, Map<String, String> attributes) {
    }

    record EdgeSpec(UUID from, RelationshipType type, UUID to, Map<String, String> attributes) {
    }

    record Scenario(UUID snapshot, String region, List<UUID> artifacts, List<NodeSpec> nodes, List<EdgeSpec> edges, boolean truncated,
            Set<String> disabled) {
    }

    @Property(tries = 100)
    void evaluatingTheSameSnapshotAgainstTheSameRuleSetAlwaysGivesTheSameResult(@ForAll long seed) {
        Scenario s = scenario(new Random(seed));
        RuleSet rules = RuleSet.effective(s.disabled());
        assertThat(RuleSet.effective(new TreeSet<>(s.disabled())).version()).as("the same definition, the same version").isEqualTo(rules.version());

        RuleEngine.Evaluation first = RuleEngine.evaluate(input(s, null), rules);
        net.jqwik.api.statistics.Statistics.label("overall status").collect(first.overallStatus());
        first.results().forEach(e -> net.jqwik.api.statistics.Statistics.label("rule status").collect(e.rule().id(), e.outcome().status()));
        RuleEngine.Evaluation again = RuleEngine.evaluate(input(s, null), rules);
        RuleEngine.Evaluation shuffled = RuleEngine.evaluate(input(s, new Random(~seed)), RuleSet.effective(Set.copyOf(s.disabled())));

        assertThat(first.ruleSetVersion()).isEqualTo(rules.version());
        assertThat(first.results()).extracting(r -> r.rule().id()).isSorted()
                .containsExactlyElementsOf(rules.enabledRules().stream().map(Rule::id).toList());
        for (RuleEngine.Evaluation other : List.of(again, shuffled)) {
            assertThat(other.overallStatus()).isEqualTo(first.overallStatus());
            assertThat(statuses(other)).isEqualTo(statuses(first));
            assertThat(other).isEqualTo(first);
        }
    }

    static List<String> statuses(RuleEngine.Evaluation e) {
        return e.results().stream().map(r -> r.rule().id() + "=" + r.outcome().status()).toList();
    }

    /** The scenario as a rule input; with {@code shuffle}, its nodes, relationships, artifact list, and attribute order are permuted. */
    static RuleInput input(Scenario s, Random shuffle) {
        List<NodeSpec> nodes = new ArrayList<>(s.nodes());
        List<EdgeSpec> edges = new ArrayList<>(s.edges());
        List<UUID> artifacts = new ArrayList<>(s.artifacts());
        if (shuffle != null) {
            Collections.shuffle(nodes, shuffle);
            Collections.shuffle(edges, shuffle);
            Collections.shuffle(artifacts, shuffle);
        }
        GetSnapshotGraphFactsResponse.Builder response = GetSnapshotGraphFactsResponse.newBuilder().setSnapshotCanonicalId(s.snapshot().toString())
                .setGraphVersion(1).setTruncated(s.truncated());
        for (NodeSpec n : nodes) {
            response.addNodes(GraphNode.newBuilder().setCanonicalId(n.id().toString()).setNodeType(n.type()).setEntityVersion(1)
                    .putAllAttributes(reordered(n.attributes(), shuffle)));
        }
        for (EdgeSpec e : edges) {
            response.addRelationships(GraphRelationship.newBuilder().setFromCanonicalId(e.from().toString()).setRelationshipType(e.type())
                    .setToCanonicalId(e.to().toString()).putAllAttributes(reordered(e.attributes(), shuffle)));
        }
        return RuleInput.withFacts(new RuleInput.Snapshot(s.snapshot(), s.region(), artifacts), RuleInput.Facts.of(response.build()));
    }

    static Map<String, String> reordered(Map<String, String> attributes, Random shuffle) {
        List<String> keys = new ArrayList<>(attributes.keySet());
        if (shuffle != null) {
            Collections.shuffle(keys, shuffle);
        }
        Map<String, String> out = new LinkedHashMap<>();
        keys.forEach(k -> out.put(k, attributes.get(k)));
        return out;
    }

    static Scenario scenario(Random r) {
        List<NodeSpec> nodes = new ArrayList<>();
        List<EdgeSpec> edges = new ArrayList<>();
        UUID snapshot = new UUID(r.nextLong(), r.nextLong());
        String region = pick(r, REGIONS);

        List<UUID> ecus = new ArrayList<>();
        for (int i = 0, n = 1 + r.nextInt(4); i < n; i++) {
            Map<String, String> a = new LinkedHashMap<>();
            maybe(r, a, "hardwareRevision", pick(r, REVISIONS));
            maybe(r, a, "programmingState", pick(r, STATES));
            maybe(r, a, "protocol", subset(r, PROTOCOLS));
            ecus.add(add(nodes, r, NodeType.NODE_TYPE_ECU, a));
        }
        List<UUID> calibrations = new ArrayList<>();
        for (int i = 0, n = r.nextInt(4); i < n; i++) {
            Map<String, String> a = new LinkedHashMap<>();
            maybe(r, a, "name", "FICT-CAL-" + r.nextInt(3));
            calibrations.add(add(nodes, r, NodeType.NODE_TYPE_CALIBRATION_FILE, a));
        }
        List<UUID> artifacts = new ArrayList<>();
        for (int i = 0, n = 1 + r.nextInt(5); i < n; i++) {
            Map<String, String> a = new LinkedHashMap<>();
            maybe(r, a, "supportedHardwareRevisions", subset(r, REVISIONS));
            maybe(r, a, "supportedRegions", subset(r, REGIONS));
            maybe(r, a, "calibrationId", "FICT-CAL-" + r.nextInt(3));
            maybe(r, a, "firmwareVersion", pick(r, VERSIONS));
            UUID artifact = add(nodes, r, NodeType.NODE_TYPE_SOFTWARE_ARTIFACT, a);
            artifacts.add(artifact);
            edges.add(new EdgeSpec(snapshot, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, artifact, Map.of()));
            if (r.nextInt(10) < 8) {
                edges.add(new EdgeSpec(artifact, RelationshipType.RELATIONSHIP_TYPE_INSTALLED_ON, pick(r, ecus), Map.of()));
            }
            if (!calibrations.isEmpty() && r.nextBoolean()) {
                edges.add(new EdgeSpec(artifact, RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, pick(r, calibrations), Map.of()));
            }
        }
        // An artifact outside the snapshot that some snapshot artifact may require.
        Map<String, String> outsideAttributes = new LinkedHashMap<>();
        maybe(r, outsideAttributes, "firmwareVersion", pick(r, VERSIONS));
        UUID outside = add(nodes, r, NodeType.NODE_TYPE_SOFTWARE_ARTIFACT, outsideAttributes);
        for (UUID from : artifacts) {
            if (r.nextInt(3) == 0) {
                List<UUID> targets = new ArrayList<>(artifacts);
                targets.remove(from);
                targets.add(outside);
                Map<String, String> a = new LinkedHashMap<>();
                maybe(r, a, "requiredVersionRange", pick(r, RANGES));
                edges.add(new EdgeSpec(from, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, pick(r, targets), a));
            }
        }
        for (int i = 0, n = ecus.size() > 1 ? r.nextInt(ecus.size()) : 0; i < n; i++) {
            UUID a = pick(r, ecus);
            UUID b = pick(r, ecus);
            if (!a.equals(b)) {
                Map<String, String> attributes = new LinkedHashMap<>();
                maybe(r, attributes, "protocol", pick(r, PROTOCOLS));
                edges.add(new EdgeSpec(a, RelationshipType.RELATIONSHIP_TYPE_COMMUNICATES_WITH, b, attributes));
            }
        }
        List<UUID> listed = new ArrayList<>(artifacts);
        if (r.nextInt(5) == 0) {
            listed.add(new UUID(r.nextLong(), r.nextLong()));
        }
        Set<String> disabled = new TreeSet<>();
        for (Rule rule : RuleSet.CATALOG) {
            if (r.nextInt(4) == 0) {
                disabled.add(rule.id());
            }
        }
        if (disabled.size() == RuleSet.CATALOG.size()) {
            disabled.remove(pick(r, RuleSet.CATALOG).id());
        }
        return new Scenario(snapshot, region, listed, nodes, edges, r.nextInt(5) == 0, disabled);
    }

    static UUID add(List<NodeSpec> nodes, Random r, NodeType type, Map<String, String> attributes) {
        UUID id = new UUID(r.nextLong(), r.nextLong());
        nodes.add(new NodeSpec(id, type, attributes));
        return id;
    }

    /** Puts the value (70%), a blank value (10%), or nothing (20%). */
    static void maybe(Random r, Map<String, String> attributes, String name, String value) {
        int roll = r.nextInt(10);
        if (roll < 7) {
            attributes.put(name, value);
        } else if (roll == 7) {
            attributes.put(name, " ");
        }
    }

    static String subset(Random r, List<String> values) {
        List<String> out = new ArrayList<>();
        for (String v : values) {
            if (r.nextBoolean()) {
                out.add(v);
            }
        }
        return out.isEmpty() ? values.get(r.nextInt(values.size())) : String.join(", ", out);
    }

    static <T> T pick(Random r, List<T> values) {
        return values.get(r.nextInt(values.size()));
    }
}
