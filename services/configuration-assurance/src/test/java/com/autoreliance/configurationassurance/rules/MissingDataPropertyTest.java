package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsResponse;
import com.autoreliance.contracts.integration.v1.GraphNode;
import com.autoreliance.contracts.integration.v1.GraphRelationship;
import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.statistics.Statistics;

/**
 * Task 10.4 property test (jqwik, 100 tries each), Property 14: missing data never yields a passing rule result (Req 7.5). Each try builds a
 * complete fictional snapshot on which every rule passes: ECUs with a hardware revision, {@code programmingState=ready}, and shared
 * protocols, linked by COMMUNICATES_WITH; software artifacts installed on them that support their ECU's revision and the snapshot's region,
 * each calibrated by its own named calibration file, with DEPENDS_ON relationships whose ranges their targets satisfy. It then removes one or
 * more pieces of required data, chosen at random from every kind a rule reads: an artifact or ECU attribute (absent or blank), an
 * INSTALLED_ON relationship, a calibration file's name, a dependency's range (absent or malformed), a required artifact's version, an artifact
 * the snapshot lists but the facts lack, or all graph facts. A model of what each rule reads names, for each gap, the rules it affects and
 * the missing-data entry each must record.
 * <ul>
 * <li>One gap: each affected rule is {@code not-evaluable} and records the entry; every other rule passes.</li>
 * <li>Several gaps, optionally with a definite failure (an extra, otherwise complete artifact that breaks one rule): no affected rule passes
 * and each records at least one of its expected entries and nothing unexpected; the broken rule fails, naming its offending entities, and
 * still records its missing data (decided by the user on 2026-12-24); unaffected rules other than the broken one pass.</li>
 * </ul>
 * All data is fictional.
 */
class MissingDataPropertyTest {
    // Feature: autoreliance-phase1-foundation-release-wedge, Property 14: Missing data never yields a passing rule result

    static final String CAL = "CAL-001";
    static final String DEP = "DEP-001";
    static final String HW = "HW-001";
    static final String PROG = "PROG-001";
    static final String PROTO = "PROTO-001";
    static final String REGION = "REGION-001";
    static final Set<String> ALL = Set.of(CAL, DEP, HW, PROG, PROTO, REGION);
    static final String REGION_VALUE = "FIC-EU";
    static final String UNAVAILABLE = "graph facts unavailable (UNAVAILABLE)";

    /** A gap: the rules it affects and the missing-data entry each records. */
    record Gap(String kind, Set<String> rules, String entry) {
    }

    /** A mutable fictional snapshot and its graph facts. */
    static final class World {
        final Random r;
        final UUID snapshot;
        final Map<UUID, Map<String, String>> ecus = new LinkedHashMap<>();
        final Map<UUID, Map<String, String>> artifacts = new LinkedHashMap<>();
        final Map<UUID, Map<String, String>> calibrations = new LinkedHashMap<>();
        final Map<UUID, UUID> installedOn = new LinkedHashMap<>();
        final Map<UUID, UUID> calibratedBy = new LinkedHashMap<>();
        /** DEPENDS_ON between artifacts: key "from->to", value the edge attributes. */
        final Map<String, Map<String, String>> dependencies = new TreeMap<>();
        final List<UUID[]> links = new ArrayList<>();
        final List<UUID> listed = new ArrayList<>();
        boolean unavailable;

        World(Random r) {
            this.r = r;
            this.snapshot = id();
        }

        UUID id() {
            return new UUID(r.nextLong(), r.nextLong());
        }

        UUID ecu(String revision) {
            UUID ecu = id();
            ecus.put(ecu, new HashMap<>(Map.of("hardwareRevision", revision, "programmingState", "ready", "protocol", "CAN, CAN-FD")));
            return ecu;
        }

        UUID artifact(UUID ecu, String version) {
            UUID artifact = id();
            UUID calibration = id();
            String name = "FICT-CAL-" + calibration.toString().substring(0, 8);
            String revision = ecus.get(ecu).get("hardwareRevision");
            artifacts.put(artifact, new HashMap<>(Map.of("supportedHardwareRevisions", revision + ", Z9", "supportedRegions", REGION_VALUE + ", FIC-US",
                    "calibrationId", name, "firmwareVersion", version)));
            calibrations.put(calibration, new HashMap<>(Map.of("name", name)));
            installedOn.put(artifact, ecu);
            calibratedBy.put(artifact, calibration);
            listed.add(artifact);
            return artifact;
        }

        RuleInput input() {
            RuleInput.Snapshot s = new RuleInput.Snapshot(snapshot, REGION_VALUE, listed);
            if (unavailable) {
                return RuleInput.withoutFacts(s, UNAVAILABLE);
            }
            GetSnapshotGraphFactsResponse.Builder b = GetSnapshotGraphFactsResponse.newBuilder().setSnapshotCanonicalId(snapshot.toString()).setGraphVersion(1);
            ecus.forEach((id, a) -> node(b, id, NodeType.NODE_TYPE_ECU, a));
            artifacts.forEach((id, a) -> node(b, id, NodeType.NODE_TYPE_SOFTWARE_ARTIFACT, a));
            calibrations.forEach((id, a) -> node(b, id, NodeType.NODE_TYPE_CALIBRATION_FILE, a));
            artifacts.keySet().forEach(id -> edge(b, snapshot, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, id, Map.of()));
            installedOn.forEach((a, e) -> edge(b, a, RelationshipType.RELATIONSHIP_TYPE_INSTALLED_ON, e, Map.of()));
            calibratedBy.forEach((a, c) -> edge(b, a, RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, c, Map.of()));
            dependencies.forEach((k, attributes) -> {
                String[] ends = k.split("->");
                edge(b, UUID.fromString(ends[0]), RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, UUID.fromString(ends[1]), attributes);
            });
            links.forEach(l -> edge(b, l[0], RelationshipType.RELATIONSHIP_TYPE_COMMUNICATES_WITH, l[1], Map.of()));
            return RuleInput.withFacts(s, RuleInput.Facts.of(b.build()));
        }

        static void node(GetSnapshotGraphFactsResponse.Builder b, UUID id, NodeType type, Map<String, String> attributes) {
            b.addNodes(GraphNode.newBuilder().setCanonicalId(id.toString()).setNodeType(type).setEntityVersion(1).putAllAttributes(attributes));
        }

        static void edge(GetSnapshotGraphFactsResponse.Builder b, UUID from, RelationshipType type, UUID to, Map<String, String> attributes) {
            b.addRelationships(GraphRelationship.newBuilder().setFromCanonicalId(from.toString()).setRelationshipType(type).setToCanonicalId(to.toString())
                    .putAllAttributes(attributes));
        }

        /** ECUs some artifact of the snapshot is installed on. */
        Set<UUID> usedEcus() {
            return new TreeSet<>(installedOn.values());
        }

        /** ECUs that take part in a COMMUNICATES_WITH link. */
        Set<UUID> linkedEcus() {
            Set<UUID> out = new TreeSet<>();
            links.forEach(l -> {
                out.add(l[0]);
                out.add(l[1]);
            });
            return out;
        }
    }

    /** A complete snapshot on which every rule passes. */
    static World complete(Random r) {
        World w = new World(r);
        List<String> revisions = List.of("A1", "B1", "B2");
        List<UUID> ecus = new ArrayList<>();
        for (int i = 0, n = 1 + r.nextInt(3); i < n; i++) {
            ecus.add(w.ecu(revisions.get(r.nextInt(revisions.size()))));
        }
        List<UUID> artifacts = new ArrayList<>();
        for (int i = 0, n = ecus.size() + r.nextInt(3); i < n; i++) {
            artifacts.add(w.artifact(ecus.get(i % ecus.size()), "1." + r.nextInt(5)));
        }
        for (UUID from : artifacts) {
            if (artifacts.size() > 1 && r.nextBoolean()) {
                UUID to = artifacts.get(r.nextInt(artifacts.size()));
                if (!to.equals(from)) {
                    w.dependencies.put(from + "->" + to, new HashMap<>(Map.of("requiredVersionRange", ">=1.0,<2.0")));
                }
            }
        }
        for (int i = 0; i + 1 < ecus.size(); i++) {
            if (r.nextBoolean()) {
                w.links.add(new UUID[] {ecus.get(i), ecus.get(i + 1)});
            }
        }
        return w;
    }

    /** Removes one piece of required data at random and returns what the rules must record; empty when the kind has no target here. */
    static List<Gap> injectGap(World w, Random r) {
        List<UUID> artifacts = new ArrayList<>(w.artifacts.keySet());
        UUID artifact = artifacts.get(r.nextInt(artifacts.size()));
        switch (r.nextInt(12)) {
            case 0: {
                blank(w.artifacts.get(artifact), "supportedHardwareRevisions", r);
                return List.of(new Gap("artifact.supportedHardwareRevisions", Set.of(HW), "software-artifact:" + artifact + ".supportedHardwareRevisions"));
            }
            case 1: {
                blank(w.artifacts.get(artifact), "supportedRegions", r);
                return List.of(new Gap("artifact.supportedRegions", Set.of(REGION), "software-artifact:" + artifact + ".supportedRegions"));
            }
            case 2: {
                blank(w.artifacts.get(artifact), "calibrationId", r);
                return List.of(new Gap("artifact.calibrationId", Set.of(CAL), "software-artifact:" + artifact + ".calibrationId"));
            }
            case 3: {
                UUID calibration = w.calibratedBy.get(artifact);
                if (calibration == null) {
                    return List.of();
                }
                blank(w.calibrations.get(calibration), "name", r);
                return List.of(new Gap("calibration.name", Set.of(CAL), "software-artifact:" + artifact + ".calibrated-by name"));
            }
            case 4: {
                if (w.installedOn.remove(artifact) == null) {
                    return List.of();
                }
                String entry = "software-artifact:" + artifact + ".installed-on";
                return List.of(new Gap("installed-on", Set.of(HW, PROG, PROTO), entry));
            }
            case 5: {
                UUID ecu = pick(r, w.usedEcus());
                if (ecu == null) {
                    return List.of();
                }
                blank(w.ecus.get(ecu), "hardwareRevision", r);
                return List.of(new Gap("ecu.hardwareRevision", Set.of(HW), "ecu:" + ecu + ".hardwareRevision"));
            }
            case 6: {
                UUID ecu = pick(r, w.usedEcus());
                if (ecu == null) {
                    return List.of();
                }
                blank(w.ecus.get(ecu), "programmingState", r);
                return List.of(new Gap("ecu.programmingState", Set.of(PROG), "ecu:" + ecu + ".programmingState"));
            }
            case 7: {
                Set<UUID> candidates = new TreeSet<>(w.linkedEcus());
                candidates.retainAll(w.usedEcus());
                UUID ecu = pick(r, candidates);
                if (ecu == null) {
                    return List.of();
                }
                blank(w.ecus.get(ecu), "protocol", r);
                return List.of(new Gap("ecu.protocol", Set.of(PROTO), "ecu:" + ecu + ".protocol"));
            }
            case 8: {
                String key = pick(r, w.dependencies.keySet());
                if (key == null) {
                    return List.of();
                }
                Map<String, String> attributes = w.dependencies.get(key);
                if (r.nextBoolean()) {
                    blank(attributes, "requiredVersionRange", r);
                    return List.of(new Gap("dependency.range", Set.of(DEP), "depends-on:" + key + ".requiredVersionRange"));
                }
                attributes.put("requiredVersionRange", "about 1.x");
                return List.of(new Gap("dependency.range malformed", Set.of(DEP), "depends-on:" + key + ".requiredVersionRange (malformed)"));
            }
            case 9: {
                String key = pick(r, w.dependencies.keySet());
                if (key == null) {
                    return List.of();
                }
                String target = key.split("->")[1];
                blank(w.artifacts.get(UUID.fromString(target)), "firmwareVersion", r);
                return List.of(new Gap("dependency target version", Set.of(DEP), "software-artifact:" + target + ".firmwareVersion"));
            }
            case 10: {
                UUID unknown = w.id();
                w.listed.add(unknown);
                return List.of(new Gap("unknown artifact", ALL, "software-artifact:" + unknown));
            }
            default: {
                w.unavailable = true;
                return List.of(new Gap("graph facts unavailable", ALL, "graph-facts: " + UNAVAILABLE));
            }
        }
    }

    /** Removes the attribute, or blanks it. */
    static void blank(Map<String, String> attributes, String name, Random r) {
        if (r.nextBoolean()) {
            attributes.remove(name);
        } else {
            attributes.put(name, r.nextBoolean() ? "" : "  ");
        }
    }

    static <T> T pick(Random r, java.util.Collection<T> values) {
        if (values.isEmpty()) {
            return null;
        }
        List<T> list = new ArrayList<>(values);
        return list.get(r.nextInt(list.size()));
    }

    static Map<String, Rule.Outcome> outcomes(World w) {
        Map<String, Rule.Outcome> out = new TreeMap<>();
        RuleEngine.evaluate(w.input(), RuleSet.effective(Set.of())).results().forEach(e -> out.put(e.rule().id(), e.outcome()));
        return out;
    }

    @Property(tries = 100)
    void theCompleteSnapshotPassesAndOneGapMakesExactlyItsRulesNotEvaluable(@ForAll long seed) {
        Random r = new Random(seed);
        World w = complete(r);
        assertThat(outcomes(w).values()).as("the complete snapshot").allSatisfy(o -> assertThat(o.status()).isEqualTo(Rule.PASS));
        List<Gap> gaps = List.of();
        while (gaps.isEmpty()) {
            gaps = injectGap(w, r);
        }
        Gap gap = gaps.get(0);
        Statistics.collect(gap.kind());
        Map<String, Rule.Outcome> outcomes = outcomes(w);
        for (var e : outcomes.entrySet()) {
            if (gap.rules().contains(e.getKey())) {
                assertThat(e.getValue().status()).as("%s with %s", e.getKey(), gap.kind()).isEqualTo(Rule.NOT_EVALUABLE);
                assertThat(e.getValue().missing()).as("%s with %s", e.getKey(), gap.kind()).contains(gap.entry());
                assertThat(e.getValue().offending()).isEmpty();
            } else {
                assertThat(e.getValue().status()).as("%s is unaffected by %s", e.getKey(), gap.kind()).isEqualTo(Rule.PASS);
            }
        }
    }

    @Property(tries = 100)
    void withSeveralGapsAndADefiniteFailureNoAffectedRulePassesAndTheGapsStayRecorded(@ForAll long seed) {
        Random r = new Random(seed);
        World w = complete(r);
        List<Gap> gaps = new ArrayList<>();
        for (int i = 0, n = 2 + r.nextInt(3); i < n; i++) {
            gaps.addAll(injectGap(w, r));
        }
        // An extra, otherwise complete artifact on its own ECU that definitely breaks one rule (when facts are available).
        String broken = null;
        Set<UUID> offending = Set.of();
        if (!w.unavailable && r.nextBoolean()) {
            UUID ecu = w.ecu("B1");
            UUID artifact = w.artifact(ecu, "1.0");
            switch (r.nextInt(3)) {
                case 0 -> {
                    w.artifacts.get(artifact).put("supportedRegions", "FIC-US");
                    broken = REGION;
                    offending = Set.of(artifact);
                }
                case 1 -> {
                    w.artifacts.get(artifact).put("supportedHardwareRevisions", "Z9");
                    broken = HW;
                    offending = Set.of(artifact, ecu);
                }
                default -> {
                    w.ecus.get(ecu).put("programmingState", "pending");
                    broken = PROG;
                    offending = Set.of(ecu);
                }
            }
        }
        Statistics.label("broken rule").collect(broken == null ? "none" : broken);
        Map<String, Set<String>> expected = new TreeMap<>();
        for (Gap g : gaps) {
            g.rules().forEach(rule -> expected.computeIfAbsent(rule, k -> new TreeSet<>()).add(g.entry()));
        }
        Map<String, Rule.Outcome> outcomes = outcomes(w);
        for (var e : outcomes.entrySet()) {
            String rule = e.getKey();
            Rule.Outcome o = e.getValue();
            Set<String> entries = expected.getOrDefault(rule, Set.of());
            assertThat(o.missing()).as("%s records only data that is missing", rule).allSatisfy(m -> assertThat(entries).contains(m));
            if (!entries.isEmpty()) {
                assertThat(o.status()).as("%s with missing %s", rule, entries).isNotEqualTo(Rule.PASS);
                assertThat(o.missing()).as("%s records its missing data", rule).isNotEmpty();
            }
            if (rule.equals(broken)) {
                assertThat(o.status()).isEqualTo(Rule.FAIL);
                assertThat(o.offending()).containsAll(offending);
                Statistics.label("broken rule also missing data").collect(!entries.isEmpty());
            } else if (entries.isEmpty()) {
                assertThat(o.status()).as("%s is unaffected", rule).isEqualTo(Rule.PASS);
            } else {
                assertThat(o.status()).as("%s has only gaps", rule).isEqualTo(Rule.NOT_EVALUABLE);
            }
        }
    }
}
