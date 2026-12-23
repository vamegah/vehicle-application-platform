package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Task 10.2 unit tests of DEP-001: no dependency and a satisfied range pass; an unsatisfied range or an absent artifact fails; a missing range is not evaluable. */
class FirmwareDependencyRuleTest {

    final Rule rule = new FirmwareDependencyRule();

    @Test
    void noDependencyAndASatisfiedRangePass() {
        FactsFixture none = new FactsFixture("FIC-EU");
        none.artifact(Map.of("firmwareVersion", "1.0.0"));
        assertThat(rule.evaluate(none.input()).status()).isEqualTo(Rule.PASS);

        FactsFixture f = new FactsFixture("FIC-EU");
        UUID app = f.artifact(Map.of("firmwareVersion", "2.0.0"));
        UUID base = f.artifact(Map.of("firmwareVersion", "4.2.10"));
        f.edge(app, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, base, Map.of("requiredVersionRange", ">=4.2.0,<5.0.0"));
        assertThat(rule.evaluate(f.input()).status()).isEqualTo(Rule.PASS);
    }

    @Test
    void anUnsatisfiedRangeOrARequiredArtifactOutsideTheSnapshotFails() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID app = f.artifact(Map.of("firmwareVersion", "2.0.0"));
        UUID base = f.artifact(Map.of("firmwareVersion", "5.1.0"));
        f.edge(app, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, base, Map.of("requiredVersionRange", ">=4.2.0,<5.0.0"));
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.FAIL);
        assertThat(o.offending()).containsExactlyInAnyOrder(app, base);

        FactsFixture g = new FactsFixture("FIC-EU");
        UUID dependent = g.artifact(Map.of("firmwareVersion", "2.0.0"));
        UUID outside = g.node(com.autoreliance.contracts.integration.v1.NodeType.NODE_TYPE_SOFTWARE_ARTIFACT, Map.of("firmwareVersion", "4.3.0"));
        g.edge(dependent, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, outside, Map.of("requiredVersionRange", ">=4.0.0"));
        assertThat(rule.evaluate(g.input()).offending()).as("the required artifact is not part of the snapshot").containsExactlyInAnyOrder(dependent,
                outside);
    }

    @Test
    void aMissingOrMalformedRangeOrVersionIsNotEvaluable() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID app = f.artifact(Map.of());
        UUID base = f.artifact(Map.of());
        UUID other = f.artifact(Map.of());
        f.edge(app, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, base, Map.of());
        f.edge(base, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, other, Map.of("requiredVersionRange", "about four"));
        f.edge(other, RelationshipType.RELATIONSHIP_TYPE_DEPENDS_ON, app, Map.of("requiredVersionRange", ">=1.0"));
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.NOT_EVALUABLE);
        assertThat(o.missing()).containsExactlyInAnyOrder("depends-on:" + app + "->" + base + ".requiredVersionRange",
                "depends-on:" + base + "->" + other + ".requiredVersionRange (malformed)", "software-artifact:" + app + ".firmwareVersion");
    }

    @Test
    void versionsCompareSegmentBySegment() {
        assertThat(VersionRange.compare("4.10.0", "4.9.9")).isPositive();
        assertThat(VersionRange.compare("4.2", "4.2.0")).isZero();
        assertThat(VersionRange.parse(">=1.0.0, <2").orElseThrow().contains("1.9.99")).isTrue();
        assertThat(VersionRange.parse("=3.0.0").orElseThrow().contains("3.0.1")).isFalse();
        assertThat(VersionRange.parse("")).isEmpty();
    }
}
