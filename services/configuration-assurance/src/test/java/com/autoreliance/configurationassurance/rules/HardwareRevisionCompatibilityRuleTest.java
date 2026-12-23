package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.contracts.integration.v1.NodeType;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Task 10.2 unit tests of HW-001: pass, fail with the offending artifact and ECU, and not-evaluable with the missing data. */
class HardwareRevisionCompatibilityRuleTest {

    final Rule rule = new HardwareRevisionCompatibilityRule();

    @Test
    void anArtifactThatSupportsItsEcusRevisionPasses() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of("hardwareRevision", "B2"));
        UUID fw = f.artifact(Map.of("supportedHardwareRevisions", "B1, B2"));
        f.installedOn(fw, ecu);
        assertThat(rule.evaluate(f.input())).isEqualTo(new Rule.Outcome(Rule.PASS, java.util.List.of(), java.util.List.of()));
    }

    @Test
    void anUnsupportedRevisionFailsNamingTheArtifactAndTheEcu() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of("hardwareRevision", "C1"));
        UUID fw = f.artifact(Map.of("supportedHardwareRevisions", "B1,B2"));
        f.installedOn(fw, ecu);
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.FAIL);
        assertThat(o.offending()).containsExactlyInAnyOrder(fw, ecu);
    }

    @Test
    void missingRevisionsOrEcuAreNotEvaluableNeverPass() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of());
        UUID fw = f.artifact(Map.of("supportedHardwareRevisions", "B1"));
        f.installedOn(fw, ecu);
        UUID lone = f.artifact(Map.of());
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.NOT_EVALUABLE);
        assertThat(o.missing()).containsExactlyInAnyOrder("ecu:" + ecu + ".hardwareRevision", "software-artifact:" + lone + ".installed-on",
                "software-artifact:" + lone + ".supportedHardwareRevisions");
        assertThat(rule.evaluate(f.inputWithUnknownArtifact()).status()).isEqualTo(Rule.NOT_EVALUABLE);
    }

    @Test
    void aFailureWinsOverMissingDataOfAnotherArtifact() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of("hardwareRevision", "C1"));
        UUID fw = f.artifact(Map.of("supportedHardwareRevisions", "B1"));
        f.installedOn(fw, ecu);
        UUID bare = f.artifact(Map.of());
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.FAIL);
        assertThat(o.offending()).containsExactlyInAnyOrder(fw, ecu);
        assertThat(o.missing()).as("the other artifact's gap is still recorded (task 10.4)").contains("software-artifact:" + bare + ".supportedHardwareRevisions");
    }
}
