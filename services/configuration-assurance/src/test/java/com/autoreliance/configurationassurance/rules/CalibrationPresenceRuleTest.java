package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Task 10.2 unit tests of CAL-001: the matching calibration passes, none or another fails, a missing calibration ID or name is not evaluable. */
class CalibrationPresenceRuleTest {

    final Rule rule = new CalibrationPresenceRule();

    @Test
    void theMatchingCalibrationPasses() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID cal = f.node(NodeType.NODE_TYPE_CALIBRATION_FILE, Map.of("name", "FICT-CAL-A-BCM-7"));
        UUID fw = f.artifact(Map.of("calibrationId", "FICT-CAL-A-BCM-7"));
        f.edge(fw, RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, cal, Map.of());
        assertThat(rule.evaluate(f.input()).status()).isEqualTo(Rule.PASS);
    }

    @Test
    void noCalibrationOrAnotherOneFails() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID fw = f.artifact(Map.of("calibrationId", "FICT-CAL-1"));
        UUID wrong = f.artifact(Map.of("calibrationId", "FICT-CAL-2"));
        UUID other = f.node(NodeType.NODE_TYPE_CALIBRATION_FILE, Map.of("name", "FICT-CAL-9"));
        f.edge(wrong, RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, other, Map.of());
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.FAIL);
        assertThat(o.offending()).containsExactlyInAnyOrder(fw, wrong);
    }

    @Test
    void aMissingCalibrationIdOrUnnamedCalibrationIsNotEvaluable() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID noId = f.artifact(Map.of());
        UUID unnamed = f.artifact(Map.of("calibrationId", "FICT-CAL-1"));
        UUID cal = f.node(NodeType.NODE_TYPE_CALIBRATION_FILE, Map.of());
        f.edge(unnamed, RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, cal, Map.of());
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.NOT_EVALUABLE);
        assertThat(o.missing()).containsExactlyInAnyOrder("software-artifact:" + noId + ".calibrationId", "software-artifact:" + unnamed
                + ".calibrated-by name");
    }
}
