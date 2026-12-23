package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Task 10.2 unit tests of the rule set and the engine: the version is derived from the definition and changes with every change (Req 7.8);
 * the engine runs the enabled rules in rule ID order and derives the overall status; without graph facts every rule is not-evaluable with
 * the reason, never pass (Req 7.5); the same input gives the same result (Req 7.7).
 */
class RuleSetAndEngineTest {

    @Test
    void theRuleSetVersionIsDerivedFromTheDefinitionAndChangesWithIt() {
        RuleSet all = RuleSet.effective(Set.of());
        assertThat(all.version()).matches("^rs-[0-9a-f]{12}$").isEqualTo(RuleSet.effective(Set.of()).version());
        assertThat(all.rules()).extracting(RuleSet.Entry::ruleId).containsExactly("CAL-001", "DEP-001", "HW-001", "PROG-001", "PROTO-001", "REGION-001");
        assertThat(all.rules()).allSatisfy(e -> assertThat(e.enabled()).isTrue());
        RuleSet noProg = RuleSet.effective(Set.of("PROG-001"));
        assertThat(noProg.version()).isNotEqualTo(all.version());
        assertThat(RuleSet.effective(Set.of("PROG-001", "HW-001")).version()).isNotEqualTo(noProg.version());
        assertThat(noProg.enabledRules()).extracting(Rule::id).doesNotContain("PROG-001").hasSize(5);
        assertThat(RuleSet.version(List.of(new RuleSet.Entry("CAL-001", "calibration-presence", true, "changed text")))).as("a description change")
                .isNotEqualTo(RuleSet.version(List.of(new RuleSet.Entry("CAL-001", "calibration-presence", true, "Each software artifact has its calibration file."))));
        assertThatThrownBy(() -> RuleSet.effective(Set.of("NOPE-001"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RuleSet.effective(Set.of("CAL-001", "DEP-001", "HW-001", "PROG-001", "PROTO-001", "REGION-001")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void withoutGraphFactsEveryRuleIsNotEvaluableWithTheReason() {
        RuleInput.Snapshot snapshot = new RuleInput.Snapshot(UUID.randomUUID(), "FIC-EU", List.of(UUID.randomUUID()));
        RuleEngine.Evaluation e = RuleEngine.evaluate(RuleInput.withoutFacts(snapshot, "graph facts unavailable (UNAVAILABLE)"), RuleSet.effective(Set.of()));
        assertThat(e.overallStatus()).isEqualTo(Rule.NOT_EVALUABLE);
        assertThat(e.results()).hasSize(6).allSatisfy(r -> {
            assertThat(r.outcome().status()).isEqualTo(Rule.NOT_EVALUABLE);
            assertThat(r.outcome().missing()).containsExactly("graph-facts: graph facts unavailable (UNAVAILABLE)");
        });
        assertThat(e.failedRuleIds()).isEmpty();
    }

    @Test
    void theOverallStatusFollowsTheContractAndTheResultIsDeterministic() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of("hardwareRevision", "B1", "programmingState", "ready", "protocol", "CAN-FD"));
        UUID cal = f.node(NodeType.NODE_TYPE_CALIBRATION_FILE, Map.of("name", "FICT-CAL-1"));
        UUID fw = f.artifact(Map.of("supportedHardwareRevisions", "B1", "supportedRegions", "FIC-EU", "calibrationId", "FICT-CAL-1", "firmwareVersion", "1.0"));
        f.installedOn(fw, ecu).edge(fw, RelationshipType.RELATIONSHIP_TYPE_CALIBRATED_BY, cal, Map.of());
        RuleSet rules = RuleSet.effective(Set.of());
        RuleEngine.Evaluation pass = RuleEngine.evaluate(f.input(), rules);
        assertThat(pass.overallStatus()).isEqualTo(Rule.PASS);
        assertThat(pass.ruleSetVersion()).isEqualTo(rules.version());
        assertThat(pass.results()).extracting(r -> r.rule().id()).isSorted();
        assertThat(RuleEngine.evaluate(f.input(), rules)).isEqualTo(pass);

        f.artifact(Map.of("supportedRegions", "FIC-US"));
        RuleEngine.Evaluation fail = RuleEngine.evaluate(f.input(), rules);
        assertThat(fail.overallStatus()).as("a failure wins over not-evaluable rules").isEqualTo(Rule.FAIL);
        assertThat(fail.failedRuleIds()).contains("REGION-001");
        assertThat(RuleEngine.evaluate(f.input(), RuleSet.effective(Set.of("REGION-001"))).overallStatus()).as("only not-evaluable remain")
                .isEqualTo(Rule.NOT_EVALUABLE);
    }
}
