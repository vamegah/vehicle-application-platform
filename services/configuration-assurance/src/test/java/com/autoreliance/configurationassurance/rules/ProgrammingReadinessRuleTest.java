package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.contracts.integration.v1.NodeType;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Task 10.2 unit tests of PROG-001: ready ECUs pass, another state fails with the ECU, a missing state or ECU is not evaluable. */
class ProgrammingReadinessRuleTest {

    final Rule rule = new ProgrammingReadinessRule();

    @Test
    void readyEcusPassAndAnEcuSharedByArtifactsIsCheckedOnce() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of("programmingState", "ready"));
        f.installedOn(f.artifact(Map.of()), ecu).installedOn(f.artifact(Map.of()), ecu);
        assertThat(rule.evaluate(f.input()).status()).isEqualTo(Rule.PASS);
    }

    @Test
    void anEcuThatIsNotReadyFails() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of("programmingState", "locked"));
        f.installedOn(f.artifact(Map.of()), ecu);
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.FAIL);
        assertThat(o.offending()).containsExactly(ecu);
    }

    @Test
    void aMissingStateOrEcuIsNotEvaluable() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of());
        f.installedOn(f.artifact(Map.of()), ecu);
        UUID lone = f.artifact(Map.of());
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.NOT_EVALUABLE);
        assertThat(o.missing()).containsExactlyInAnyOrder("ecu:" + ecu + ".programmingState", "software-artifact:" + lone + ".installed-on");
    }
}
