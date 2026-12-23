package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.contracts.integration.v1.NodeType;
import com.autoreliance.contracts.integration.v1.RelationshipType;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Task 10.2 unit tests of PROTO-001: a shared protocol passes, none fails with both ECUs, a missing protocol is not evaluable. */
class CommunicationProtocolRuleTest {

    final Rule rule = new CommunicationProtocolRule();

    record Pair(FactsFixture fixture, UUID own, UUID peer) {
    }

    static Pair pair(String ownProtocol, String peerProtocol, Map<String, String> linkAttributes) {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID own = f.node(NodeType.NODE_TYPE_ECU, ownProtocol == null ? Map.of() : Map.of("protocol", ownProtocol));
        UUID peer = f.node(NodeType.NODE_TYPE_ECU, peerProtocol == null ? Map.of() : Map.of("protocol", peerProtocol));
        UUID fw = f.artifact(Map.of());
        f.installedOn(fw, own).edge(own, RelationshipType.RELATIONSHIP_TYPE_COMMUNICATES_WITH, peer, linkAttributes);
        return new Pair(f, own, peer);
    }

    @Test
    void aSharedProtocolPassesAndSensorsAreNotChecked() {
        assertThat(rule.evaluate(pair("CAN-FD, LIN", "CAN-FD", Map.of()).fixture().input()).status()).isEqualTo(Rule.PASS);
        assertThat(rule.evaluate(pair("CAN-FD", "CAN-FD,ETH", Map.of("protocol", "CAN-FD")).fixture().input()).status()).isEqualTo(Rule.PASS);
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID ecu = f.node(NodeType.NODE_TYPE_ECU, Map.of());
        UUID sensor = f.node(NodeType.NODE_TYPE_SENSOR, Map.of());
        UUID fw = f.artifact(Map.of());
        f.installedOn(fw, ecu).edge(ecu, RelationshipType.RELATIONSHIP_TYPE_COMMUNICATES_WITH, sensor, Map.of());
        assertThat(rule.evaluate(f.input()).status()).as("an ECU with no ECU link has nothing to compare").isEqualTo(Rule.PASS);
    }

    @Test
    void noSharedProtocolOrALinkProtocolOneSideLacksFails() {
        Pair p = pair("CAN-FD", "ETH", Map.of());
        Rule.Outcome o = rule.evaluate(p.fixture().input());
        assertThat(o.status()).isEqualTo(Rule.FAIL);
        assertThat(o.offending()).containsExactlyInAnyOrder(p.own(), p.peer());
        assertThat(rule.evaluate(pair("CAN-FD,ETH", "CAN-FD", Map.of("protocol", "ETH")).fixture().input()).status()).isEqualTo(Rule.FAIL);
    }

    @Test
    void aMissingProtocolIsNotEvaluable() {
        Pair p = pair("CAN-FD", null, Map.of());
        Rule.Outcome o = rule.evaluate(p.fixture().input());
        assertThat(o.status()).isEqualTo(Rule.NOT_EVALUABLE);
        assertThat(o.missing()).containsExactly("ecu:" + p.peer() + ".protocol");
    }
}
