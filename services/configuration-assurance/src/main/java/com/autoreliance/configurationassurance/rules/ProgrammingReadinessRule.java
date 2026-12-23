package com.autoreliance.configurationassurance.rules;

import com.autoreliance.configurationassurance.rules.RuleInput.Facts;
import com.autoreliance.configurationassurance.rules.RuleInput.Node;
import java.util.Comparator;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * PROG-001 (Req 7.2): every ECU the snapshot's artifacts are installed on has {@code programmingState} {@code ready}. Offending: the ECU.
 * Missing: an artifact's ECU, an ECU's programming state.
 */
public final class ProgrammingReadinessRule extends Rule {

    @Override
    public String id() {
        return "PROG-001";
    }

    @Override
    public String category() {
        return "programming-readiness";
    }

    @Override
    public String description() {
        return "Each ECU of the snapshot is ready to be programmed.";
    }

    @Override
    protected void check(RuleInput.Snapshot snapshot, Facts facts, Findings findings) {
        Map<UUID, Node> ecus = new TreeMap<>(Comparator.comparing(UUID::toString));
        for (Node artifact : artifacts(snapshot, facts)) {
            Node ecu = ecuOf(artifact, facts, findings);
            if (ecu != null) {
                ecus.put(ecu.id(), ecu);
            }
        }
        for (Node ecu : ecus.values()) {
            String state = attribute(ecu, "programmingState", findings);
            if (state != null && !state.equals("ready")) {
                findings.offending(ecu.id());
            }
        }
    }
}
