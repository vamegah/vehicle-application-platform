package com.autoreliance.configurationassurance.rules;

import com.autoreliance.configurationassurance.rules.RuleInput.Edge;
import com.autoreliance.configurationassurance.rules.RuleInput.Facts;
import com.autoreliance.configurationassurance.rules.RuleInput.Node;

/**
 * CAL-001 (Req 7.2): every software artifact is CALIBRATED_BY a calibration file whose {@code name} is the artifact's {@code calibrationId}.
 * Offending: the artifact (no matching calibration in the graph). Missing: the artifact's calibration ID, a calibration file's name.
 */
public final class CalibrationPresenceRule extends Rule {

    @Override
    public String id() {
        return "CAL-001";
    }

    @Override
    public String category() {
        return "calibration-presence";
    }

    @Override
    public String description() {
        return "Each software artifact has its calibration file.";
    }

    @Override
    protected void check(RuleInput.Snapshot snapshot, Facts facts, Findings findings) {
        for (Node artifact : artifacts(snapshot, facts)) {
            String calibration = attribute(artifact, "calibrationId", findings);
            if (calibration == null) {
                continue;
            }
            boolean present = false;
            boolean unnamed = false;
            for (Edge edge : facts.outgoing(artifact.id(), "calibrated-by", "calibration-file")) {
                String name = facts.nodes().get(edge.to()).attributes().get("name");
                if (name == null || name.isBlank()) {
                    unnamed = true;
                } else if (name.strip().equals(calibration)) {
                    present = true;
                }
            }
            if (!present) {
                if (unnamed) {
                    findings.missing("software-artifact:" + artifact.id() + ".calibrated-by name");
                } else {
                    findings.offending(artifact.id());
                }
            }
        }
    }
}
