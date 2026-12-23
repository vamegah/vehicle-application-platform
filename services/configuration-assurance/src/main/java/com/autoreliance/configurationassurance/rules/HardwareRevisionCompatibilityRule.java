package com.autoreliance.configurationassurance.rules;

import com.autoreliance.configurationassurance.rules.RuleInput.Facts;
import com.autoreliance.configurationassurance.rules.RuleInput.Node;

/**
 * HW-001 (Req 7.2): every software artifact's {@code supportedHardwareRevisions} (comma-separated) includes the {@code hardwareRevision} of
 * the ECU it is installed on. Offending: the artifact and its ECU. Missing: the artifact's ECU, either attribute.
 */
public final class HardwareRevisionCompatibilityRule extends Rule {

    @Override
    public String id() {
        return "HW-001";
    }

    @Override
    public String category() {
        return "hardware-revision-compatibility";
    }

    @Override
    public String description() {
        return "Each software artifact supports the hardware revision of the ECU it is installed on.";
    }

    @Override
    protected void check(RuleInput.Snapshot snapshot, Facts facts, Findings findings) {
        for (Node artifact : artifacts(snapshot, facts)) {
            Node ecu = ecuOf(artifact, facts, findings);
            String supported = attribute(artifact, "supportedHardwareRevisions", findings);
            String revision = ecu == null ? null : attribute(ecu, "hardwareRevision", findings);
            if (supported != null && revision != null && !list(supported).contains(revision)) {
                findings.offending(artifact.id(), ecu.id());
            }
        }
    }
}
