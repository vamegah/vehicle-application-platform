package com.autoreliance.configurationassurance.rules;

import com.autoreliance.configurationassurance.rules.RuleInput.Facts;
import com.autoreliance.configurationassurance.rules.RuleInput.Node;

/**
 * REGION-001 (Req 7.2): every software artifact's {@code supportedRegions} (comma-separated) includes the snapshot's region. Offending: the
 * artifact. Missing: the attribute.
 */
public final class RegionalConfigurationRule extends Rule {

    @Override
    public String id() {
        return "REGION-001";
    }

    @Override
    public String category() {
        return "regional-configuration";
    }

    @Override
    public String description() {
        return "Each software artifact is released for the snapshot's region.";
    }

    @Override
    protected void check(RuleInput.Snapshot snapshot, Facts facts, Findings findings) {
        for (Node artifact : artifacts(snapshot, facts)) {
            String regions = attribute(artifact, "supportedRegions", findings);
            if (regions != null && !list(regions).contains(snapshot.region())) {
                findings.offending(artifact.id());
            }
        }
    }
}
