package com.autoreliance.configurationassurance.rules;

import com.autoreliance.configurationassurance.rules.RuleInput.Edge;
import com.autoreliance.configurationassurance.rules.RuleInput.Facts;
import com.autoreliance.configurationassurance.rules.RuleInput.Node;
import java.util.Optional;

/**
 * DEP-001 (Req 7.2): every DEPENDS_ON relationship from a software artifact of the snapshot to another software artifact carries a
 * {@code requiredVersionRange}, the required artifact is part of the snapshot, and its {@code firmwareVersion} is in the range. An artifact
 * with no such dependency satisfies the rule. Offending: the dependent and the required artifact. Missing: the range (or a malformed one) and
 * the required artifact's version.
 */
public final class FirmwareDependencyRule extends Rule {

    @Override
    public String id() {
        return "DEP-001";
    }

    @Override
    public String category() {
        return "firmware-dependency";
    }

    @Override
    public String description() {
        return "Each firmware dependency of a software artifact is satisfied by an artifact of the same snapshot.";
    }

    @Override
    protected void check(RuleInput.Snapshot snapshot, Facts facts, Findings findings) {
        for (Node artifact : artifacts(snapshot, facts)) {
            for (Edge dependency : facts.outgoing(artifact.id(), "depends-on", "software-artifact")) {
                String where = "depends-on:" + artifact.id() + "->" + dependency.to();
                String text = dependency.attributes().get("requiredVersionRange");
                if (text == null || text.isBlank()) {
                    findings.missing(where + ".requiredVersionRange");
                    continue;
                }
                Optional<VersionRange> range = VersionRange.parse(text);
                if (range.isEmpty()) {
                    findings.missing(where + ".requiredVersionRange (malformed)");
                    continue;
                }
                if (!snapshot.artifactIds().contains(dependency.to())) {
                    findings.offending(artifact.id(), dependency.to());
                    continue;
                }
                String version = attribute(facts.nodes().get(dependency.to()), "firmwareVersion", findings);
                if (version != null && !range.get().contains(version)) {
                    findings.offending(artifact.id(), dependency.to());
                }
            }
        }
    }
}
