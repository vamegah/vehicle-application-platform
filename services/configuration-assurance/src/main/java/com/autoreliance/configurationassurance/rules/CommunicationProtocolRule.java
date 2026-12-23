package com.autoreliance.configurationassurance.rules;

import com.autoreliance.configurationassurance.rules.RuleInput.Edge;
import com.autoreliance.configurationassurance.rules.RuleInput.Facts;
import com.autoreliance.configurationassurance.rules.RuleInput.Node;
import java.util.Comparator;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/**
 * PROTO-001 (Req 7.2): two ECUs linked by COMMUNICATES_WITH, at least one of them an ECU of the snapshot (one its artifacts are installed on),
 * share a {@code protocol}. A {@code protocol} on the relationship, when present, is the protocol both ECUs must support. Offending: both
 * ECUs. Missing: an artifact's ECU, an ECU's protocol.
 */
public final class CommunicationProtocolRule extends Rule {

    @Override
    public String id() {
        return "PROTO-001";
    }

    @Override
    public String category() {
        return "communication-protocol";
    }

    @Override
    public String description() {
        return "ECUs that communicate with an ECU of the snapshot use a compatible protocol.";
    }

    @Override
    protected void check(RuleInput.Snapshot snapshot, Facts facts, Findings findings) {
        Set<UUID> ecus = new TreeSet<>(Comparator.comparing(UUID::toString));
        for (Node artifact : artifacts(snapshot, facts)) {
            Node ecu = ecuOf(artifact, facts, findings);
            if (ecu != null) {
                ecus.add(ecu.id());
            }
        }
        for (Edge link : facts.edges().stream().filter(e -> e.type().equals("communicates-with")).sorted(Comparator
                .comparing((Edge e) -> e.from().toString()).thenComparing(e -> e.to().toString())).toList()) {
            var a = facts.node(link.from(), "ecu");
            var b = facts.node(link.to(), "ecu");
            if (a.isEmpty() || b.isEmpty() || !(ecus.contains(link.from()) || ecus.contains(link.to()))) {
                continue;
            }
            String required = link.attributes().get("protocol");
            Set<String> pa = protocols(a.get(), findings);
            Set<String> pb = protocols(b.get(), findings);
            if (pa == null || pb == null) {
                continue;
            }
            boolean compatible = required != null && !required.isBlank() ? pa.contains(required.strip()) && pb.contains(required.strip())
                    : pa.stream().anyMatch(pb::contains);
            if (!compatible) {
                findings.offending(link.from(), link.to());
            }
        }
    }

    private static Set<String> protocols(Node ecu, Findings findings) {
        String value = attribute(ecu, "protocol", findings);
        return value == null ? null : list(value);
    }
}
