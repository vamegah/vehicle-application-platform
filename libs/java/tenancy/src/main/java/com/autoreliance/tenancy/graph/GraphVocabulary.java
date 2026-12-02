package com.autoreliance.tenancy.graph;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * The node labels and relationship types a context may use (an allow-list). {@link TenantCypher} accepts no other
 * label or type, so no caller string reaches the query text except a vetted identifier.
 */
public final class GraphVocabulary {

    private static final Pattern LABEL = Pattern.compile("^[A-Z][A-Za-z0-9]{0,63}$");
    private static final Pattern TYPE = Pattern.compile("^[A-Z][A-Z0-9_]{0,63}$");
    private final Set<String> labels;
    private final Set<String> relationshipTypes;

    private GraphVocabulary(Set<String> labels, Set<String> relationshipTypes) {
        for (String l : labels) {
            if (!LABEL.matcher(l).matches() || l.startsWith("Tenant")) {
                throw new IllegalArgumentException("invalid node label " + l);
            }
        }
        for (String t : relationshipTypes) {
            if (!TYPE.matcher(t).matches()) {
                throw new IllegalArgumentException("invalid relationship type " + t);
            }
        }
        this.labels = Set.copyOf(labels);
        this.relationshipTypes = Set.copyOf(relationshipTypes);
    }

    /** Labels are PascalCase and never start with "Tenant" (reserved); types are UPPER_SNAKE_CASE. */
    public static GraphVocabulary of(Set<String> labels, Set<String> relationshipTypes) {
        return new GraphVocabulary(labels, relationshipTypes);
    }

    String label(String label) {
        if (!labels.contains(label)) {
            throw new IllegalArgumentException("label " + label + " is not in the vocabulary");
        }
        return label;
    }

    String type(String type) {
        if (!relationshipTypes.contains(type)) {
            throw new IllegalArgumentException("relationship type " + type + " is not in the vocabulary");
        }
        return type;
    }
}
