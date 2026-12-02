package com.autoreliance.tenancy.graph;

import java.util.Map;

/**
 * A tenant-scoped Cypher statement. Only {@link TenantCypher} creates one (package-private constructor), and
 * {@link TenantGraph} runs nothing else, so callers cannot run free-form Cypher.
 */
public final class CypherStatement {

    private final String text;
    private final Map<String, Object> parameters;

    CypherStatement(String text, Map<String, Object> parameters) {
        this.text = text;
        this.parameters = Map.copyOf(parameters);
    }

    public String text() {
        return text;
    }

    public Map<String, Object> parameters() {
        return parameters;
    }

    @Override
    public String toString() {
        return text;
    }
}
