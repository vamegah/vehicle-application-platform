package com.autoreliance.integrationintelligence.graph;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Session;

/**
 * The Dependency_Graph schema (task 9.1): one uniqueness constraint on {@code (tenantId, canonicalId)} per label, created at startup with
 * {@code IF NOT EXISTS}, so a second start changes nothing. Each constraint is backed by a range index on the same two properties, which
 * serves the indexed {@code (tenantId, canonicalId)} lookups of the Impact_Analyzer (Req 5.6); no separate index is created.
 *
 * <p>Neo4j 5 Community has no property existence constraint (Enterprise only), so the database cannot require {@code tenantId}. Tenancy rests
 * on the tenant-scoped builder, which writes {@code tenantId} and {@code Tenant_<id>} on every node and matches only on both.
 *
 * <p>These schema statements are the only Cypher in this context that is not built by the tenant-scoped builder: they are constants, take no
 * input, and carry no tenant because a constraint applies to every tenant's nodes of a label.
 */
public final class DependencyGraphSchema {
    private final Driver driver;

    public DependencyGraphSchema(Driver driver) {
        this.driver = driver;
    }

    /** The constraint name of a label: {@code firmwareversion_tenant_canonical_unique}. */
    public static String constraintName(String label) {
        return label.toLowerCase(Locale.ROOT) + "_tenant_canonical_unique";
    }

    /** The schema statements, one per label. */
    public static List<String> statements() {
        List<String> out = new ArrayList<>();
        for (String label : DependencyGraph.LABELS) {
            out.add("CREATE CONSTRAINT " + constraintName(label) + " IF NOT EXISTS FOR (n:`" + label + "`) REQUIRE (n.tenantId, n."
                    + DependencyGraph.CANONICAL_ID + ") IS UNIQUE");
        }
        return List.copyOf(out);
    }

    /** Creates the missing constraints; a failure fails the context start. */
    public void apply() {
        try (Session session = driver.session()) {
            for (String statement : statements()) {
                session.run(statement).consume();
            }
        }
    }
}
