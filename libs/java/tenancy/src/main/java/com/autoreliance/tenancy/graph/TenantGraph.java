package com.autoreliance.tenancy.graph;

import java.util.List;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;

/** Runs {@link CypherStatement}s, and only those, on the context's Neo4j database. */
public final class TenantGraph {

    private final Driver driver;
    private final SessionConfig sessionConfig;

    public TenantGraph(Driver driver, SessionConfig sessionConfig) {
        this.driver = driver;
        this.sessionConfig = sessionConfig;
    }

    public TenantGraph(Driver driver) {
        this(driver, SessionConfig.defaultConfig());
    }

    public List<Record> read(CypherStatement statement) {
        try (Session s = driver.session(sessionConfig)) {
            return s.executeRead(tx -> tx.run(statement.text(), statement.parameters()).list());
        }
    }

    public List<Record> write(CypherStatement statement) {
        try (Session s = driver.session(sessionConfig)) {
            return s.executeWrite(tx -> tx.run(statement.text(), statement.parameters()).list());
        }
    }
}
