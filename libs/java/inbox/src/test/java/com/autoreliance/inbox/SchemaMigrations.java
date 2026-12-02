package com.autoreliance.inbox;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

/** Applies a context's V1 to V3 migrations once per shared test database, so test classes may share a schema in any order. */
final class SchemaMigrations {

    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();

    private SchemaMigrations() {
    }

    static synchronized void ensure(Connection c, String schema, String migrationDir) throws Exception {
        try (Statement s = c.createStatement()) {
            try (ResultSet rs = s.executeQuery("SELECT to_regclass('" + schema + ".inbox_event') IS NOT NULL")) {
                rs.next();
                if (rs.getBoolean(1)) {
                    return;
                }
            }
            for (String file : List.of("V1__baseline.sql", "V2__outbox_relay.sql", "V3__inbox_key.sql")) {
                s.execute(Files.readString(REPO.resolve(migrationDir).resolve(file)));
            }
        }
    }
}
