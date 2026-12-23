package com.autoreliance.integrationintelligence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Task 9.1: the domain tables of the `integration` schema (V4). Each is tenant-scoped with forced row-level security: tenant A cannot read or
 * write tenant B's rows, and a row cannot reference another tenant's firmware change (the foreign keys carry tenant_id). A risk score
 * outside 0 to 100, a confidence outside 0 to 1, and a score without citations are refused. All data is fictional.
 */
class IntegrationSchemaTest {
    static final String SCHEMA = IntegrationIntelligencePersistence.SCHEMA;
    static final String A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;

    @BeforeAll
    static void migrate() {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        new IntegrationIntelligencePersistence().integrationFlyway(dataSource).migrate();
    }

    @AfterAll
    static void close() {
        dataSource.close();
    }

    static Connection connect() throws SQLException {
        return DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA));
    }

    /** Runs one statement in a transaction bound to the tenant (SET LOCAL through set_config). */
    static int inTenant(String tenant, String sql, Object... params) throws SQLException {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            try (PreparedStatement s = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                s.setString(1, tenant);
                s.executeQuery().close();
            }
            int n;
            try (PreparedStatement s = c.prepareStatement(sql)) {
                for (int i = 0; i < params.length; i++) {
                    s.setObject(i + 1, params[i]);
                }
                n = s.executeUpdate();
            }
            c.commit();
            return n;
        }
    }

    static long count(String tenant, String table) throws SQLException {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            try (PreparedStatement s = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                s.setString(1, tenant);
                s.executeQuery().close();
            }
            try (PreparedStatement s = c.prepareStatement("SELECT count(*) FROM " + SCHEMA + "." + table); ResultSet r = s.executeQuery()) {
                r.next();
                long n = r.getLong(1);
                c.rollback();
                return n;
            }
        }
    }

    static UUID change(String tenant) throws SQLException {
        UUID id = UUID.randomUUID();
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".firmware_change (id, tenant_id, artifact_canonical_id, previous_version, new_version) "
                + "VALUES (?, ?::uuid, ?, '1.0.0', '1.1.0')", id, tenant, UUID.randomUUID());
        return id;
    }

    static void impact(String tenant, UUID change) throws SQLException {
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".impact_result (id, tenant_id, firmware_change_id, truncated, max_depth, affected) "
                + "VALUES (?, ?::uuid, ?, false, 4, '[]'::jsonb)",
                UUID.randomUUID(), tenant, change);
    }

    static void score(String tenant, UUID change, String score, String confidence, String citations) throws SQLException {
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".integration_risk_score (id, tenant_id, firmware_change_id, score, confidence, model_version, "
                + "factors, citations, artifact_canonical_id, computed_at) VALUES (?, ?::uuid, ?, ?::numeric, ?::numeric, 'risk-v1', '[]'::jsonb, ?::jsonb, "
                + "gen_random_uuid(), now())",
                UUID.randomUUID(), tenant, change, score, confidence, citations);
    }

    @Test
    void eachDomainTableIsTenantScopedWithForcedRowLevelSecurity() throws SQLException {
        for (String table : new String[] {"firmware_change", "impact_result", "integration_risk_score"}) {
            try (Connection c = connect(); PreparedStatement s = c.prepareStatement("SELECT c.relrowsecurity, c.relforcerowsecurity, "
                    + "(SELECT count(*) FROM pg_policies p WHERE p.schemaname = n.nspname AND p.tablename = c.relname AND p.policyname = 'tenant_isolation') "
                    + "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = ? AND c.relname = ?")) {
                s.setString(1, SCHEMA);
                s.setString(2, table);
                try (ResultSet r = s.executeQuery()) {
                    assertThat(r.next()).as(table).isTrue();
                    assertThat(r.getBoolean(1)).as("%s RLS enabled", table).isTrue();
                    assertThat(r.getBoolean(2)).as("%s RLS forced", table).isTrue();
                    assertThat(r.getLong(3)).as("%s tenant policy", table).isEqualTo(1);
                }
            }
        }
    }

    @Test
    void tenantACannotReadOrChangeTenantBsRows() throws SQLException {
        long changes = count(A, "firmware_change");
        long impacts = count(A, "impact_result");
        long scores = count(A, "integration_risk_score");
        UUID bChange = change(B);
        impact(B, bChange);
        score(B, bChange, "42.5", "0.8", "[\"evidence-1\"]");
        assertThat(count(A, "firmware_change")).as("A sees none of B's changes").isEqualTo(changes);
        assertThat(count(A, "impact_result")).as("A sees none of B's impact rows").isEqualTo(impacts);
        assertThat(count(A, "integration_risk_score")).as("A sees none of B's scores").isEqualTo(scores);
        assertThat(count(B, "firmware_change")).as("B sees its own change").isPositive();
        assertThat(inTenant(A, "UPDATE " + SCHEMA + ".firmware_change SET new_version = 'x' WHERE id = ?", bChange)).isZero();
        assertThat(inTenant(A, "DELETE FROM " + SCHEMA + ".integration_risk_score WHERE firmware_change_id = ?", bChange)).isZero();
        assertThatThrownBy(() -> inTenant(A, "INSERT INTO " + SCHEMA + ".firmware_change (id, tenant_id, artifact_canonical_id, previous_version, "
                + "new_version) VALUES (?, ?::uuid, ?, '1', '2')", UUID.randomUUID(), B, UUID.randomUUID())).as("A cannot write a row for B")
                .isInstanceOf(SQLException.class).hasMessageContaining("row-level security");
    }

    @Test
    void aRowCannotReferenceAnotherTenantsFirmwareChange() throws SQLException {
        UUID bChange = change(B);
        assertThatThrownBy(() -> impact(A, bChange)).isInstanceOf(SQLException.class).hasMessageContaining("foreign key");
        assertThatThrownBy(() -> score(A, bChange, "10", "0.5", "[\"e\"]")).isInstanceOf(SQLException.class).hasMessageContaining("foreign key");
        UUID aChange = change(A);
        impact(A, aChange);
        score(A, aChange, "10", "0.5", "[\"e\"]");
    }

    @Test
    void aScoreOutOfRangeOrWithoutCitationsIsRefused() throws SQLException {
        // One score per change (V7), so each insert uses its own change.
        score(A, change(A), "0", "0", "[\"e\"]");
        score(A, change(A), "100", "1", "[\"e\"]");
        for (String[] bad : new String[][] {{"100.01", "0.5", "[\"e\"]"}, {"-1", "0.5", "[\"e\"]"}, {"50", "1.001", "[\"e\"]"},
                {"50", "-0.1", "[\"e\"]"}, {"50", "0.5", "[]"}, {"50", "0.5", "{}"}, {"50", "0.5", "\"e\""}}) {
            UUID aChange = change(A);
            assertThatThrownBy(() -> score(A, aChange, bad[0], bad[1], bad[2])).as("%s %s %s", (Object[]) bad)
                    .isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
        }
    }
}
