package com.autoreliance.configurationassurance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Task 10.1 tests of the `configuration` schema (V4) on the bootstrapped PostgreSQL Testcontainer: Flyway applies every migration as the
 * `configuration` role and a second run changes nothing; each domain table carries tenant_id with forced row-level security, so tenant A
 * cannot read, change, or write tenant B's rows; a row cannot reference another tenant's rule set or validation (the foreign keys carry
 * tenant_id); the contract's statuses, categories, version pattern, score bounds, and non-empty citations are enforced; and the
 * `configuration` role cannot read the `integration` schema. All data is fictional; each test uses fresh tenants.
 */
class ConfigurationSchemaTest {

    static final String SCHEMA = ConfigurationAssurancePersistence.SCHEMA;
    static final List<String> DOMAIN_TABLES = List.of("rule_set", "config_validation_result", "config_validation_rule_result", "configuration_risk_score",
            "configuration_snapshot");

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
        new ConfigurationAssurancePersistence().configurationFlyway(dataSource).migrate();
    }

    @AfterAll
    static void close() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    static Connection connect() throws SQLException {
        return DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA));
    }

    /** Runs one statement in a transaction bound to the tenant (SET LOCAL through set_config). */
    static int inTenant(UUID tenant, String sql, Object... params) throws SQLException {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            bind(c, tenant);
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

    static void bind(Connection c, UUID tenant) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
            s.setString(1, tenant.toString());
            s.executeQuery().close();
        }
    }

    static long count(UUID tenant, String table) throws SQLException {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            bind(c, tenant);
            try (PreparedStatement s = c.prepareStatement("SELECT count(*) FROM " + SCHEMA + "." + table); ResultSet r = s.executeQuery()) {
                r.next();
                long n = r.getLong(1);
                c.rollback();
                return n;
            }
        }
    }

    static void ruleSet(UUID tenant, String version) throws SQLException {
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".rule_set (tenant_id, version, definition_json) VALUES (?, ?, '{\"rules\": []}'::jsonb)", tenant, version);
    }

    static UUID result(UUID tenant, String version) throws SQLException {
        UUID id = UUID.randomUUID();
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".config_validation_result (id, tenant_id, snapshot_canonical_id, rule_set_version, overall_status) "
                + "VALUES (?, ?, ?, ?, 'fail')", id, tenant, UUID.randomUUID(), version);
        return id;
    }

    static void ruleResult(UUID tenant, UUID result, String ruleId, String category, String status) throws SQLException {
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".config_validation_rule_result (id, tenant_id, result_id, rule_id, rule_category, status, "
                + "offending_entities, missing_data) VALUES (?, ?, ?, ?, ?, ?, '[]'::jsonb, '[]'::jsonb)", UUID.randomUUID(), tenant, result, ruleId, category,
                status);
    }

    static void score(UUID tenant, UUID result, String score, String confidence, String citations) throws SQLException {
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".configuration_risk_score (id, tenant_id, validation_result_id, score, confidence, model_version, "
                + "rule_factors, citations) VALUES (?, ?, ?, ?::numeric, ?::numeric, 'fic-config-risk-1', '[]'::jsonb, ?::jsonb)", UUID.randomUUID(), tenant,
                result, score, confidence, citations);
    }

    /** A tenant with one rule set, one validation, one rule result, and one score. */
    static UUID populated(UUID tenant) throws SQLException {
        ruleSet(tenant, "v1");
        UUID result = result(tenant, "v1");
        ruleResult(tenant, result, "HW-001", "hardware-revision-compatibility", "fail");
        score(tenant, result, "42.5", "0.8", "[{\"type\": \"rule-result\", \"id\": \"r-1\"}]");
        inTenant(tenant, "INSERT INTO " + SCHEMA + ".configuration_snapshot (tenant_id, canonical_id, entity_version, vehicle_canonical_id, region, "
                + "artifact_ids) VALUES (?, ?, 1, ?, 'FIC-EU', ?::jsonb)", tenant, UUID.randomUUID(), UUID.randomUUID(), "[\"" + UUID.randomUUID() + "\"]");
        return result;
    }

    // ------------------------------------------------------------------ migrations

    @Test
    void flywayAppliedEveryMigrationAsTheContextRoleAndASecondRunChangesNothing() throws SQLException {
        Flyway flyway = new ConfigurationAssurancePersistence().configurationFlyway(dataSource);
        assertThat(flyway.info().pending()).isEmpty();
        assertThat(flyway.info().current().getVersion().getVersion()).isEqualTo("5");
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        try (Connection c = connect(); PreparedStatement s = c.prepareStatement("SELECT c.relname, pg_get_userbyid(c.relowner) FROM pg_class c "
                + "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = ? AND c.relname = ANY (?)")) {
            s.setString(1, SCHEMA);
            s.setArray(2, c.createArrayOf("text", DOMAIN_TABLES.toArray()));
            int found = 0;
            try (ResultSet r = s.executeQuery()) {
                while (r.next()) {
                    found++;
                    assertThat(r.getString(2)).as("%s owner", r.getString(1)).isEqualTo(SCHEMA);
                }
            }
            assertThat(found).isEqualTo(DOMAIN_TABLES.size());
        }
    }

    // ------------------------------------------------------------------ row-level security

    @Test
    void eachDomainTableCarriesTenantIdWithForcedRowLevelSecurity() throws SQLException {
        for (String table : DOMAIN_TABLES) {
            try (Connection c = connect(); PreparedStatement s = c.prepareStatement("SELECT c.relrowsecurity, c.relforcerowsecurity, "
                    + "(SELECT count(*) FROM pg_policies p WHERE p.schemaname = n.nspname AND p.tablename = c.relname AND p.policyname = 'tenant_isolation'), "
                    + "(SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = 'tenant_id' AND a.attnotnull) "
                    + "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = ? AND c.relname = ?")) {
                s.setString(1, SCHEMA);
                s.setString(2, table);
                try (ResultSet r = s.executeQuery()) {
                    assertThat(r.next()).as(table).isTrue();
                    assertThat(r.getBoolean(1)).as("%s RLS enabled", table).isTrue();
                    assertThat(r.getBoolean(2)).as("%s RLS forced", table).isTrue();
                    assertThat(r.getLong(3)).as("%s tenant policy", table).isEqualTo(1);
                    assertThat(r.getString(4)).as("%s tenant_id uuid not null", table).isEqualTo("uuid");
                }
            }
        }
    }

    @Test
    void tenantACannotReadChangeOrWriteTenantBsRows() throws SQLException {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID bResult = populated(b);
        for (String table : DOMAIN_TABLES) {
            assertThat(count(a, table)).as("A sees none of B's %s rows", table).isZero();
            assertThat(count(b, table)).as("B sees its own %s row", table).isEqualTo(1);
        }
        assertThat(inTenant(a, "UPDATE " + SCHEMA + ".config_validation_result SET overall_status = 'pass' WHERE id = ?", bResult)).isZero();
        assertThat(inTenant(a, "DELETE FROM " + SCHEMA + ".configuration_risk_score WHERE validation_result_id = ?", bResult)).isZero();
        assertThat(inTenant(a, "UPDATE " + SCHEMA + ".rule_set SET activated_at = now() WHERE tenant_id = ?", b)).isZero();
        assertThatThrownBy(() -> inTenant(a, "INSERT INTO " + SCHEMA + ".rule_set (tenant_id, version, definition_json) VALUES (?, 'v9', '{}'::jsonb)", b))
                .as("A cannot write a row for B").isInstanceOf(SQLException.class).hasMessageContaining("row-level security");
        try (Connection c = connect(); PreparedStatement s = c.prepareStatement("SELECT count(*) FROM " + SCHEMA + ".config_validation_result")) {
            try (ResultSet r = s.executeQuery()) {
                r.next();
                assertThat(r.getLong(1)).as("without a tenant no row is visible").isZero();
            }
        }
    }

    @Test
    void aRowCannotReferenceAnotherTenantsRuleSetOrValidation() throws SQLException {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID bResult = populated(b);
        assertThatThrownBy(() -> result(a, "v1")).as("B's rule set v1 does not exist for A").isInstanceOf(SQLException.class)
                .hasMessageContaining("foreign key");
        assertThatThrownBy(() -> ruleResult(a, bResult, "HW-002", "calibration-presence", "pass")).isInstanceOf(SQLException.class)
                .hasMessageContaining("foreign key");
        assertThatThrownBy(() -> score(a, bResult, "10", "0.5", "[{\"type\": \"rule-result\", \"id\": \"r\"}]")).isInstanceOf(SQLException.class)
                .hasMessageContaining("foreign key");
        ruleSet(a, "v1");
        UUID aResult = result(a, "v1");
        ruleResult(a, aResult, "HW-001", "hardware-revision-compatibility", "pass");
        assertThat(count(a, "config_validation_rule_result")).isEqualTo(1);
    }

    // ------------------------------------------------------------------ value constraints

    @Test
    void theContractsValueConstraintsAreEnforced() throws SQLException {
        UUID t = UUID.randomUUID();
        ruleSet(t, "fic-2026.12_r1");
        for (String bad : List.of("", "-v1", "v 1", "x".repeat(65))) {
            assertThatThrownBy(() -> ruleSet(t, bad)).as("version %s", bad).isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
        }
        assertThatThrownBy(() -> inTenant(t, "INSERT INTO " + SCHEMA + ".config_validation_result (id, tenant_id, snapshot_canonical_id, rule_set_version, "
                + "overall_status) VALUES (?, ?, ?, 'fic-2026.12_r1', 'passed')", UUID.randomUUID(), t, UUID.randomUUID()))
                .isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
        UUID result = result(t, "fic-2026.12_r1");
        for (String category : List.of("hardware-revision-compatibility", "firmware-dependency", "communication-protocol", "regional-configuration",
                "calibration-presence", "programming-readiness")) {
            ruleResult(t, result, "R-" + category, category, "not-evaluable");
        }
        assertThatThrownBy(() -> ruleResult(t, result, "R-x", "warranty", "pass")).isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
        assertThatThrownBy(() -> ruleResult(t, result, "R-y", "firmware-dependency", "unknown")).isInstanceOf(SQLException.class)
                .hasMessageContaining("check constraint");
        assertThatThrownBy(() -> ruleResult(t, result, "R-calibration-presence", "calibration-presence", "pass")).as("one result per rule")
                .isInstanceOf(SQLException.class).hasMessageContaining("duplicate key");
        for (String[] good : new String[][] {{"0", "0"}, {"100", "1"}}) {
            score(t, result(t, "fic-2026.12_r1"), good[0], good[1], "[{\"type\": \"rule-result\", \"id\": \"r\"}]");
        }
        for (String[] bad : new String[][] {{"100.01", "0.5", "[{}]"}, {"-1", "0.5", "[{}]"}, {"50", "1.001", "[{}]"}, {"50", "-0.1", "[{}]"},
                {"50", "0.5", "[]"}, {"50", "0.5", "{}"}}) {
            UUID r = result(t, "fic-2026.12_r1");
            assertThatThrownBy(() -> score(t, r, bad[0], bad[1], bad[2])).as("%s %s %s", (Object[]) bad).isInstanceOf(SQLException.class)
                    .hasMessageContaining("check constraint");
        }
        score(t, result, "12", "0.4", "[{}]");
        assertThatThrownBy(() -> score(t, result, "13", "0.4", "[{}]")).as("one score per validation").isInstanceOf(SQLException.class)
                .hasMessageContaining("duplicate key");
    }

    // ------------------------------------------------------------------ cross-schema

    @Test
    void theConfigurationRoleCannotReadTheIntegrationSchema() throws SQLException {
        for (String table : List.of("firmware_change", "impact_result", "integration_risk_score", "outbox")) {
            try (Connection c = connect(); PreparedStatement s = c.prepareStatement("SELECT count(*) FROM integration." + table)) {
                assertThatThrownBy(s::executeQuery).as("integration.%s", table).isInstanceOf(SQLException.class).hasMessageContaining("permission denied");
            }
        }
    }
}
