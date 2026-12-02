package com.autoreliance.tenancy;

import static com.autoreliance.tenancy.Tokens.TENANT_A;
import static com.autoreliance.tenancy.Tokens.TENANT_B;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Task 4.4 Testcontainers tests (the PostgreSQL image of platform/docker-compose.yml with the task 1.3 bootstrap) of the
 * JDBC tenant transactions: pooled connections never leak tenant context, a query without a tenant returns no rows and
 * records an error, and tenant A cannot read or write tenant B's rows. All data is fictional.
 */
class TenantJdbcTest {

    static final String SCHEMA = "release";
    static BootstrappedPostgres pg;
    static HikariDataSource pool;
    static TenantJdbc jdbc;
    static final Tokens TOKENS = Tokens.generate("internal-principal:1");

    @BeforeAll
    static void start() throws Exception {
        pg = BootstrappedPostgres.shared();
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA)); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE IF NOT EXISTS release.tenancy_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL, label text NOT NULL)");
            s.execute("SELECT platform.enable_tenant_rls('release.tenancy_probe')");
        }
        pool = new HikariDataSource();
        pool.setJdbcUrl(pg.jdbcUrl());
        pool.setUsername(SCHEMA);
        pool.setPassword(pg.credentialFor(SCHEMA));
        pool.setMaximumPoolSize(1); // every call reuses the same physical connection
        jdbc = new TenantJdbc(pool);
        for (String tenant : List.of(TENANT_A, TENANT_B)) {
            jdbc.inTenantTransaction(UUID.fromString(tenant), c -> insert(c, tenant, "fictional row of " + tenant));
        }
    }

    @AfterAll
    static void stop() {
        if (pool != null) {
            pool.close();
        }
    }

    static int insert(Connection c, String tenant, String label) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO release.tenancy_probe (id, tenant_id, label) VALUES (?, ?, ?)")) {
            ps.setObject(1, UUID.randomUUID());
            ps.setObject(2, UUID.fromString(tenant));
            ps.setString(3, label);
            return ps.executeUpdate();
        }
    }

    static List<String> tenantsSeen(Connection c) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery("SELECT DISTINCT tenant_id::text FROM release.tenancy_probe")) {
            List<String> out = new java.util.ArrayList<>();
            while (rs.next()) {
                out.add(rs.getString(1));
            }
            return out;
        }
    }

    static TenantPrincipal principal(String tenant) throws Exception {
        return (TenantPrincipal) TOKENS.verifier().verify(TOKENS.tenantToken(tenant, "release-assurance"), "release-assurance");
    }

    @Test
    void aPooledConnectionCarriesNoTenantIntoTheNextTransaction() throws Exception {
        assertThat(jdbc.inTransaction(principal(TENANT_A), TenantJdbcTest::tenantsSeen)).containsExactly(TENANT_A);
        try (Connection c = pool.getConnection(); Statement s = c.createStatement()) {
            try (ResultSet rs = s.executeQuery("SELECT coalesce(current_setting('app.tenant_id', true), '')")) {
                rs.next();
                assertThat(rs.getString(1)).as("SET LOCAL ended with the transaction").isEmpty();
            }
            assertThat(tenantsSeen(c)).as("the same physical connection without a tenant sees zero rows").isEmpty();
        }
        assertThat(jdbc.inTransaction(principal(TENANT_B), TenantJdbcTest::tenantsSeen)).containsExactly(TENANT_B);
    }

    @Test
    void aRolledBackTransactionAlsoLeavesNoTenant() throws Exception {
        assertThatThrownBy(() -> jdbc.inTransaction(principal(TENANT_A), c -> {
            insert(c, TENANT_A, "fictional row that is rolled back");
            throw new SQLException("simulated failure");
        })).hasMessageContaining("simulated failure");
        try (Connection c = pool.getConnection()) {
            assertThat(c.getAutoCommit()).isTrue();
            assertThat(tenantsSeen(c)).isEmpty();
        }
        assertThat(jdbc.<Long>inTransaction(principal(TENANT_A), c -> {
            try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery("SELECT count(*) FROM release.tenancy_probe WHERE label LIKE '%rolled back'")) {
                rs.next();
                return rs.getLong(1);
            }
        })).isZero();
    }

    @Test
    void aQueryWithoutTenantContextReturnsNoRowsAndRecordsAnError() throws Exception {
        long before = jdbc.missingTenantCount();
        List<String> rows = jdbc.queryCurrentTenant("SELECT label FROM release.tenancy_probe", ps -> { }, rs -> rs.getString(1));
        assertThat(rows).isEmpty();
        assertThat(jdbc.missingTenantCount()).isEqualTo(before + 1);
        assertThatThrownBy(() -> jdbc.inCurrentTenantTransaction(TenantJdbcTest::tenantsSeen)).isInstanceOf(MissingTenantException.class);
        assertThatThrownBy(() -> jdbc.inTenantTransaction(null, TenantJdbcTest::tenantsSeen)).isInstanceOf(MissingTenantException.class);
        assertThat(jdbc.missingTenantCount()).isEqualTo(before + 3);
    }

    @Test
    void theCurrentRequestTenantScopesTheQuery() throws Exception {
        try (PrincipalContext.Scope ignored = PrincipalContext.bind(principal(TENANT_B))) {
            List<String> tenants = jdbc.queryCurrentTenant("SELECT tenant_id::text FROM release.tenancy_probe", ps -> { }, rs -> rs.getString(1));
            assertThat(tenants).isNotEmpty().containsOnly(TENANT_B);
        }
    }

    @Test
    void tenantACannotReadOrWriteTenantBRows() throws Exception {
        TenantPrincipal a = principal(TENANT_A);
        assertThat(jdbc.<Long>inTransaction(a, c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM release.tenancy_probe WHERE tenant_id = ?")) {
                ps.setObject(1, UUID.fromString(TENANT_B));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getLong(1);
                }
            }
        })).isZero();
        assertThatThrownBy(() -> jdbc.inTransaction(a, c -> insert(c, TENANT_B, "fictional forged row")))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("42501"));
        assertThat(jdbc.<Integer>inTransaction(a, c -> {
            try (Statement s = c.createStatement()) {
                return s.executeUpdate("UPDATE release.tenancy_probe SET label = 'fictional overwrite' WHERE tenant_id = '" + TENANT_B + "'");
            }
        })).as("no tenant B row is visible to update").isZero();
    }
}
