package com.autoreliance.tenancy;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;

/**
 * Tenant-scoped JDBC access (design "PostgreSQL row-level security", Req 15.2). Every transaction sets
 * {@code app.tenant_id} with {@code set_config(..., true)}, the function form of {@code SET LOCAL}, so the value ends
 * with the transaction and a pooled connection never carries a tenant into the next one.
 *
 * <p>Without a tenant the library refuses: {@link #queryCurrentTenant} returns no rows and records an error (log line
 * and {@link #missingTenantCount}), and the transaction methods throw {@link MissingTenantException}. No SQL reaches
 * the database in either case. Row-level security is the second barrier: a connection used without this class sees
 * zero rows.
 */
public final class TenantJdbc {

    @FunctionalInterface
    public interface SqlWork<T> {
        T run(Connection connection) throws SQLException;
    }

    @FunctionalInterface
    public interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    @FunctionalInterface
    public interface RowMapper<T> {
        T map(ResultSet row) throws SQLException;
    }

    private static final System.Logger LOG = System.getLogger(TenantJdbc.class.getName());
    private final DataSource dataSource;
    private final AtomicLong missingTenant = new AtomicLong();

    public TenantJdbc(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /** Runs {@code work} in one transaction scoped to the verified principal's tenant. */
    public <T> T inTransaction(TenantPrincipal principal, SqlWork<T> work) throws SQLException {
        if (principal == null) {
            throw missing("inTransaction");
        }
        return inTenantTransaction(principal.tenantId(), work);
    }

    /** Runs {@code work} in one transaction scoped to the tenant of {@link PrincipalContext}. */
    public <T> T inCurrentTenantTransaction(SqlWork<T> work) throws SQLException {
        TenantPrincipal principal = PrincipalContext.tenant().orElseThrow(() -> missing("inCurrentTenantTransaction"));
        return inTenantTransaction(principal.tenantId(), work);
    }

    /**
     * Runs {@code work} in one transaction scoped to {@code tenant}. For callers whose tenant was verified another way:
     * a Kafka consumer after the inbox checked the envelope tenant against its authorized tenants.
     */
    public <T> T inTenantTransaction(UUID tenant, SqlWork<T> work) throws SQLException {
        if (tenant == null) {
            throw missing("inTenantTransaction");
        }
        try (Connection c = dataSource.getConnection()) {
            boolean autoCommit = c.getAutoCommit();
            c.setAutoCommit(false);
            try {
                try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                    ps.setString(1, tenant.toString());
                    ps.execute();
                }
                T result = work.run(c);
                c.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(autoCommit);
            }
        }
    }

    /** A read in the current request's tenant; with no tenant, no rows and a recorded error. */
    public <T> List<T> queryCurrentTenant(String sql, Binder binder, RowMapper<T> mapper) throws SQLException {
        var principal = PrincipalContext.tenant();
        if (principal.isEmpty()) {
            record("queryCurrentTenant");
            return List.of();
        }
        return inTenantTransaction(principal.get().tenantId(), c -> {
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                binder.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    List<T> out = new ArrayList<>();
                    while (rs.next()) {
                        out.add(mapper.map(rs));
                    }
                    return out;
                }
            }
        });
    }

    /** Refused operations without a tenant since start. */
    public long missingTenantCount() {
        return missingTenant.get();
    }

    private MissingTenantException missing(String operation) {
        record(operation);
        return new MissingTenantException(operation + " refused: no tenant");
    }

    private void record(String operation) {
        missingTenant.incrementAndGet();
        LOG.log(System.Logger.Level.ERROR, "tenant-scoped {0} refused: no verified tenant in the current context", operation);
    }
}
