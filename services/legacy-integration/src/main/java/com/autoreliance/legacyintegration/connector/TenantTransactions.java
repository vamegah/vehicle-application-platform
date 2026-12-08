package com.autoreliance.legacyintegration.connector;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;
/**
 * One JDBC transaction bound to a tenant (task 7.2a): {@code app.tenant_id} is set with {@code set_config(..., true)}, so it ends with the
 * transaction and the forced row-level security of every legacy_integration table applies. Commits when the work returns, rolls back when
 * it throws.
 */
public final class TenantTransactions {
    private final DataSource dataSource;
    public TenantTransactions(DataSource dataSource) {
        this.dataSource = dataSource;
    }
    @FunctionalInterface
    public interface Work<T, E extends Exception> {
        T run(Connection connection) throws E, SQLException;
    }
    public <T, E extends Exception> T inTenant(String tenantId, Work<T, E> work) throws E, SQLException {
        String tenant = UUID.fromString(tenantId).toString();
        if (!tenant.equals(tenantId)) {
            throw new IllegalArgumentException("tenantId must be a lowercase canonical UUID");
        }
        try (Connection c = dataSource.getConnection()) {
            boolean autoCommit = c.getAutoCommit();
            c.setAutoCommit(false);
            try {
                try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                    ps.setString(1, tenant);
                    ps.execute();
                }
                T result = work.run(c);
                c.commit();
                return result;
            } catch (Exception e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(autoCommit);
            }
        }
    }
}
