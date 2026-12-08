package com.autoreliance.legacyintegration.connector;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
/**
 * The checkpoint per connector and tenant in {@code connector_checkpoint} (task 7.2a, Req 3.3). Read and written on the caller's
 * tenant-bound transaction, so a batch's checkpoint commits together with the batch's events: an interrupted run resumes after the last
 * committed batch.
 */
public final class CheckpointStore {
    private static final String TABLE = LegacyIntegrationPersistence.SCHEMA + ".connector_checkpoint";
    public String read(Connection conn, String tenantId, String connectorName) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT checkpoint_value FROM " + TABLE + " WHERE tenant_id = ?::uuid AND connector_name = ?")) {
            ps.setString(1, tenantId);
            ps.setString(2, connectorName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }
    public void write(Connection conn, String tenantId, String connectorName, String value) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + TABLE + " (connector_name, tenant_id, checkpoint_value) "
                + "VALUES (?, ?::uuid, ?) ON CONFLICT (connector_name, tenant_id) DO UPDATE SET checkpoint_value = EXCLUDED.checkpoint_value, "
                + "updated_at = now()")) {
            ps.setString(1, connectorName);
            ps.setString(2, tenantId);
            ps.setString(3, value);
            ps.executeUpdate();
        }
    }
}
