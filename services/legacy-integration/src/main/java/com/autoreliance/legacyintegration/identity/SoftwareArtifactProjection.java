package com.autoreliance.legacyintegration.identity;
import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
/**
 * The software-artifact projection of legacy-integration (task 7.3b, option A): the handler of group legacy-integration-identity on
 * vehicle.identity.resolved, and the lookup the CI connectors use (task 7.3c). The inbox consumer has already validated the event, checked
 * its tenant, recorded its eventId, and bound app.tenant_id; this handler runs in that transaction.
 * <ul>
 * <li>Only software-artifact events are kept; vehicle, component-instance, and configuration-snapshot events change nothing.</li>
 * <li>An event whose entityVersion is not higher than the stored one changes nothing, so redelivery and reordering are harmless.</li>
 * <li>The lookup returns the Canonical_ID of a triple only when exactly one artifact has it; none or several is empty.</li>
 * </ul>
 */
public final class SoftwareArtifactProjection implements EventHandler {
    public static final String GROUP = "legacy-integration-identity";
    public static final String TOPIC = "vehicle.identity.resolved";
    static final String TABLE = LegacyIntegrationPersistence.SCHEMA + ".identity_software_artifact";
    @Override
    public void handle(Connection connection, InboundEvent event) throws SQLException {
        JsonNode payload = event.envelope().get("payload");
        if (!"software-artifact".equals(payload.get("entityType").asString())) {
            return;
        }
        JsonNode attributes = payload.get("attributes");
        String ecu = required(attributes, "ecu");
        String firmware = required(attributes, "firmwareVersion");
        String calibration = required(attributes, "calibrationId");
        try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + TABLE + " (tenant_id, canonical_id, ecu, firmware_version, calibration_id, "
                + "entity_version) VALUES (?, ?::uuid, ?, ?, ?, ?) ON CONFLICT (tenant_id, canonical_id) DO UPDATE SET ecu = EXCLUDED.ecu, "
                + "firmware_version = EXCLUDED.firmware_version, calibration_id = EXCLUDED.calibration_id, entity_version = EXCLUDED.entity_version, "
                + "updated_at = now() WHERE " + TABLE + ".entity_version < EXCLUDED.entity_version")) {
            ps.setObject(1, event.tenantId());
            ps.setString(2, payload.get("canonicalId").asString());
            ps.setString(3, ecu);
            ps.setString(4, firmware);
            ps.setString(5, calibration);
            ps.setInt(6, payload.get("entityVersion").asInt());
            ps.executeUpdate();
        }
    }
    private static String required(JsonNode attributes, String field) {
        JsonNode value = attributes == null ? null : attributes.get(field);
        if (value == null || !value.isString() || value.asString().isBlank()) {
            throw new IllegalArgumentException("a software-artifact event without its " + field);
        }
        return value.asString();
    }
    /** The Canonical_ID of the tenant's one software artifact with this triple, on a tenant-bound connection; empty when none or several. */
    public static Optional<UUID> lookup(Connection connection, String ecu, String firmwareVersion, String calibrationId) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT canonical_id FROM " + TABLE + " WHERE ecu = ? AND firmware_version = ? "
                + "AND calibration_id = ? LIMIT 2")) {
            ps.setString(1, ecu);
            ps.setString(2, firmwareVersion);
            ps.setString(3, calibrationId);
            List<UUID> found = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    found.add(rs.getObject(1, UUID.class));
                }
            }
            return found.size() == 1 ? Optional.of(found.get(0)) : Optional.empty();
        }
    }
}
