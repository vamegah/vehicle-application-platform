package com.autoreliance.integrationintelligence.identity;

import com.autoreliance.inbox.InboundEvent;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;

/**
 * The bounded retry buffer of the identity consumer (task 9.2, Req 4.5): table {@code integration.identity_pending}. Every method runs on a
 * connection that is already bound to the tenant ({@code app.tenant_id}), by the inbox consumer or by the sweeper, so row-level security
 * confines it to that tenant's rows; the tenant is still written and filtered explicitly.
 */
final class HeldIdentityEvents {

    static final String TABLE = "integration.identity_pending";
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    /** A held event: the snapshot it carries, the artifacts still missing, and where the record came from. */
    record Held(UUID id, UUID canonicalId, UUID eventId, int entityVersion, List<UUID> missing, int attempts, Instant firstHeldAt,
            String topic, int partition, long offset, String key, String envelopeJson) {
    }

    /**
     * Holds the event, or replaces a held older version of the same snapshot. An equal or older version than the held one changes nothing,
     * so a redelivered record does not reset its attempt count.
     */
    void hold(Connection c, InboundEvent event, UUID canonicalId, int entityVersion, List<UUID> missing) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + TABLE + " (id, tenant_id, canonical_id, event_id, entity_version, missing, "
                + "original_topic, original_partition, original_offset, original_key, original_value) VALUES (?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?, ?) "
                + "ON CONFLICT (tenant_id, canonical_id) DO UPDATE SET event_id = EXCLUDED.event_id, entity_version = EXCLUDED.entity_version, "
                + "missing = EXCLUDED.missing, attempts = 0, first_held_at = now(), last_attempt_at = NULL, original_topic = EXCLUDED.original_topic, "
                + "original_partition = EXCLUDED.original_partition, original_offset = EXCLUDED.original_offset, original_key = EXCLUDED.original_key, "
                + "original_value = EXCLUDED.original_value WHERE " + TABLE + ".entity_version < EXCLUDED.entity_version")) {
            ps.setObject(1, UUID.randomUUID());
            ps.setObject(2, event.tenantId());
            ps.setObject(3, canonicalId);
            ps.setObject(4, event.eventId());
            ps.setInt(5, entityVersion);
            ps.setString(6, MAPPER.writeValueAsString(missing.stream().map(UUID::toString).sorted().toList()));
            ps.setString(7, event.topic());
            ps.setInt(8, event.partition());
            ps.setLong(9, event.offset());
            ps.setString(10, event.key());
            ps.setString(11, event.envelope().toString());
            ps.executeUpdate();
        }
    }

    /** The tenant's held events that wait for this artifact. */
    List<Held> waitingFor(Connection c, UUID tenant, UUID artifactCanonicalId) throws SQLException {
        return select(c, "WHERE tenant_id = ? AND missing @> jsonb_build_array(?::text) ORDER BY first_held_at", tenant, artifactCanonicalId.toString());
    }

    /** Every held event of the tenant, locked for this transaction; a row another sweeper holds is skipped. */
    List<Held> lockAll(Connection c, UUID tenant) throws SQLException {
        return select(c, "WHERE tenant_id = ? ORDER BY first_held_at FOR UPDATE SKIP LOCKED", tenant, null);
    }

    private List<Held> select(Connection c, String tail, UUID tenant, String artifact) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT id, canonical_id, event_id, entity_version, missing::text, attempts, first_held_at, "
                + "original_topic, original_partition, original_offset, original_key, original_value FROM " + TABLE + " " + tail)) {
            ps.setObject(1, tenant);
            if (artifact != null) {
                ps.setString(2, artifact);
            }
            List<Held> out = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    List<UUID> missing = new ArrayList<>();
                    MAPPER.readTree(rs.getString(5)).forEach(n -> missing.add(UUID.fromString(n.asString())));
                    out.add(new Held(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class), rs.getObject(3, UUID.class), rs.getInt(4), List.copyOf(missing),
                            rs.getInt(6), rs.getTimestamp(7).toInstant(), rs.getString(8), rs.getInt(9), rs.getLong(10), rs.getString(11), rs.getString(12)));
                }
            }
            return out;
        }
    }

    void delete(Connection c, UUID tenant, UUID id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM " + TABLE + " WHERE tenant_id = ? AND id = ?")) {
            ps.setObject(1, tenant);
            ps.setObject(2, id);
            ps.executeUpdate();
        }
    }

    /** Drops the held versions of this snapshot that an applied version of the same snapshot supersedes. */
    void deleteUpTo(Connection c, UUID tenant, UUID canonicalId, int entityVersion) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM " + TABLE + " WHERE tenant_id = ? AND canonical_id = ? AND entity_version <= ?")) {
            ps.setObject(1, tenant);
            ps.setObject(2, canonicalId);
            ps.setInt(3, entityVersion);
            ps.executeUpdate();
        }
    }

    void updateMissing(Connection c, UUID tenant, UUID id, List<UUID> missing) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + TABLE + " SET missing = ?::jsonb WHERE tenant_id = ? AND id = ?")) {
            ps.setString(1, MAPPER.writeValueAsString(missing.stream().map(UUID::toString).sorted().toList()));
            ps.setObject(2, tenant);
            ps.setObject(3, id);
            ps.executeUpdate();
        }
    }

    /** One more failed attempt; returns the new count. */
    int countAttempt(Connection c, UUID tenant, UUID id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + TABLE + " SET attempts = attempts + 1, last_attempt_at = now() "
                + "WHERE tenant_id = ? AND id = ? RETURNING attempts")) {
            ps.setObject(1, tenant);
            ps.setObject(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    long count(Connection c, UUID tenant) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM " + TABLE + " WHERE tenant_id = ?")) {
            ps.setObject(1, tenant);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }
}
