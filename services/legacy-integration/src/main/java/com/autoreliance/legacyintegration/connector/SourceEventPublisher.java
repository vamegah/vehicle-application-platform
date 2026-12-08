package com.autoreliance.legacyintegration.connector;
import com.autoreliance.events.CanonicalJson;
import com.autoreliance.events.EventIds;
import com.autoreliance.events.EventValidator;
import com.autoreliance.events.Keys;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AclMapper;
import com.autoreliance.legacyintegration.acl.RecordRejected;
import com.autoreliance.outbox.OutboxWriter;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Writes one translated source record as an event of its ERP or MES topic through the legacy-integration outbox (task 7.2a, design "Source
 * key strategy"). On the caller's connection and transaction, which must be bound to the tenant ({@code app.tenant_id}):
 * <ol>
 * <li>the naturalKey is built from the source system and the mapper's key segments with the shared {@code Keys.naturalKey} (trimmed,
 * {@code |} and {@code %} percent-encoded; an empty segment rejects the record);</li>
 * <li>sourceRecordVersion is set only when the connector declares that its source provides versions, and then on every record;</li>
 * <li>the contentHash is the shared RFC 8785 hash of the payload; when it equals the last published one for (tenant, topic, naturalKey) in
 * {@code source_record_published}, nothing is written;</li>
 * <li>otherwise the envelope (eventId the UUIDv5 of tenantId, eventType, naturalKey, contentHash, and extractedAt) is validated against the
 * contract and written to the outbox together with the new published state.</li>
 * </ol>
 */
public final class SourceEventPublisher {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    private final OutboxWriter outbox = new OutboxWriter(SCHEMA);
    public enum Result { PUBLISHED, UNCHANGED }
    public Result publish(Connection conn, String tenantId, LegacyRecord record, AclMapper.Mapped mapped, boolean sourceProvidesVersions,
            String extractedAt, TraceContext trace) throws RecordRejected, SQLException {
        if (sourceProvidesVersions && record.sourceVersion() == null) {
            throw new RecordRejected("missing-source-version");
        }
        if (!sourceProvidesVersions && record.sourceVersion() != null) {
            throw new RecordRejected("unexpected-source-version");
        }
        String naturalKey = naturalKey(record.sourceSystem(), mapped.keySegments());
        String contentHash = CanonicalJson.contentHash(mapped.payload());
        if (contentHash.equals(lastPublished(conn, tenantId, mapped.topic(), naturalKey))) {
            return Result.UNCHANGED;
        }
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", EventIds.sourceRecordEventId(UUID.fromString(tenantId), mapped.topic(), naturalKey, contentHash, extractedAt).toString());
        event.put("eventType", mapped.topic());
        event.put("version", 1);
        event.put("tenantId", tenantId);
        event.put("occurredAt", extractedAt);
        event.put("sourceSystem", record.sourceSystem());
        event.put("naturalKey", naturalKey);
        event.put("contentHash", contentHash);
        event.put("extractedAt", extractedAt);
        if (record.sourceVersion() != null) {
            event.put("sourceRecordVersion", record.sourceVersion());
        }
        event.set("payload", mapped.payload());
        try {
            EventValidator.validateOutbound(event);
        } catch (IllegalArgumentException invalid) {
            throw new RecordRejected("contract-invalid"); // a legacy value the contract refuses (for example a malformed VIN); not forwarded
        }
        outbox.write(conn, event, trace);
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + SCHEMA + ".source_record_published (tenant_id, topic, natural_key, "
                + "content_hash, source_record_version) VALUES (?::uuid, ?, ?, ?, ?) ON CONFLICT (tenant_id, topic, natural_key) DO UPDATE SET "
                + "content_hash = EXCLUDED.content_hash, source_record_version = EXCLUDED.source_record_version, published_at = now()")) {
            ps.setString(1, tenantId);
            ps.setString(2, mapped.topic());
            ps.setString(3, naturalKey);
            ps.setString(4, contentHash);
            ps.setObject(5, record.sourceVersion());
            ps.executeUpdate();
        }
        return Result.PUBLISHED;
    }
    static String naturalKey(String sourceSystem, List<String> segments) throws RecordRejected {
        List<String> all = new ArrayList<>();
        all.add(sourceSystem);
        all.addAll(segments);
        try {
            String key = Keys.naturalKey(all.toArray(String[]::new));
            if (key.length() > 512) {
                throw new RecordRejected("natural-key-too-long");
            }
            return key;
        } catch (IllegalArgumentException empty) {
            throw new RecordRejected("empty-key-segment");
        }
    }
    private static String lastPublished(Connection conn, String tenantId, String topic, String naturalKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT content_hash FROM " + SCHEMA + ".source_record_published "
                + "WHERE tenant_id = ?::uuid AND topic = ? AND natural_key = ? FOR UPDATE")) {
            ps.setString(1, tenantId);
            ps.setString(2, topic);
            ps.setString(3, naturalKey);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }
}
