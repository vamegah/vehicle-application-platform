package com.autoreliance.events;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;
import java.util.regex.Pattern;

/** Deterministic UUIDv5 identifiers of the document and ERP/MES topics (x-event-id, x-canonical-document-id). */
public final class EventIds {

    public static final UUID DOCUMENT_EVENT_NAMESPACE = UUID.fromString("8f3fe46b-2e15-4f9a-9edc-92db17782478");
    public static final UUID SOURCE_RECORD_EVENT_NAMESPACE = UUID.fromString("5aebf2d8-b259-40a3-a845-8395f935e626");
    public static final UUID CANONICAL_DOCUMENT_NAMESPACE = UUID.fromString("6a989323-5593-4151-a580-cea41ce243ab");
    private static final Pattern HEX64 = Pattern.compile("^[0-9a-f]{64}$");

    private EventIds() {
    }

    /** RFC 9562 version 5 (SHA-1) UUID of {@code name} (UTF-8) in {@code namespace}. */
    public static UUID uuid5(UUID namespace, String name) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            ByteBuffer ns = ByteBuffer.allocate(16);
            ns.putLong(namespace.getMostSignificantBits()).putLong(namespace.getLeastSignificantBits());
            sha1.update(ns.array());
            byte[] hash = sha1.digest(name.getBytes(StandardCharsets.UTF_8));
            hash[6] = (byte) ((hash[6] & 0x0f) | 0x50);
            hash[8] = (byte) ((hash[8] & 0x3f) | 0x80);
            ByteBuffer b = ByteBuffer.wrap(hash, 0, 16);
            return new UUID(b.getLong(), b.getLong());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** eventId of document.text.extracted: UUIDv5 of tenantId|canonicalDocumentId|contentSha256. */
    public static UUID documentEventId(UUID tenantId, UUID canonicalDocumentId, String contentSha256) {
        return uuid5(DOCUMENT_EVENT_NAMESPACE, tenantId + "|" + canonicalDocumentId + "|" + hex64(contentSha256));
    }

    /** eventId of the four ERP and MES topics: UUIDv5 of tenantId|eventType|naturalKey|contentHash|extractedAt. */
    public static UUID sourceRecordEventId(UUID tenantId, String eventType, String naturalKey, String contentHash, String extractedAt) {
        var definition = EventCatalog.find(eventType, 1)
                .filter(d -> d.eventIdRule() != null && d.eventIdRule().nameTemplate().contains("{naturalKey}"))
                .orElseThrow(() -> new IllegalArgumentException(eventType + " is not an ERP or MES source topic"));
        if (naturalKey == null || naturalKey.isEmpty() || extractedAt == null || extractedAt.isEmpty()) {
            throw new IllegalArgumentException("naturalKey and extractedAt are required");
        }
        return uuid5(SOURCE_RECORD_EVENT_NAMESPACE,
                tenantId + "|" + definition.eventType() + "|" + naturalKey + "|" + hex64(contentHash) + "|" + extractedAt);
    }

    /** canonicalDocumentId assigned at discovery: UUIDv5 of tenantId|sourceSystem|sourceDocKey. */
    public static UUID canonicalDocumentId(UUID tenantId, String sourceSystem, String sourceDocKey) {
        if (sourceSystem == null || sourceSystem.isEmpty() || sourceDocKey == null || sourceDocKey.isEmpty()) {
            throw new IllegalArgumentException("sourceSystem and sourceDocKey are required");
        }
        return uuid5(CANONICAL_DOCUMENT_NAMESPACE, tenantId + "|" + sourceSystem + "|" + sourceDocKey);
    }

    private static String hex64(String value) {
        if (value == null || !HEX64.matcher(value).matches()) {
            throw new IllegalArgumentException("expected 64 lowercase hex characters");
        }
        return value;
    }
}
