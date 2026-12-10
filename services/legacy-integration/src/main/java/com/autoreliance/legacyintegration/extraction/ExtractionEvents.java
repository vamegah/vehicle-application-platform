package com.autoreliance.legacyintegration.extraction;
import com.autoreliance.events.EventIds;
import com.autoreliance.events.Keys;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Builds the {@code document.text.extracted} event and the {@code dlt.legacy-integration-extraction} record (task 7.5b), as their contracts
 * define them. The event's eventId is the UUIDv5 of the idempotency key (tenantId, canonicalDocumentId, contentSha256); exactly one of
 * {@code extractedText} and {@code textUri} is set. Neither holds a credential; the record never holds document content.
 */
final class ExtractionEvents {
    static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter RFC3339_MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private ExtractionEvents() {
    }
    static String timestamp(Instant instant) {
        return RFC3339_MILLIS.format(instant);
    }
    /** {@code inlineText} non-null for inline delivery, else {@code textUri} non-null. */
    static ObjectNode documentTextExtracted(ExtractionJobs.Job job, String extractorVersion, int pageCount, String textSha256, long textSizeBytes,
            String inlineText, String textUri, Instant extractedAt) {
        String at = timestamp(extractedAt);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("canonicalDocumentId", job.documentId().toString());
        payload.put("objectStoreUri", "s3://" + job.objectBucket() + "/" + job.objectKey());
        payload.put("contentSha256", job.contentSha256());
        payload.put("mediaType", "application/pdf");
        payload.put("sizeBytes", job.sizeBytes());
        payload.put("pageCount", pageCount);
        if (inlineText != null) {
            payload.put("extractedText", inlineText);
        } else {
            payload.put("textUri", textUri);
        }
        payload.put("textSha256", textSha256);
        payload.put("textSizeBytes", textSizeBytes);
        payload.put("extractorVersion", extractorVersion);
        ObjectNode event = JSON.createObjectNode();
        event.put("eventId", EventIds.documentEventId(job.tenantId(), job.documentId(), job.contentSha256()).toString());
        event.put("eventType", "document.text.extracted");
        event.put("version", 1);
        event.put("tenantId", job.tenantId().toString());
        event.put("occurredAt", at);
        event.put("sourceSystem", job.sourceSystem());
        event.put("naturalKey", Keys.naturalKey(job.sourceSystem(), job.sourceDocumentKey()));
        event.put("contentHash", job.contentSha256());
        event.put("extractedAt", at);
        event.set("payload", payload);
        return event;
    }
    static ObjectNode extractionFailed(ExtractionJobs.Job job, ExtractionFailure.Reason reason, String detail, String extractorVersion, Instant failedAt) {
        ObjectNode record = JSON.createObjectNode();
        record.put("tenantId", job.tenantId().toString());
        record.put("canonicalDocumentId", job.documentId().toString());
        record.put("objectStoreUri", "s3://" + job.objectBucket() + "/" + job.objectKey());
        record.put("contentSha256", job.contentSha256());
        record.put("failureReason", reason.value);
        record.put("attempts", job.attempts());
        record.put("failedAt", timestamp(failedAt));
        record.put("extractorVersion", extractorVersion);
        if (detail != null && !detail.isBlank()) {
            record.put("detail", detail.length() > 1024 ? detail.substring(0, 1024) : detail);
        }
        return record;
    }
}
