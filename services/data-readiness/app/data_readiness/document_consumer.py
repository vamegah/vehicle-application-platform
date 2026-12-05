"""Handler of `document.text.extracted` for the inbox consumer (task 6.12a; Req 1.5, 2.4, 2.10, 3.16, 3.17, 17.1).
Group `data-readiness-document`, dead-letter topic `dlt.data-readiness-document`. The inbox library opens the transaction,
binds the tenant, records the event id, and runs this handler; everything written here commits or rolls back with it.
Order of work, each step before any later one:
1. The tenant's layout (refused tenant: dead letter, audit). A `dedicated` layout while the tenant's document_extraction
   rows reference shared buckets is refused (audit, no fallback).
2. The raw `objectStoreUri` and the `textUri` are checked against the layout (bucket, `<tenantId>/<role>/documents/` key
   prefix) before any request. A mismatch is dead-lettered at once as tenant-mismatch, with an audit event. The raw object
   is never requested.
3. A second event for the same (tenant, canonicalDocumentId, contentSha256) returns here: no store read, no new state.
4. The text: `extractedText`, or the object at `textUri` through the read-only adapter. Its SHA-256 and size must equal
   `textSha256` and `textSizeBytes`, else the event is dead-lettered at once.
5. The document_extraction row (the text for an inline event, only the text URI for a stored one), then each labelled block
   through normalize() and the Entity_Resolver. A rejected or ambiguous block does not fail the event.
Store failures are retried by the library and then dead-lettered: access denied (`storage-access-denied`, with an audit
event), store unavailable (`storage-unavailable`), text object missing (`text-object-missing`)."""
from __future__ import annotations
import hashlib
import uuid
import psycopg
from autoreliance_events.inbox import FailureKind, HandlerFailure, InboundEvent, Settings
from .document_text import extract_blocks
from .normalizer import NormalizationError, normalize
from .resolver import EntityResolver
from .storage import (DEDICATED, LayoutRefused, LayoutResolver, ObjectMissing, StorageAccessDenied, StorageProvider, StorageRefused,
                      StorageUnavailable)
SCHEMA = "data_readiness"
GROUP = "data-readiness-document"
TOPIC = "document.text.extracted"
SOURCE_CONTEXT = "data-readiness"
def inbox_settings(**overrides) -> Settings:
    return Settings(schema=SCHEMA, consumer_group=GROUP, source_context=SOURCE_CONTEXT, topics=frozenset({TOPIC}), **overrides)
def _tenant_mismatch(reason: str, **details) -> HandlerFailure:
    return HandlerFailure(reason, FailureKind.TENANT_MISMATCH, retry=False, audit_action="storage.tenant-mismatch", details=details)
class DocumentTextHandler:
    def __init__(self, layouts: LayoutResolver, provider: StorageProvider, resolver: EntityResolver):
        self._layouts, self._provider, self._resolver = layouts, provider, resolver
    def __call__(self, conn: psycopg.Connection, event: InboundEvent) -> None:
        tenant, payload = event.tenant_id, event.envelope["payload"]
        layout = self._layout(conn, tenant)
        for field, check in (("objectStoreUri", layout.check_raw_identifier), ("textUri", layout.check_text_uri)):
            if field in payload:
                try:
                    check(payload[field])
                except StorageRefused as refused:
                    raise _tenant_mismatch(refused.reason, field=field) from None
        if conn.execute(f"SELECT 1 FROM {SCHEMA}.document_extraction WHERE tenant_id = %s AND canonical_document_id = %s "
                        "AND content_sha256 = %s", (tenant, payload["canonicalDocumentId"], payload["contentSha256"])).fetchone():
            return
        text_bytes = self._text_bytes(tenant, payload)
        if hashlib.sha256(text_bytes).hexdigest() != payload["textSha256"]:
            raise HandlerFailure("text-sha256-mismatch", retry=False)
        if len(text_bytes) != payload["textSizeBytes"]:
            raise HandlerFailure("text-size-mismatch", retry=False)
        conn.execute(
            f"INSERT INTO {SCHEMA}.document_extraction (id, tenant_id, canonical_document_id, object_store_uri, content_sha256, "
            "extracted_text, text_uri, text_sha256, source_event_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (tenant_id, canonical_document_id, content_sha256) DO NOTHING",
            (str(uuid.uuid4()), tenant, payload["canonicalDocumentId"], payload["objectStoreUri"], payload["contentSha256"],
             payload.get("extractedText"), payload.get("textUri"), payload["textSha256"], event.event_id))
        self._canonical_layer(conn, tenant, event.envelope["sourceSystem"], text_bytes.decode("utf-8"))
    def _layout(self, conn: psycopg.Connection, tenant: str):
        try:
            layout = self._layouts.layout(tenant)
        except LayoutRefused as refused:
            raise HandlerFailure(refused.reason, FailureKind.TENANT_MISMATCH, retry=False,
                                 audit_action="storage.layout-refused", details={"layout": "unavailable"}) from None
        if layout.layout == DEDICATED and conn.execute(
                f"SELECT 1 FROM {SCHEMA}.document_extraction WHERE NOT starts_with(object_store_uri, %s) LIMIT 1",
                (f"s3://{layout.raw_bucket}/",)).fetchone():
            raise HandlerFailure("layout-change-with-stored-objects", FailureKind.TENANT_MISMATCH, retry=False,
                                 audit_action="storage.layout-refused", details={"layout": DEDICATED, "version": str(layout.version)})
        return layout
    def _text_bytes(self, tenant: str, payload: dict) -> bytes:
        if "extractedText" in payload:
            return payload["extractedText"].encode("utf-8")
        try:
            return self._provider.get_object(tenant, payload["textUri"], payload["textSizeBytes"])
        except StorageAccessDenied:
            raise HandlerFailure("storage-access-denied", audit_action="storage.access-denied") from None
        except StorageUnavailable:
            raise HandlerFailure("storage-unavailable") from None
        except ObjectMissing:
            raise HandlerFailure("text-object-missing", FailureKind.UNKNOWN_REFERENCE) from None
    def _canonical_layer(self, conn: psycopg.Connection, tenant: str, source_system: str, text: str) -> None:
        for block in extract_blocks(text):
            try:
                normalized = normalize(block.entity_type, block.attributes)
            except NormalizationError:
                continue
            self._resolver.resolve(conn, tenant, source_system, normalized.record)
