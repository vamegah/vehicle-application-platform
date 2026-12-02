"""Deterministic UUIDv5 identifiers of the document and ERP/MES topics (x-event-id and x-canonical-document-id)."""
from __future__ import annotations

import uuid

from .catalog import find

DOCUMENT_EVENT_NAMESPACE = uuid.UUID("8f3fe46b-2e15-4f9a-9edc-92db17782478")
SOURCE_RECORD_EVENT_NAMESPACE = uuid.UUID("5aebf2d8-b259-40a3-a845-8395f935e626")
CANONICAL_DOCUMENT_NAMESPACE = uuid.UUID("6a989323-5593-4151-a580-cea41ce243ab")


def _uuid(value: str) -> str:
    return str(uuid.UUID(value))


def _hex64(value: str) -> str:
    if len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError("expected 64 lowercase hex characters")
    return value


def document_event_id(tenant_id: str, canonical_document_id: str, content_sha256: str) -> str:
    """eventId of document.text.extracted: UUIDv5 of tenantId|canonicalDocumentId|contentSha256."""
    name = f"{_uuid(tenant_id)}|{_uuid(canonical_document_id)}|{_hex64(content_sha256)}"
    return str(uuid.uuid5(DOCUMENT_EVENT_NAMESPACE, name))


def source_record_event_id(tenant_id: str, event_type: str, natural_key: str, content_hash: str, extracted_at: str) -> str:
    """eventId of the four ERP and MES topics: UUIDv5 of tenantId|eventType|naturalKey|contentHash|extractedAt."""
    definition = find(event_type, 1)
    if definition is None or definition.event_id_rule is None or "naturalKey" not in definition.event_id_rule.name_template:
        raise ValueError(f"{event_type} is not an ERP or MES source topic")
    if not natural_key or not extracted_at:
        raise ValueError("naturalKey and extractedAt are required")
    name = f"{_uuid(tenant_id)}|{event_type}|{natural_key}|{_hex64(content_hash)}|{extracted_at}"
    return str(uuid.uuid5(SOURCE_RECORD_EVENT_NAMESPACE, name))


def canonical_document_id(tenant_id: str, source_system: str, source_doc_key: str) -> str:
    """canonicalDocumentId assigned at discovery: UUIDv5 of tenantId|sourceSystem|sourceDocKey."""
    if not source_system or not source_doc_key:
        raise ValueError("sourceSystem and sourceDocKey are required")
    return str(uuid.uuid5(CANONICAL_DOCUMENT_NAMESPACE, f"{_uuid(tenant_id)}|{source_system}|{source_doc_key}"))
