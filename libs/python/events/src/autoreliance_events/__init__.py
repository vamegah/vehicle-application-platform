"""Shared event envelope and schema-validation library (task 4.1).

Validation against the contract schemas bundled from contracts/asyncapi, RFC 8785 content hashing, naturalKey and
partition-key builders, the UUIDv5 eventId derivations, the source-record version comparator, and W3C trace-context
headers on Kafka record headers. Pure Python; the only runtime dependency is jsonschema.
"""
from .canonical import canonical_json, content_hash
from .ids import canonical_document_id, document_event_id, source_record_event_id
from .keys import decode_natural_key, natural_key, partition_key, partition_key_for
from .ordering import Decision, SourceRecordState, compare
from .trace import TraceContext, extract_trace, inject_trace
from .validation import EventValidationError, InboundResult, Status, validate_inbound, validate_outbound

__all__ = [
    "canonical_json", "content_hash", "canonical_document_id", "document_event_id", "source_record_event_id",
    "decode_natural_key", "natural_key", "partition_key", "partition_key_for", "Decision", "SourceRecordState",
    "compare", "TraceContext", "extract_trace", "inject_trace", "EventValidationError", "InboundResult", "Status",
    "validate_inbound", "validate_outbound",
]
