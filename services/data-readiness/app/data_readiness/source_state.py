"""Stored state of the source records of the four ERP and MES topics (task 6.13a; design "Source key strategy", ADR-016).
`source_record_state` holds, per (tenantId, topic, naturalKey), the winning (sourceRecordVersion?, extractedAt, contentHash). An
event is compared with it by autoreliance_events.ordering.compare: the higher sourceRecordVersion when both carry one, otherwise
the later extractedAt, ties by the larger contentHash. An equal contentHash changes nothing in the canonical layer, but a later
position advances the stored one (ADVANCE, ADR-016 amendment of 2026-12-05), so the stored state is the maximum of every delivered
event and a revert delivered out of order still ends on the latest content. Only a winning event is applied; the state of a winning
or advancing event is written in the caller's transaction, after a transaction advisory lock on the record, so two events of one record never
interleave and the final state does not depend on the arrival order. The metrics the comparison reports (source_version_mixed,
source_version_conflict) go to the `metrics(name, topic)` callable and the log."""
from __future__ import annotations
import hashlib
import logging
from typing import Callable
import psycopg
from autoreliance_events import Decision, SourceRecordState, compare
LOG = logging.getLogger(__name__)
SCHEMA = "data_readiness"
Metrics = Callable[[str, str], None]
def _lock_id(tenant: str, topic: str, natural_key: str) -> int:
    digest = hashlib.sha256(f"source-record|{tenant}|{topic}|{natural_key}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)
def stored_state(conn: psycopg.Connection, tenant: str, topic: str, natural_key: str) -> SourceRecordState | None:
    row = conn.execute(f"SELECT source_record_version, extracted_at, content_hash FROM {SCHEMA}.source_record_state "
                       "WHERE tenant_id = %s AND topic = %s AND natural_key = %s", (tenant, topic, natural_key)).fetchone()
    return None if row is None else SourceRecordState(row[0], row[1].isoformat(), row[2])
def decide(conn: psycopg.Connection, tenant: str, topic: str, envelope: dict, metrics: Metrics) -> Decision:
    """Compare the envelope with the stored state and store it when it wins (APPLY) or advances the position of the same content
    (ADVANCE). Returns the decision (APPLY, ADVANCE, IGNORE, or NO_OP); only APPLY is applied to the canonical layer."""
    natural_key = envelope["naturalKey"]
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (_lock_id(tenant, topic, natural_key),))
    incoming = SourceRecordState.from_dict(envelope)
    decision = compare(incoming, stored_state(conn, tenant, topic, natural_key))
    for name in decision.metrics:
        LOG.warning("%s: topic %s, record %s, event %s", name, topic, natural_key, envelope.get("eventId"))
        metrics(name, topic)
    if decision.outcome in ("APPLY", "ADVANCE"):
        conn.execute(
            f"INSERT INTO {SCHEMA}.source_record_state (tenant_id, topic, natural_key, source_record_version, extracted_at, content_hash) "
            "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (tenant_id, topic, natural_key) DO UPDATE SET "
            "source_record_version = EXCLUDED.source_record_version, extracted_at = EXCLUDED.extracted_at, "
            "content_hash = EXCLUDED.content_hash, updated_at = now()",
            (tenant, topic, natural_key, incoming.source_record_version, incoming.extracted_at, incoming.content_hash))
    return decision
