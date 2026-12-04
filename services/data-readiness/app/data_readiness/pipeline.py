"""Ingestion_Pipeline (task 6.7a, Requirement 2; decided by the user on 2026-12-03).
submit() runs inside the request's tenant transaction: it checks each record of a batch on its own (a bad record goes
to dead_letter_ingestion with its errors and the batch continues, Req 2.5), stores each new record unchanged with its
source system, tenant, and ingestion time (Req 2.1), and skips a record whose key and content were ingested before
(a duplicate, Req 2.6). normalize_one() then gives each stored raw record exactly one normalized_record outcome
(resolved, ambiguous, or rejected) and one data_lineage row (Req 2.2, 2.7): the same record key is one normalized
record whatever the number of submissions, and identical content changes nothing. Each raw record is processed in its
own transaction, so a retry of a crashed ingestion resumes at the first record without lineage, and the ingestion
counts always agree with the lineage rows. The record key is hashed with the tenant's identity key, so no source
record key is stored apart from the raw record itself."""
from __future__ import annotations
import hashlib
import hmac
import json
import uuid
from datetime import datetime, timezone
import psycopg
from psycopg.types.json import Jsonb
from autoreliance_events import canonical_json
from .identity_keys import IdentityKeys
from .ingest_schema import Batch, raw_bytes, validate_record
from .normalizer import NormalizationError, normalize
from .resolver import EntityResolver
SCHEMA = "data_readiness"
NORMALIZED_NAMESPACE = uuid.UUID("0d6f2b8e-4c1a-4f37-9a52-7e8b3c9d1f64")
OUTCOME_COLUMN = {"resolved": "accepted", "ambiguous": "ambiguous", "rejected": "rejected", "duplicate": "duplicate"}
def natural_key_hash(keys: IdentityKeys, tenant: str, entity_type: str, record_key: str) -> str:
    message = canonical_json(["source-record", entity_type, record_key]).encode("utf-8")
    return hmac.new(keys.key(tenant), message, hashlib.sha256).hexdigest()
def _lock_id(hex_hash: str) -> int:
    return int.from_bytes(bytes.fromhex(hex_hash[:16]), "big", signed=True)
def _stamp(moment: datetime | None) -> str | None:
    return None if moment is None else moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
_VIEW = ("SELECT id::text, source_type, source_system, status, received_at, completed_at, received, accepted, rejected, "
         f"ambiguous, duplicate FROM {SCHEMA}.ingestion")
def _view(row) -> dict:
    return {"ingestionId": row[0], "sourceType": row[1], "sourceSystem": row[2], "status": row[3], "receivedAt": _stamp(row[4]),
            "completedAt": _stamp(row[5]),
            "counts": {"received": row[6], "accepted": row[7], "rejected": row[8], "ambiguous": row[9], "duplicate": row[10]}}
_COUNTS = "sum(received)::int, sum(accepted)::int, sum(rejected)::int, sum(ambiguous)::int, sum(duplicate)::int"
def _report(row, generated_at: datetime) -> dict:
    return {"sourceSystem": row[0], "counts": {"received": row[1], "accepted": row[2], "rejected": row[3], "ambiguous": row[4],
                                                "duplicate": row[5]}, "generatedAt": _stamp(generated_at)}
def quality_reports(conn: psycopg.Connection, after: str | None, limit: int, now: datetime) -> tuple[list[dict], str | None]:
    """One page of data quality reports (Req 2.8), ordered by source system: the sums of the record counts of the
    tenant's ingestions per source system. Returns the reports and the position of the next page (None on the last)."""
    where, params = ("WHERE source_system COLLATE \"C\" > %s", [after]) if after is not None else ("", [])
    found = conn.execute(f"SELECT source_system, {_COUNTS} FROM {SCHEMA}.ingestion {where} GROUP BY source_system "
                         "ORDER BY source_system COLLATE \"C\" LIMIT %s", (*params, limit + 1)).fetchall()
    page = [_report(r, now) for r in found[:limit]]
    return page, (page[-1]["sourceSystem"] if len(found) > limit else None)
def quality_report(conn: psycopg.Connection, source_system: str, now: datetime) -> dict | None:
    row = conn.execute(f"SELECT source_system, {_COUNTS} FROM {SCHEMA}.ingestion WHERE source_system = %s GROUP BY source_system",
                       (source_system,)).fetchone()
    return None if row is None else _report(row, now)
def get_ingestion(conn: psycopg.Connection, ingestion_id: str) -> dict | None:
    """The contract's Ingestion of the connection's tenant (row-level security hides every other tenant's)."""
    row = conn.execute(_VIEW + " WHERE id = %s", (ingestion_id,)).fetchone()
    return None if row is None else _view(row)
# ------------------------------------------------------------------------------------------------ submission
def submit(conn: psycopg.Connection, keys: IdentityKeys, tenant: str, source_type: str, batch: Batch) -> tuple[dict, bool]:
    """Store a batch; return (the Ingestion, whether raw records await normalization)."""
    ingestion_id = str(uuid.uuid4())
    conn.execute(f"INSERT INTO {SCHEMA}.ingestion (id, tenant_id, source_type, source_system, received) VALUES (%s, %s, %s, %s, %s)",
                 (ingestion_id, tenant, source_type, batch.source_system, len(batch.records)))
    seen: dict[str, str] = {}  # record key hash -> content hash of the batch's latest record with that key
    rejected = duplicate = pending = 0
    for index, record in enumerate(batch.records):
        payload = raw_bytes(record)
        errors = validate_record(record)
        if errors:
            conn.execute(f"INSERT INTO {SCHEMA}.dead_letter_ingestion (id, tenant_id, source_system, payload_bytes, errors, ingestion_id, "
                         "record_index) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                         (str(uuid.uuid4()), tenant, batch.source_system, payload, Jsonb(errors), ingestion_id, index))
            rejected += 1
            continue
        content = hashlib.sha256(payload).hexdigest()
        nk = natural_key_hash(keys, tenant, record["entityType"], record["sourceRecordKey"])
        known = seen.get(nk)
        if known is None:
            row = conn.execute(f"SELECT content_hash FROM {SCHEMA}.normalized_record WHERE tenant_id = %s AND source_system = %s "
                               "AND natural_key_hash = %s", (tenant, batch.source_system, nk)).fetchone()
            known = row[0] if row else None
        seen[nk] = content
        if known == content:
            duplicate += 1
            continue
        conn.execute(f"INSERT INTO {SCHEMA}.raw_record (id, tenant_id, source_system, payload_bytes, ingestion_id, record_index, "
                     "content_hash) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                     (str(uuid.uuid4()), tenant, batch.source_system, payload, ingestion_id, index, content))
        pending += 1
    done = "status = 'completed', completed_at = now()," if pending == 0 else ""
    conn.execute(f"UPDATE {SCHEMA}.ingestion SET {done} rejected = %s, duplicate = %s WHERE id = %s", (rejected, duplicate, ingestion_id))
    return get_ingestion(conn, ingestion_id), pending > 0
# ------------------------------------------------------------------------------------------------ normalization
def pending_raw_ids(conn: psycopg.Connection, ingestion_id: str) -> list[str]:
    return [r[0] for r in conn.execute(
        f"SELECT r.id::text FROM {SCHEMA}.raw_record r WHERE r.ingestion_id = %s AND NOT EXISTS "
        f"(SELECT 1 FROM {SCHEMA}.data_lineage l WHERE l.tenant_id = r.tenant_id AND l.raw_record_id = r.id) "
        "ORDER BY r.record_index", (ingestion_id,)).fetchall()]
def start(conn: psycopg.Connection, ingestion_id: str) -> str | None:
    """Mark the ingestion processing; return its status before the call, or None when the tenant has no such ingestion."""
    row = conn.execute(f"SELECT status FROM {SCHEMA}.ingestion WHERE id = %s FOR UPDATE", (ingestion_id,)).fetchone()
    if row is None:
        return None
    if row[0] == "accepted":
        conn.execute(f"UPDATE {SCHEMA}.ingestion SET status = 'processing' WHERE id = %s", (ingestion_id,))
    return row[0]
def finish(conn: psycopg.Connection, ingestion_id: str) -> None:
    conn.execute(f"UPDATE {SCHEMA}.ingestion SET status = 'completed', completed_at = now() WHERE id = %s "
                 "AND status IN ('accepted', 'processing')", (ingestion_id,))
def fail(conn: psycopg.Connection, ingestion_id: str) -> None:
    conn.execute(f"UPDATE {SCHEMA}.ingestion SET status = 'failed', completed_at = now() WHERE id = %s "
                 "AND status IN ('accepted', 'processing')", (ingestion_id,))
def normalize_one(conn: psycopg.Connection, resolver: EntityResolver, keys: IdentityKeys, tenant: str, raw_id: str) -> str:
    """Normalize one stored raw record; return its outcome: resolved, ambiguous, rejected, duplicate, or skipped."""
    raw = conn.execute(f"SELECT ingestion_id::text, record_index, source_system, payload_bytes, content_hash FROM {SCHEMA}.raw_record "
                       "WHERE id = %s FOR UPDATE", (raw_id,)).fetchone()
    if raw is None or conn.execute(f"SELECT 1 FROM {SCHEMA}.data_lineage WHERE raw_record_id = %s", (raw_id,)).fetchone():
        return "skipped"
    ingestion_id, index, source_system, payload, content = raw
    record = json.loads(bytes(payload).decode("utf-8"))
    nk = natural_key_hash(keys, tenant, record["entityType"], record["sourceRecordKey"])
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (_lock_id(nk),))
    existing = conn.execute(f"SELECT id::text, content_hash FROM {SCHEMA}.normalized_record WHERE tenant_id = %s AND source_system = %s "
                            "AND natural_key_hash = %s FOR UPDATE", (tenant, source_system, nk)).fetchone()
    errors: list[dict] = []
    canonical_id, fields = None, {}
    if existing is not None and existing[1] == content:
        outcome, normalized_id = "duplicate", existing[0]
    else:
        try:
            normalized = normalize(record["entityType"], record["attributes"])
        except NormalizationError as e:
            outcome, errors = "rejected", e.errors
        else:
            result = resolver.resolve(conn, tenant, source_system, normalized.record)
            if result.status == "resolved":
                outcome, canonical_id, fields = "resolved", result.canonical_id, normalized.fields
            elif result.status == "ambiguous":
                outcome, fields = "ambiguous", normalized.fields
            else:
                outcome, errors = "rejected", [{"pointer": "/attributes", "message": result.reason}]
        normalized_id = str(uuid.uuid5(NORMALIZED_NAMESPACE, f"{tenant}|{source_system}|{nk}"))
        conn.execute(
            f"INSERT INTO {SCHEMA}.normalized_record (id, tenant_id, raw_record_id, source_system, entity_type, canonical_id, "
            "natural_key_hash, content_hash, outcome, fields) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (tenant_id, source_system, natural_key_hash) DO UPDATE SET raw_record_id = EXCLUDED.raw_record_id, "
            "canonical_id = EXCLUDED.canonical_id, content_hash = EXCLUDED.content_hash, outcome = EXCLUDED.outcome, "
            "fields = EXCLUDED.fields, updated_at = now()",
            (normalized_id, tenant, raw_id, source_system, record["entityType"], canonical_id, nk, content, outcome, Jsonb(fields)))
        if outcome == "rejected":
            conn.execute(f"INSERT INTO {SCHEMA}.dead_letter_ingestion (id, tenant_id, source_system, payload_bytes, errors, "
                         "ingestion_id, record_index) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                         (str(uuid.uuid4()), tenant, source_system, payload, Jsonb(errors), ingestion_id, index))
    conn.execute(f"INSERT INTO {SCHEMA}.data_lineage (tenant_id, raw_record_id, normalized_record_id, source_system) VALUES (%s, %s, %s, %s)",
                 (tenant, raw_id, normalized_id, source_system))
    conn.execute(f"UPDATE {SCHEMA}.ingestion SET {OUTCOME_COLUMN[outcome]} = {OUTCOME_COLUMN[outcome]} + 1 WHERE id = %s", (ingestion_id,))
    return outcome
def stuck_ingestions(conn: psycopg.Connection, limit: int, accepted_after: float, processing_after: float) -> list[tuple[str, str]]:
    """(tenant id, ingestion id) of the ingestions that made no progress: accepted and never picked up, or processing
    with a worker that stopped. Runs as the data_readiness_relay role, which sees these two columns of the open rows only."""
    return [(r[0], r[1]) for r in conn.execute(
        f"SELECT tenant_id::text, id::text FROM {SCHEMA}.ingestion WHERE (status = 'accepted' AND updated_at < now() - make_interval(secs => %s)) "
        "OR (status = 'processing' AND updated_at < now() - make_interval(secs => %s)) ORDER BY updated_at LIMIT %s",
        (accepted_after, processing_after, limit)).fetchall()]
def process(tenant_db, resolver: EntityResolver, keys: IdentityKeys, tenant: str, ingestion_id: str) -> str | None:
    """Normalize every pending raw record of an ingestion, one transaction per record; return the final status."""
    status = tenant_db.in_tenant_transaction(tenant, lambda conn: start(conn, ingestion_id))
    if status is None or status in ("completed", "failed"):
        return status
    for raw_id in tenant_db.in_tenant_transaction(tenant, lambda conn: pending_raw_ids(conn, ingestion_id)):
        tenant_db.in_tenant_transaction(tenant, lambda conn, raw_id=raw_id: normalize_one(conn, resolver, keys, tenant, raw_id))
    tenant_db.in_tenant_transaction(tenant, lambda conn: finish(conn, ingestion_id))
    return "completed"
