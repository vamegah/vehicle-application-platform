"""Transactional outbox writer and relay, Python (task 4.2). Install with the `outbox` extra (psycopg, confluent-kafka).

write() inserts the validated event into the context's outbox on the caller's psycopg connection, inside the
caller's transaction, so the state change and its event commit together or not at all (Req 17.7). The caller's
transaction must carry app.tenant_id equal to the event's tenant (the tenant policy rejects any other row).

OutboxRelay.publish_pending() locks a batch of unpublished rows (FOR UPDATE SKIP LOCKED), sends each with its stored
topic, partition key, and headers through an idempotent producer, waits for every acknowledgement, and only then
sets published_at and commits. A crash before that commit leaves the rows pending, so they are sent again: delivery
is at least once and consumers deduplicate on eventId (task 4.3). The relay connects as the context's relay role
(<schema>_relay). Scheduling (the Celery task of data-readiness, task 6.1) is the caller's.
"""
from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass
from typing import Callable

import psycopg

from .keys import partition_key_for
from .trace import TRACEPARENT, TRACESTATE, TraceContext, valid_traceparent
from .validation import validate_outbound

_SCHEMA = re.compile(r"^[a-z][a-z_]*$")


def _schema(name: str) -> str:
    if not _SCHEMA.match(name):
        raise ValueError(f"not a context schema name: {name!r}")
    return name


def write(connection: psycopg.Connection, schema: str, event: dict, trace: TraceContext | None = None) -> str:
    """Validate the event and insert its outbox row; return the eventId (the row id)."""
    validate_outbound(event)
    key = partition_key_for(event)
    headers: dict[str, str] = {}
    if trace is not None:
        if not valid_traceparent(trace.traceparent):
            raise ValueError("invalid traceparent")
        headers[TRACEPARENT] = trace.traceparent
        if trace.tracestate:
            headers[TRACESTATE] = trace.tracestate
    event_id = str(uuid.UUID(event["eventId"]))
    connection.execute(
        f"INSERT INTO {_schema(schema)}.outbox (id, tenant_id, aggregate_id, event_type, topic, partition_key, headers, payload) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)",
        (event_id, event["tenantId"], key.split(":", 1)[1], event["eventType"], event["eventType"], key,
         json.dumps(headers), json.dumps(event, ensure_ascii=False)),
    )
    return event_id


def producer_config(bootstrap_servers: str, client_id: str) -> dict:
    """confluent-kafka producer settings of the relay: idempotent, acks from all in-sync replicas."""
    return {"bootstrap.servers": bootstrap_servers, "client.id": client_id, "acks": "all", "enable.idempotence": True,
            "max.in.flight.requests.per.connection": 5}


@dataclass(frozen=True)
class Result:
    published: int
    failed: int


class OutboxRelay:
    def __init__(self, connect: Callable[[], psycopg.Connection], schema: str, producer, batch_size: int = 100,
                 send_timeout: float = 30.0, after_send: Callable[[list[str]], None] | None = None):
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        self._connect, self._schema, self._producer = connect, _schema(schema), producer
        self._batch, self._timeout, self._after_send = batch_size, send_timeout, after_send or (lambda ids: None)

    def publish_pending(self) -> Result:
        with self._connect() as conn:
            with conn.transaction():
                rows = conn.execute(
                    f"SELECT id::text, topic, partition_key, headers::text, payload::text FROM {self._schema}.outbox "
                    "WHERE published_at IS NULL ORDER BY created_at, id LIMIT %s FOR UPDATE SKIP LOCKED",
                    (self._batch,)).fetchall()
                if not rows:
                    return Result(0, 0)
                outcome: dict[str, str | None] = {}
                for row_id, topic, key, headers, payload in rows:
                    header_list = [(k, v.encode("ascii")) for k, v in json.loads(headers).items()]

                    def delivered(err, _msg, row_id=row_id):
                        outcome[row_id] = None if err is None else str(err)

                    self._producer.produce(topic, value=payload.encode("utf-8"), key=key.encode("utf-8"),
                                           headers=header_list, on_delivery=delivered)
                    self._producer.poll(0)
                remaining = self._producer.flush(self._timeout)
                published = [r[0] for r in rows if r[0] in outcome and outcome[r[0]] is None]
                failed = {r[0]: outcome.get(r[0]) or "no acknowledgement before the send timeout" for r in rows if r[0] not in published}
                if remaining and not failed:
                    failed = {"?": f"{remaining} messages still in flight"}
                self._after_send(published)
                if published:
                    conn.execute(f"UPDATE {self._schema}.outbox SET published_at = now() WHERE id = ANY(%s::uuid[])", (published,))
                for row_id, error in failed.items():
                    if row_id != "?":
                        conn.execute(f"UPDATE {self._schema}.outbox SET attempts = attempts + 1, last_error = %s WHERE id = %s",
                                     (error[:1000], row_id))
                return Result(len(published), len(failed))
