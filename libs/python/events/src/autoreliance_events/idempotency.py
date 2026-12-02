"""Reusable check of Property 24 (design "Correctness Properties", Req 17.2; the Java IdempotencyHarness): for any event
already processed by a consumer (same eventId and tenantId), redelivering it produces no additional state change and no
additional published event. Each component runs it over its own consumer and handler with a snapshot function that
reads the state the handler changes plus its outbox and inbox rows.

check() hands the deliveries to InboxConsumer.process in order. The first delivery of an (eventId, tenantId) must be
PROCESSED; every later one must be DUPLICATE and leave the snapshot unchanged (read before and after it). A violation
raises AssertionError naming the delivery. Deliveries must be valid events of authorized tenants.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Callable

from .inbox import InboxConsumer, Kind, Outcome


@dataclass(frozen=True)
class Report:
    outcomes: tuple[Outcome, ...]
    first_deliveries: int
    redeliveries: int


def identity(message) -> str:
    """tenantId|eventId of a delivery, from its envelope."""
    envelope = json.loads(message.value())
    return f"{envelope.get('tenantId', '')}|{envelope.get('eventId', '')}"


def check(consumer: InboxConsumer, deliveries, snapshot: Callable[[], object]) -> Report:
    seen: dict[str, int] = {}
    outcomes: list[Outcome] = []
    redeliveries = 0
    for i, m in enumerate(deliveries):
        key = identity(m)
        if key not in seen:
            o = consumer.process(m)
            if o.kind is not Kind.PROCESSED:
                raise AssertionError(f"delivery {i} is the first of {key} and was {o.kind.name}, not PROCESSED")
            seen[key] = i
            outcomes.append(o)
            continue
        redeliveries += 1
        before = snapshot()
        o = consumer.process(m)
        after = snapshot()
        if o.kind is not Kind.DUPLICATE:
            raise AssertionError(f"delivery {i} redelivers {key} (first at {seen[key]}) and was {o.kind.name}, not DUPLICATE")
        if before != after:
            raise AssertionError(f"delivery {i} redelivers {key} and changed the state:\n  before: {before}\n  after:  {after}")
        outcomes.append(o)
    return Report(tuple(outcomes), len(seen), redeliveries)
