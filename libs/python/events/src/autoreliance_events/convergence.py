"""Reusable check of Property 25 (design "Correctness Properties", Req 17.3, 17.6; the Java ConvergenceHarness): for any
stream of events replayed in any permutation with any duplicates, the consumer's final state equals the state produced
by delivering the events exactly once in occurrence order. Each component runs it over its own handler.

check() replays the occurrence-ordered event set once on a fresh consumer group, then each stream on its own fresh
group (<prefix>-0, -1, ...), so runs share no inbox or handler state and nothing is reset in between. Every record must
come back PROCESSED or DUPLICATE. The final snapshot of every stream run must equal the in-order one; a difference
raises AssertionError naming the stream. The snapshot reads one group's state and must not contain the group name.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Callable

from .idempotency import identity
from .inbox import InboxConsumer, Kind

_GROUP = re.compile(r"^[a-z0-9][a-z0-9.-]*$")


@dataclass(frozen=True)
class Report:
    in_order_state: object
    streams: int
    records: int


def _replay(consumer: InboxConsumer, records, what: str) -> None:
    for i, m in enumerate(records):
        o = consumer.process(m)
        if o.kind not in (Kind.PROCESSED, Kind.DUPLICATE):
            raise AssertionError(f"{what}: record {i} was {o.kind.name} {o.failure_kind.value if o.failure_kind else ''}".rstrip())


def check(group_prefix: str, consumer_for_group: Callable[[str], InboxConsumer], in_order, streams,
          snapshot: Callable[[str], object]) -> Report:
    if not _GROUP.match(group_prefix or ""):
        raise ValueError(f"not a consumer group prefix: {group_prefix!r}")
    identities = [identity(m) for m in in_order]
    if len(set(identities)) != len(identities):
        raise ValueError("the occurrence-ordered set holds an event twice")
    in_order_group = f"{group_prefix}-in-order"
    _replay(consumer_for_group(in_order_group), in_order, "the in-order replay")
    expected = snapshot(in_order_group)
    records = len(in_order)
    for i, stream in enumerate(streams):
        if {identity(m) for m in stream} != set(identities):
            raise ValueError(f"stream {i} does not deliver exactly the event set")
        group = f"{group_prefix}-{i}"
        _replay(consumer_for_group(group), stream, f"stream {i}")
        actual = snapshot(group)
        if actual != expected:
            raise AssertionError(f"stream {i} ({', '.join(identity(m) for m in stream)}) did not converge:\n"
                                 f"  in order: {expected}\n  stream:   {actual}")
        records += len(stream)
    return Report(expected, len(streams), records)
