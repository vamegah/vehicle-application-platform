"""Ordering of versions of one source record (design "Source key strategy", ADR-016).

For an incoming event e and the stored state s of (tenantId, topic, naturalKey):
  1. equal contentHash: no-op;
  2. both carry sourceRecordVersion and the versions differ: the higher version wins;
  3. otherwise the later extractedAt wins (compared as instants);
  4. otherwise (equal extractedAt) the larger contentHash wins, compared as lowercase hex strings.
Mixed presence of sourceRecordVersion is a connector defect: rule 3 applies and the metric source_version_mixed is
reported. Equal versions with different content report source_version_conflict.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

APPLY, IGNORE, NO_OP = "APPLY", "IGNORE", "NO_OP"
MIXED = "source_version_mixed"
CONFLICT = "source_version_conflict"


@dataclass(frozen=True)
class SourceRecordState:
    source_record_version: int | None
    extracted_at: str
    content_hash: str

    @classmethod
    def from_dict(cls, d: dict) -> "SourceRecordState":
        return cls(d.get("sourceRecordVersion"), d["extractedAt"], d["contentHash"])


@dataclass(frozen=True)
class Decision:
    outcome: str  # APPLY, IGNORE, or NO_OP
    metrics: tuple[str, ...] = ()


def _instant(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"extractedAt {value!r} has no offset")
    return parsed


def compare(incoming: SourceRecordState, stored: SourceRecordState | None) -> Decision:
    if stored is None:
        return Decision(APPLY)
    if incoming.content_hash == stored.content_hash:
        return Decision(NO_OP)
    metrics: list[str] = []
    a, b = incoming.source_record_version, stored.source_record_version
    if a is not None and b is not None:
        if a != b:
            return Decision(APPLY if a > b else IGNORE)
        metrics.append(CONFLICT)
    elif (a is None) != (b is None):
        metrics.append(MIXED)
    ta, tb = _instant(incoming.extracted_at), _instant(stored.extracted_at)
    if ta != tb:
        return Decision(APPLY if ta > tb else IGNORE, tuple(metrics))
    return Decision(APPLY if incoming.content_hash > stored.content_hash else IGNORE, tuple(metrics))
