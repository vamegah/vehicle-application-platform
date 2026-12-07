"""Ordering of versions of one source record (design "Source key strategy", ADR-016).

For an incoming event e and the stored state s of (tenantId, topic, naturalKey):
  1. equal contentHash: no change to the canonical layer; when e's position (rules 2 and 3) is later than s's, the stored position
     advances to e's (ADVANCE), otherwise nothing changes (NO_OP). Advancing keeps the stored state the maximum of every delivered
     event, so the final state is the same in any delivery order, including a revert to earlier content (ADR-016 amendment of
     2026-12-05);
  2. both carry sourceRecordVersion and the versions differ: the higher version wins;
  3. otherwise the later extractedAt wins (compared as instants);
  4. otherwise (equal extractedAt) the larger contentHash wins, compared as lowercase hex strings.
Mixed presence of sourceRecordVersion is a connector defect: rule 3 applies and the metric source_version_mixed is
reported. Equal versions with different content report source_version_conflict.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

APPLY, ADVANCE, IGNORE, NO_OP = "APPLY", "ADVANCE", "IGNORE", "NO_OP"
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
    outcome: str  # APPLY, ADVANCE, IGNORE, or NO_OP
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
        return _same_content(incoming, stored)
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
def _same_content(incoming: SourceRecordState, stored: SourceRecordState) -> Decision:
    """Rule 1: the same content again. Its position (the version when both carry one, otherwise extractedAt) advances the stored one
    when it is later; equal versions with equal content are no conflict."""
    a, b = incoming.source_record_version, stored.source_record_version
    metrics = (MIXED,) if (a is None) != (b is None) else ()
    if a is not None and b is not None and a != b:
        return Decision(ADVANCE if a > b else NO_OP)
    ta, tb = _instant(incoming.extracted_at), _instant(stored.extracted_at)
    return Decision(ADVANCE if ta > tb else NO_OP, metrics if ta > tb else ())
