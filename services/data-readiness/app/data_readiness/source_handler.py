"""The common skeleton of the four ERP and MES handlers (task 6.13a). It parses no payload: each topic's module (source_erp_masterdata,
source_erp_purchaseorder, source_mes_workorder, source_mes_quality) supplies its own typed model, its naturalKey check, and its apply
step, and the typed models share no code (design "Source key strategy"). For one event, in this order:
1. The payload is parsed with the topic's own generated model (a failure is dead-lettered at once, `payload-invalid`).
2. The naturalKey must agree with the payload (`natural-key-mismatch`) and the envelope contentHash must be the SHA-256 of the RFC 8785
   payload (`content-hash-mismatch`); both are dead-lettered at once, as schema-invalid.
3. The record is ordered against its stored state (source_state.decide). NO_OP and IGNORE end here: no state, no event. ADVANCE (the
   same content at a later position) moves the stored position and ends here too: no canonical change, no event.
4. A winning event is applied by the topic's module, in the same transaction as the inbox row and the state write."""
from __future__ import annotations
from dataclasses import dataclass
from typing import Callable
import psycopg
from autoreliance_events import content_hash, decode_natural_key
from autoreliance_events.inbox import FailureKind, HandlerFailure, InboundEvent, Settings
from pydantic import BaseModel, ValidationError
from . import source_state
from .resolver import EntityResolver
SCHEMA = "data_readiness"
SOURCE_CONTEXT = "data-readiness"
@dataclass(frozen=True)
class SourceTopic:
    topic: str
    group: str
    model: type[BaseModel]
    # (envelope, decoded naturalKey segments, typed payload) -> the reason it is wrong, or None
    check_key: Callable[[dict, list[str], BaseModel], str | None]
    # (connection, resolver, tenant, sourceSystem, typed payload): the identifiers the winning record carries
    apply: Callable[[psycopg.Connection, EntityResolver, str, str, BaseModel], None]
    def inbox_settings(self, **overrides) -> Settings:
        return Settings(schema=SCHEMA, consumer_group=self.group, source_context=SOURCE_CONTEXT, topics=frozenset({self.topic}), **overrides)
def _no_metrics(name: str, topic: str) -> None:
    return None
class SourceHandler:
    def __init__(self, spec: SourceTopic, resolver: EntityResolver, metrics: source_state.Metrics = _no_metrics):
        self.spec, self._resolver, self._metrics = spec, resolver, metrics
    def __call__(self, conn: psycopg.Connection, event: InboundEvent) -> None:
        envelope, spec = event.envelope, self.spec
        try:
            payload = spec.model.model_validate(envelope["payload"])
        except ValidationError:
            raise HandlerFailure("payload-invalid", FailureKind.SCHEMA_INVALID, retry=False) from None
        if spec.check_key(envelope, decode_natural_key(envelope["naturalKey"]), payload) is not None:
            raise HandlerFailure("natural-key-mismatch", FailureKind.SCHEMA_INVALID, retry=False)
        if content_hash(envelope["payload"]) != envelope["contentHash"]:
            raise HandlerFailure("content-hash-mismatch", FailureKind.SCHEMA_INVALID, retry=False)
        if source_state.decide(conn, event.tenant_id, spec.topic, envelope, self._metrics).outcome != "APPLY":
            return
        spec.apply(conn, self._resolver, event.tenant_id, envelope["sourceSystem"], payload)
