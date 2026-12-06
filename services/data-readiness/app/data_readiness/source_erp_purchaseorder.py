"""`erp.purchaseorder.updated` (group data-readiness-erp-purchaseorder, dead letters in dlt.data-readiness-erp-purchaseorder; task 6.13a).
Each line that names a supplier batch resolves, with its part number, to a Canonical_Component_Instance (a line without a batch carries
no instance identifier and is skipped). naturalKey: <sourceSystem>|<PO_NO>."""
from __future__ import annotations
from .resolver import ComponentInstanceRecord
from .source_handler import SourceTopic
from .source_payloads.erp_purchaseorder_updated import TOPIC, ErpPurchaseorderUpdatedPayload
GROUP = "data-readiness-erp-purchaseorder"
def check_key(envelope: dict, segments: list[str], payload: ErpPurchaseorderUpdatedPayload) -> str | None:
    if len(segments) != 2 or segments[0] != envelope["sourceSystem"] or segments[1] != payload.purchaseOrderNumber:
        return "natural-key-mismatch"
    return None
def apply(conn, resolver, tenant: str, source_system: str, payload: ErpPurchaseorderUpdatedPayload) -> None:
    for line in payload.lines:
        if line.supplierBatch is not None:
            resolver.resolve(conn, tenant, source_system, ComponentInstanceRecord(line.partNumber, line.supplierBatch))
SPEC = SourceTopic(TOPIC, GROUP, ErpPurchaseorderUpdatedPayload, check_key, apply)
