"""`erp.masterdata.changed` (group data-readiness-erp-masterdata, dead letters in dlt.data-readiness-erp-masterdata; task 6.13a).
A part or supplier master-data record carries no identifier that Phase 1 resolves: a part number alone is not a component instance
(that needs the supplier batch) and a supplier is not a canonical entity. A winning event therefore writes only its
source_record_state row. naturalKey: <sourceSystem>|part|<MATERIAL_NO>|<PLANT_CD> or <sourceSystem>|supplier|<VENDOR_NO>|<COMPANY_CD>."""
from __future__ import annotations
from .source_handler import SourceTopic
from .source_payloads.erp_masterdata_changed import TOPIC, ErpMasterdataChangedPayload
GROUP = "data-readiness-erp-masterdata"
def check_key(envelope: dict, segments: list[str], payload: ErpMasterdataChangedPayload) -> str | None:
    identifier = payload.partNumber if payload.masterDataType == "part" else payload.supplierCode
    if len(segments) != 4 or segments[0] != envelope["sourceSystem"] or segments[1] != payload.masterDataType or segments[2] != identifier:
        return "natural-key-mismatch"
    return None
def apply(conn, resolver, tenant: str, source_system: str, payload: ErpMasterdataChangedPayload) -> None:
    return None
SPEC = SourceTopic(TOPIC, GROUP, ErpMasterdataChangedPayload, check_key, apply)
