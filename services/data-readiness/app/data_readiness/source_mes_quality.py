"""`mes.quality.inspection.recorded` (group data-readiness-mes-quality, dead letters in dlt.data-readiness-mes-quality; task 6.13a).
An inspection's only resolvable identifier is its VIN, which is looked up against the existing Canonical_Vehicle (never created). An
inspection without a VIN, or with an unknown one, still applies. naturalKey: <sourceSystem>|<PLANT_CD>|<INSPECTION_ID>; the plant is not
in the payload, so only the inspection id is compared."""
from __future__ import annotations
from .source_handler import SourceTopic
from .source_payloads.mes_quality_inspection_recorded import TOPIC, MesQualityInspectionRecordedPayload
GROUP = "data-readiness-mes-quality"
def check_key(envelope: dict, segments: list[str], payload: MesQualityInspectionRecordedPayload) -> str | None:
    if len(segments) != 3 or segments[0] != envelope["sourceSystem"] or segments[2] != payload.inspectionId:
        return "natural-key-mismatch"
    return None
def apply(conn, resolver, tenant: str, source_system: str, payload: MesQualityInspectionRecordedPayload) -> None:
    if payload.vin is not None:
        resolver.lookup_vehicle(conn, tenant, source_system, payload.vin)
SPEC = SourceTopic(TOPIC, GROUP, MesQualityInspectionRecordedPayload, check_key, apply)
