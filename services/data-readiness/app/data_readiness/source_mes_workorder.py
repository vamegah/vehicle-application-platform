"""`mes.workorder.reported` (group data-readiness-mes-workorder, dead letters in dlt.data-readiness-mes-workorder; task 6.13a).
Each installed-software triple (ECU, firmware version, calibration ID) resolves to a Canonical_Software_Artifact. The VIN is looked up
against the existing Canonical_Vehicle and never creates one: a work order has no model year, trim, or build date. An unknown VIN is a
resolution issue and the event still applies. naturalKey: <sourceSystem>|<PLANT_CD>|<WO_NO>."""
from __future__ import annotations
from .resolver import SoftwareArtifactRecord
from .source_handler import SourceTopic
from .source_payloads.mes_workorder_reported import TOPIC, MesWorkorderReportedPayload
GROUP = "data-readiness-mes-workorder"
def check_key(envelope: dict, segments: list[str], payload: MesWorkorderReportedPayload) -> str | None:
    if (len(segments) != 3 or segments[0] != envelope["sourceSystem"] or segments[1] != payload.plant
            or segments[2] != payload.workOrderNumber):
        return "natural-key-mismatch"
    return None
def apply(conn, resolver, tenant: str, source_system: str, payload: MesWorkorderReportedPayload) -> None:
    resolver.lookup_vehicle(conn, tenant, source_system, payload.vin)
    for item in payload.installedSoftware or ():
        resolver.resolve(conn, tenant, source_system, SoftwareArtifactRecord(item.ecu, item.firmwareVersion, item.calibrationId))
SPEC = SourceTopic(TOPIC, GROUP, MesWorkorderReportedPayload, check_key, apply)
