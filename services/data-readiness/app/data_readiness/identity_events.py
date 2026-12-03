"""Codec between a canonical entity and its vehicle.identity.resolved event (task 6.4, Requirement 1.10; decided by
the user on 2026-12-03). to_event builds and validates the event the Entity_Resolver writes through the outbox;
from_event validates a received event (bytes, str, or dict) and returns the canonical entity it describes, so that
from_event(to_event(e)) == e for every valid entity. The eventId is the UUIDv5 of tenantId|canonicalId|entityVersion,
so a redelivered version keeps its eventId. No raw source identifier is part of an entity or an event (Req 1.9)."""
from __future__ import annotations
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Union
from autoreliance_events import EventValidationError, Status, validate_inbound, validate_outbound
from autoreliance_events.validation import InboundResult
EVENT_TYPE = "vehicle.identity.resolved"
IDENTITY_EVENT_NAMESPACE = uuid.UUID("b7e2d9c4-1a5f-4e83-a6d0-2f9c8b7e6d51")
VEHICLE, COMPONENT, SOFTWARE, SNAPSHOT = "vehicle", "component-instance", "software-artifact", "configuration-snapshot"
@dataclass(frozen=True)
class VehicleAttributes:
    model_year: int
    trim: str
    plant: str
    build_date: date
@dataclass(frozen=True)
class ComponentInstanceAttributes:
    part_number: str
    supplier_batch: str
@dataclass(frozen=True)
class SoftwareArtifactAttributes:
    ecu: str
    firmware_version: str
    calibration_id: str
@dataclass(frozen=True)
class ConfigurationSnapshotAttributes:
    vehicle_canonical_id: str
    software_artifact_canonical_ids: tuple[str, ...]
    region: str
Attributes = Union[VehicleAttributes, ComponentInstanceAttributes, SoftwareArtifactAttributes, ConfigurationSnapshotAttributes]
ATTRIBUTE_TYPES = {VEHICLE: VehicleAttributes, COMPONENT: ComponentInstanceAttributes, SOFTWARE: SoftwareArtifactAttributes,
                   SNAPSHOT: ConfigurationSnapshotAttributes}
@dataclass(frozen=True)
class CanonicalEntity:
    canonical_id: str
    tenant_id: str
    entity_type: str
    entity_version: int
    attributes: Attributes
def event_id(tenant_id: str, canonical_id: str, entity_version: int) -> str:
    return str(uuid.uuid5(IDENTITY_EVENT_NAMESPACE, f"{tenant_id}|{canonical_id}|{entity_version}"))
def timestamp(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
def _attributes_json(entity_type: str, a: Attributes) -> dict:
    if not isinstance(a, ATTRIBUTE_TYPES.get(entity_type, ())):
        raise ValueError(f"{type(a).__name__} are not the attributes of a {entity_type}")
    if entity_type == VEHICLE:
        return {"modelYear": a.model_year, "trim": a.trim, "plant": a.plant, "buildDate": a.build_date.isoformat()}
    if entity_type == COMPONENT:
        return {"partNumber": a.part_number, "supplierBatch": a.supplier_batch}
    if entity_type == SOFTWARE:
        return {"ecu": a.ecu, "firmwareVersion": a.firmware_version, "calibrationId": a.calibration_id}
    return {"vehicleCanonicalId": a.vehicle_canonical_id, "softwareArtifactCanonicalIds": list(a.software_artifact_canonical_ids),
            "region": a.region}
def _attributes(entity_type: str, j: dict) -> Attributes:
    if entity_type == VEHICLE:
        return VehicleAttributes(j["modelYear"], j["trim"], j["plant"], date.fromisoformat(j["buildDate"]))
    if entity_type == COMPONENT:
        return ComponentInstanceAttributes(j["partNumber"], j["supplierBatch"])
    if entity_type == SOFTWARE:
        return SoftwareArtifactAttributes(j["ecu"], j["firmwareVersion"], j["calibrationId"])
    return ConfigurationSnapshotAttributes(str(uuid.UUID(j["vehicleCanonicalId"])),
                                           tuple(str(uuid.UUID(i)) for i in j["softwareArtifactCanonicalIds"]), j["region"])
def to_event(entity: CanonicalEntity, change: str, resolved_at: datetime) -> dict:
    """The validated vehicle.identity.resolved event of the entity (raises EventValidationError if it is not valid)."""
    tenant, canonical_id = str(uuid.UUID(entity.tenant_id)), str(uuid.UUID(entity.canonical_id))
    now = timestamp(resolved_at)
    return validate_outbound({
        "eventId": event_id(tenant, canonical_id, entity.entity_version),
        "eventType": EVENT_TYPE, "version": 1, "tenantId": tenant, "occurredAt": now,
        "payload": {"canonicalId": canonical_id, "entityType": entity.entity_type, "entityVersion": entity.entity_version,
                    "change": change, "resolvedAt": now, "attributes": _attributes_json(entity.entity_type, entity.attributes)},
    })
def from_event(raw) -> CanonicalEntity:
    """The canonical entity of a received event; raises EventValidationError for anything but a valid v1 event."""
    result = validate_inbound(raw)
    if result.status is not Status.VALID:
        raise EventValidationError(result)
    if result.event["eventType"] != EVENT_TYPE:
        raise EventValidationError(InboundResult(Status.INVALID, result.event, (f"$.eventType: not {EVENT_TYPE}",)))
    event, payload = result.event, result.event["payload"]
    return CanonicalEntity(str(uuid.UUID(payload["canonicalId"])), str(uuid.UUID(event["tenantId"])), payload["entityType"],
                           payload["entityVersion"], _attributes(payload["entityType"], payload["attributes"]))
