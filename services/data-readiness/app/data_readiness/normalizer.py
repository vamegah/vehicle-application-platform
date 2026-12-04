"""Normalization of a source record to the canonical schema (task 6.7a; decided by the user on 2026-12-03). The source
attribute names are the canonical camelCase names; there are no per-source mapping tables in Phase 1 (the ERP and MES
consumers translate their events themselves, tasks 6.12 and 6.13). Attribute names by entity type:
  vehicle                 vin, modelYear, trim, plant, buildDate
  component-instance      partNumber, supplierBatch
  software-artifact       ecu, firmwareVersion, calibrationId
  configuration-snapshot  vehicle.vin, vehicle.modelYear, vehicle.trim, vehicle.plant, vehicle.buildDate,
                          software.<n>.ecu, software.<n>.firmwareVersion, software.<n>.calibrationId (n = 0, 1, ...
                          without gaps), and region (the contract's attribute map is flat, so indexed names stand in
                          for the software list)
A model year given as a string of digits becomes an integer; every other value is passed on as submitted, and the
Entity_Resolver rejects a missing or malformed one with its stored reason (Req 1.7). An attribute name that is not in
the list is an error (it is never ignored). The result also holds `fields`, the canonical values stored with the
normalized record: every mapped attribute except the VIN, which is a raw identifier (Req 1.9).
denormalize() is the inverse (task 6.8, Requirement 2.9): it returns the source attributes of a Normalized result, from
the resolver record that normalize() builds (which still holds the VIN; the stored `fields` do not). The values come
back as normalized: a model year given as a string of digits returns as the integer."""
from __future__ import annotations
import re
from dataclasses import dataclass
from .ingest_schema import pointer
from .resolver import (ComponentInstanceRecord, ConfigurationSnapshotRecord, SoftwareArtifactRecord, SourceRecord,
                       VehicleRecord)
VEHICLE_FIELDS = ("vin", "modelYear", "trim", "plant", "buildDate")
SOFTWARE_FIELDS = ("ecu", "firmwareVersion", "calibrationId")
COMPONENT_FIELDS = ("partNumber", "supplierBatch")
SOFTWARE_NAME = re.compile(r"^software\.(0|[1-9][0-9]?)\.(" + "|".join(SOFTWARE_FIELDS) + ")$")
YEAR = re.compile(r"^[0-9]{1,4}$")
class NormalizationError(Exception):
    def __init__(self, errors: list[dict]):
        super().__init__("; ".join(e["message"] for e in errors))
        self.errors = errors
@dataclass(frozen=True)
class Normalized:
    entity_type: str
    record: SourceRecord
    fields: dict
def _year(value):
    return int(value) if isinstance(value, str) and YEAR.match(value) else value
def _error(name: str, message: str) -> dict:
    return {"pointer": pointer(["attributes", name]), "message": message}
def _unknown(names, allowed) -> list[dict]:
    return [_error(n, "is not an attribute of this entity type") for n in sorted(names) if not allowed(n)]
def _vehicle(attrs: dict, prefix: str = "") -> tuple[VehicleRecord, dict]:
    get = lambda n: attrs.get(prefix + n)  # noqa: E731
    record = VehicleRecord(get("vin"), _year(get("modelYear")), get("trim"), get("plant"), get("buildDate"))
    return record, {"modelYear": record.model_year, "trim": record.trim, "plant": record.plant, "buildDate": record.build_date}
def denormalize(normalized: Normalized) -> dict:
    """The source attributes (canonical names) of a normalized record; normalize(entity_type, denormalize(n)) == n."""
    record = normalized.record
    if normalized.entity_type == "vehicle":
        return _vehicle_attributes(record)
    if normalized.entity_type == "component-instance":
        return {"partNumber": record.part_number, "supplierBatch": record.supplier_batch}
    if normalized.entity_type == "software-artifact":
        return _software_attributes(record)
    attributes = _vehicle_attributes(record.vehicle, "vehicle.")
    for index, item in enumerate(record.software):
        attributes.update(_software_attributes(item, f"software.{index}."))
    attributes["region"] = record.region
    return attributes
def _vehicle_attributes(record: VehicleRecord, prefix: str = "") -> dict:
    return {prefix + "vin": record.vin, prefix + "modelYear": record.model_year, prefix + "trim": record.trim,
            prefix + "plant": record.plant, prefix + "buildDate": record.build_date}
def _software_attributes(record: SoftwareArtifactRecord, prefix: str = "") -> dict:
    return {prefix + "ecu": record.ecu, prefix + "firmwareVersion": record.firmware_version, prefix + "calibrationId": record.calibration_id}
def normalize(entity_type: str, attributes: dict) -> Normalized:
    """The resolver record and canonical fields of a source record; NormalizationError for unknown or misnumbered names."""
    if entity_type == "vehicle":
        errors = _unknown(attributes, lambda n: n in VEHICLE_FIELDS)
        if errors:
            raise NormalizationError(errors)
        record, fields = _vehicle(attributes)
        return Normalized(entity_type, record, fields)
    if entity_type == "component-instance":
        errors = _unknown(attributes, lambda n: n in COMPONENT_FIELDS)
        if errors:
            raise NormalizationError(errors)
        record = ComponentInstanceRecord(attributes.get("partNumber"), attributes.get("supplierBatch"))
        return Normalized(entity_type, record, {"partNumber": record.part_number, "supplierBatch": record.supplier_batch})
    if entity_type == "software-artifact":
        errors = _unknown(attributes, lambda n: n in SOFTWARE_FIELDS)
        if errors:
            raise NormalizationError(errors)
        record = SoftwareArtifactRecord(attributes.get("ecu"), attributes.get("firmwareVersion"), attributes.get("calibrationId"))
        return Normalized(entity_type, record, {"ecu": record.ecu, "firmwareVersion": record.firmware_version,
                                                "calibrationId": record.calibration_id})
    if entity_type != "configuration-snapshot":
        raise NormalizationError([{"pointer": "/entityType", "message": "is not an entity type"}])
    errors = _unknown(attributes, lambda n: n == "region" or (n.startswith("vehicle.") and n[8:] in VEHICLE_FIELDS)
                      or bool(SOFTWARE_NAME.match(n)))
    indexes = sorted({int(m.group(1)) for n in attributes if (m := SOFTWARE_NAME.match(n))})
    if indexes != list(range(len(indexes))):
        errors.append({"pointer": "/attributes", "message": "software indexes must run from 0 without gaps"})
    if errors:
        raise NormalizationError(errors)
    vehicle, vehicle_fields = _vehicle(attributes, "vehicle.")
    software = [SoftwareArtifactRecord(*(attributes.get(f"software.{i}.{n}") for n in SOFTWARE_FIELDS)) for i in indexes]
    record = ConfigurationSnapshotRecord(vehicle, software, attributes.get("region"))
    return Normalized(entity_type, record, {"vehicle": vehicle_fields, "region": attributes.get("region"),
                                            "software": [{"ecu": s.ecu, "firmwareVersion": s.firmware_version,
                                                          "calibrationId": s.calibration_id} for s in software]})
