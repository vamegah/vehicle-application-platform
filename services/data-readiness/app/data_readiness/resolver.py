"""Entity_Resolver (task 6.2, Requirement 1; decided by the user on 2026-12-03).
Resolves a source record to its canonical entity by a deterministic upsert keyed on
(tenantId, entityType, sourceIdentifierHash):
  - VIN -> Canonical_Vehicle (with model year, trim, plant, and build date)
  - (part number, supplier batch) -> Canonical_Component_Instance
  - (ECU, firmware version, calibration ID) -> Canonical_Software_Artifact
  - (vehicle, ECU set, firmware set, region) -> Canonical_Configuration_Snapshot; the vehicle and the installed
    software artifacts are resolved first, and the snapshot key is the vehicle Canonical_ID, the sorted artifact
    Canonical_IDs, and the region (firmware_set holds the artifact Canonical_IDs).
sourceIdentifierHash is HMAC-SHA256 under the tenant's identity key (identity_keys) over the RFC 8785 form of
[entityType, identifiers...], so no raw identifier is stored or published. Every identifier set of a record (its
primary set and any alias sets) is recorded in identity_alias. A record whose sets map to more than one Canonical_ID
is ambiguous: it is stored in identity_resolution_issue and no event is written (Req 1.8). A record with a missing or
malformed identifier or attribute is rejected the same way, with a reason code naming the field and never its value
(Req 1.7). A new entity is version 1 ("created"); changed attributes increase the version ("updated"); an identical
resubmission changes nothing and writes no event. The vehicle.identity.resolved event is written through the outbox
in the caller's transaction (Req 1.6), built by identity_events.to_event. The resolver is a library; it has no endpoint.
"""
from __future__ import annotations
import dataclasses
import hashlib
import hmac
import re
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Callable, Union
import psycopg
from psycopg.types.json import Jsonb
from autoreliance_events import canonical_json, outbox
from . import identity_events
from .identity_keys import IdentityKeys
SCHEMA = "data_readiness"
EVENT_TYPE = identity_events.EVENT_TYPE
CANONICAL_ID_NAMESPACE = uuid.UUID("3c1f6a52-8d4e-4b7a-9f20-6e5d4c3b2a19")
VIN = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")  # ISO 3779: 17 characters, no I, O, or Q (check digit not enforced)
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
IDENTIFIER_MAX = 64
REGION_MAX = 32
VEHICLE, COMPONENT, SOFTWARE, SNAPSHOT = "vehicle", "component-instance", "software-artifact", "configuration-snapshot"
TABLES = {
    VEHICLE: ("canonical_vehicle", ("vin_hash", "model_year", "trim", "plant", "build_date")),
    COMPONENT: ("canonical_component_instance", ("part_number", "supplier_batch")),
    SOFTWARE: ("canonical_software_artifact", ("ecu", "firmware_version", "calibration_id")),
    SNAPSHOT: ("canonical_configuration_snapshot", ("vehicle_id", "ecu_set", "firmware_set", "region")),
}
JSONB_COLUMNS = {"ecu_set", "firmware_set"}
# ------------------------------------------------------------------------------------------------ source records
@dataclass(frozen=True)
class VehicleRecord:
    vin: object
    model_year: object = None
    trim: object = None
    plant: object = None
    build_date: object = None
    aliases: tuple = ()  # other VINs the source knows for the same vehicle
@dataclass(frozen=True)
class ComponentInstanceRecord:
    part_number: object
    supplier_batch: object
    aliases: tuple = ()  # other (part number, supplier batch) pairs of the same instance
@dataclass(frozen=True)
class SoftwareArtifactRecord:
    ecu: object
    firmware_version: object
    calibration_id: object
    aliases: tuple = ()  # other (ECU, firmware version, calibration ID) triples of the same artifact
@dataclass(frozen=True)
class ConfigurationSnapshotRecord:
    vehicle: object
    software: object  # the installed software artifacts, one per ECU
    region: object
SourceRecord = Union[VehicleRecord, ComponentInstanceRecord, SoftwareArtifactRecord, ConfigurationSnapshotRecord]
@dataclass(frozen=True)
class Resolution:
    status: str  # "resolved", "rejected", or "ambiguous"
    entity_type: str
    canonical_id: str | None = None
    entity_version: int | None = None
    change: str | None = None  # "created", "updated", or None for an identical resubmission
    event_id: str | None = None
    reason: str | None = None
    candidates: tuple[str, ...] = ()
    issue_id: str | None = None
    dependencies: tuple["Resolution", ...] = field(default=())
# ------------------------------------------------------------------------------------------------ validation
class Rejected(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason
def _text(value, name: str, max_length: int, kind: str = "identifier") -> str:
    if value is None or (isinstance(value, str) and not value.strip()):
        raise Rejected(f"missing-{kind}:{name}")
    if not isinstance(value, str):
        raise Rejected(f"malformed-{kind}:{name}")
    text = value.strip()
    if len(text) > max_length or not text.isprintable():
        raise Rejected(f"malformed-{kind}:{name}")
    return text
def _vin(value, name: str) -> str:
    vin = _text(value, name, 17).upper()
    if not VIN.match(vin):
        raise Rejected(f"malformed-identifier:{name}")
    return vin
def _model_year(value, name: str) -> int:
    if value is None:
        raise Rejected(f"missing-attribute:{name}")
    if isinstance(value, bool) or not isinstance(value, int) or not 1990 <= value <= 2100:
        raise Rejected(f"malformed-attribute:{name}")
    return value
def _build_date(value, name: str) -> date:
    if value is None or (isinstance(value, str) and not value.strip()):
        raise Rejected(f"missing-attribute:{name}")
    if isinstance(value, datetime):
        raise Rejected(f"malformed-attribute:{name}")
    if isinstance(value, date):
        return value
    if not isinstance(value, str) or not ISO_DATE.match(value.strip()):
        raise Rejected(f"malformed-attribute:{name}")
    try:
        return date.fromisoformat(value.strip())
    except ValueError:
        raise Rejected(f"malformed-attribute:{name}") from None
def _tuple(value, name: str, size: int) -> tuple:
    if not isinstance(value, (tuple, list)) or len(value) != size:
        raise Rejected(f"malformed-identifier:{name}")
    return tuple(value)
def _aliases(value, name: str) -> tuple:
    if not isinstance(value, (tuple, list)):
        raise Rejected(f"malformed-identifier:{name}")
    return tuple(value)
@dataclass(frozen=True)
class _Prepared:
    """A validated record: its entity type, its identifier sets (primary first), and its column values."""
    entity_type: str
    identifier_sets: tuple[tuple[str, ...], ...]
    columns: dict
def _vehicle(record: VehicleRecord, prefix: str = "") -> _Prepared:
    vin = _vin(record.vin, f"{prefix}vin")
    aliases = tuple(_vin(a, f"{prefix}aliases[{i}]") for i, a in enumerate(_aliases(record.aliases, f"{prefix}aliases")))
    return _Prepared(VEHICLE, _unique(((vin,),) + tuple((a,) for a in aliases)), {
        "vin": vin,  # hashed by the resolver into vin_hash; never stored or published as is
        "model_year": _model_year(record.model_year, f"{prefix}modelYear"),
        "trim": _text(record.trim, f"{prefix}trim", 64, "attribute"),
        "plant": _text(record.plant, f"{prefix}plant", 64, "attribute"),
        "build_date": _build_date(record.build_date, f"{prefix}buildDate"),
    })
def _component(record: ComponentInstanceRecord) -> _Prepared:
    primary = (_text(record.part_number, "partNumber", IDENTIFIER_MAX), _text(record.supplier_batch, "supplierBatch", IDENTIFIER_MAX))
    aliases = []
    for i, alias in enumerate(_aliases(record.aliases, "aliases")):
        pn, batch = _tuple(alias, f"aliases[{i}]", 2)
        aliases.append((_text(pn, f"aliases[{i}].partNumber", IDENTIFIER_MAX), _text(batch, f"aliases[{i}].supplierBatch", IDENTIFIER_MAX)))
    return _Prepared(COMPONENT, _unique((primary,) + tuple(aliases)), {"part_number": primary[0], "supplier_batch": primary[1]})
def _software(record: SoftwareArtifactRecord, prefix: str = "") -> _Prepared:
    names = ("ecu", "firmwareVersion", "calibrationId")
    def triple(values, at: str) -> tuple[str, str, str]:
        return tuple(_text(v, f"{at}{n}", IDENTIFIER_MAX) for v, n in zip(values, names))
    primary = triple((record.ecu, record.firmware_version, record.calibration_id), prefix)
    aliases = tuple(triple(_tuple(a, f"{prefix}aliases[{i}]", 3), f"{prefix}aliases[{i}].")
                    for i, a in enumerate(_aliases(record.aliases, f"{prefix}aliases")))
    return _Prepared(SOFTWARE, _unique((primary,) + aliases),
                     {"ecu": primary[0], "firmware_version": primary[1], "calibration_id": primary[2]})
def _snapshot_parts(record: ConfigurationSnapshotRecord) -> tuple[_Prepared, tuple[_Prepared, ...], str]:
    if record.vehicle is None:
        raise Rejected("missing-identifier:vehicle")
    if not isinstance(record.vehicle, VehicleRecord):
        raise Rejected("malformed-identifier:vehicle")
    vehicle = _vehicle(record.vehicle, "vehicle.")
    if record.software is None or (isinstance(record.software, (list, tuple)) and not record.software):
        raise Rejected("missing-identifier:software")
    if not isinstance(record.software, (list, tuple)):
        raise Rejected("malformed-identifier:software")
    software, ecus = [], set()
    for i, item in enumerate(record.software):
        if not isinstance(item, SoftwareArtifactRecord):
            raise Rejected(f"malformed-identifier:software[{i}]")
        prepared = _software(item, f"software[{i}].")
        if prepared.columns["ecu"] in ecus:
            raise Rejected(f"conflicting-identifier:software[{i}].ecu")
        ecus.add(prepared.columns["ecu"])
        software.append(prepared)
    region = _text(record.region, "region", REGION_MAX)
    return vehicle, tuple(software), region
def _unique(sets: tuple) -> tuple:
    return tuple(dict.fromkeys(sets))
def validate(record: SourceRecord) -> None:
    """Raises Rejected with the reason code when the record cannot be resolved; touches nothing."""
    if isinstance(record, VehicleRecord):
        _vehicle(record)
    elif isinstance(record, ComponentInstanceRecord):
        _component(record)
    elif isinstance(record, SoftwareArtifactRecord):
        _software(record)
    elif isinstance(record, ConfigurationSnapshotRecord):
        _snapshot_parts(record)
    else:
        raise TypeError(f"not a source record: {type(record).__name__}")
def entity_type_of(record: SourceRecord) -> str:
    for kind, entity_type in ((VehicleRecord, VEHICLE), (ComponentInstanceRecord, COMPONENT),
                              (SoftwareArtifactRecord, SOFTWARE), (ConfigurationSnapshotRecord, SNAPSHOT)):
        if isinstance(record, kind):
            return entity_type
    raise TypeError(f"not a source record: {type(record).__name__}")
# ------------------------------------------------------------------------------------------------ resolver
def _utc_now() -> datetime:
    return datetime.now(timezone.utc)
class EntityResolver:
    def __init__(self, keys: IdentityKeys, clock: Callable[[], datetime] = _utc_now):
        self._keys, self._clock = keys, clock
    def identifier_hash(self, tenant_id: str, entity_type: str, identifiers: tuple[str, ...]) -> str:
        """Keyed HMAC-SHA256 (lowercase hex) of [entityType, identifiers...] under the tenant's identity key."""
        message = canonical_json([entity_type, *identifiers]).encode("utf-8")
        return hmac.new(self._keys.key(tenant_id), message, hashlib.sha256).hexdigest()
    def resolve(self, conn: psycopg.Connection, tenant_id: str, source_system: str, record: SourceRecord) -> Resolution:
        """Resolve the record inside the caller's transaction (a savepoint when one is open)."""
        tenant = str(uuid.UUID(tenant_id))
        if not isinstance(source_system, str) or not source_system.strip() or len(source_system) > 64:
            raise ValueError("source_system must be a non-empty string of at most 64 characters")
        entity_type = entity_type_of(record)
        with conn.transaction():
            self._bind_tenant(conn, tenant)
            try:
                if entity_type == SNAPSHOT:
                    vehicle, software, region = _snapshot_parts(record)
                    return self._resolve_snapshot(conn, tenant, source_system, vehicle, software, region)
                prepared = {VEHICLE: _vehicle, COMPONENT: _component, SOFTWARE: _software}[entity_type](record)
            except Rejected as rejected:
                return self._issue(conn, tenant, source_system, entity_type, "rejected", rejected.reason, (), ())
            return self._resolve(conn, tenant, source_system, prepared)
    def lookup_vehicle(self, conn: psycopg.Connection, tenant_id: str, source_system: str, vin: object) -> Resolution:
        """Find the Canonical_Vehicle of a VIN that a work order or inspection carries (task 6.13a). The source record has no model year,
        trim, plant, or build date, so no vehicle is created or changed and no event is written: an unknown VIN is a rejected
        resolution issue (`unknown-identifier:vin`), more than one match an ambiguous issue (Req 1.7, 1.8)."""
        tenant = str(uuid.UUID(tenant_id))
        with conn.transaction():
            self._bind_tenant(conn, tenant)
            try:
                identifier = _vin(vin, "vin")
            except Rejected as rejected:
                return self._issue(conn, tenant, source_system, VEHICLE, "rejected", rejected.reason, (), ())
            h = self.identifier_hash(tenant, VEHICLE, (identifier,))
            rows = conn.execute(f"SELECT DISTINCT canonical_id::text FROM {SCHEMA}.identity_alias "
                                "WHERE tenant_id = %s AND entity_type = %s AND identifier_hash = %s", (tenant, VEHICLE, h)).fetchall()
            candidates = tuple(sorted(r[0] for r in rows))
            if not candidates:
                return self._issue(conn, tenant, source_system, VEHICLE, "rejected", "unknown-identifier:vin", (h,), ())
            if len(candidates) > 1:
                return self._issue(conn, tenant, source_system, VEHICLE, "ambiguous", "multiple-matches", (h,), candidates)
            return Resolution("resolved", VEHICLE, candidates[0])
    # -------------------------------------------------------------------------------------------- internals
    @staticmethod
    def _bind_tenant(conn: psycopg.Connection, tenant: str) -> None:
        current = conn.execute("SELECT current_setting('app.tenant_id', true)").fetchone()[0]
        if current and current != tenant:
            raise ValueError("the transaction is bound to another tenant")
        if not current:
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
    def _resolve_snapshot(self, conn, tenant, source_system, vehicle, software, region) -> Resolution:
        dependencies = [self._resolve(conn, tenant, source_system, vehicle)]
        dependencies += [self._resolve(conn, tenant, source_system, s) for s in software]
        names = ["vehicle"] + [f"software[{i}]" for i in range(len(software))]
        for name, dep in zip(names, dependencies):
            if dep.status != "resolved":
                return self._issue(conn, tenant, source_system, SNAPSHOT, "ambiguous", f"ambiguous-dependency:{name}", (), (),
                                   tuple(dependencies))
        artifacts = sorted(d.canonical_id for d in dependencies[1:])
        snapshot = _Prepared(SNAPSHOT, ((dependencies[0].canonical_id, *artifacts, region),), {
            "vehicle_id": dependencies[0].canonical_id,
            "ecu_set": sorted(s.columns["ecu"] for s in software),
            "firmware_set": artifacts,
            "region": region,
        })
        result = self._resolve(conn, tenant, source_system, snapshot)
        return dataclasses.replace(result, dependencies=tuple(dependencies))
    def _resolve(self, conn: psycopg.Connection, tenant: str, source_system: str, prepared: _Prepared) -> Resolution:
        entity_type = prepared.entity_type
        hashes = [self.identifier_hash(tenant, entity_type, ids) for ids in prepared.identifier_sets]
        for h in sorted(set(hashes)):  # serialize concurrent resolutions of the same identifiers; sorted, so no deadlock
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (int.from_bytes(bytes.fromhex(h[:16]), "big", signed=True),))
        rows = conn.execute(
            f"SELECT DISTINCT canonical_id::text FROM {SCHEMA}.identity_alias "
            "WHERE tenant_id = %s AND entity_type = %s AND identifier_hash = ANY(%s)", (tenant, entity_type, hashes)).fetchall()
        candidates = tuple(sorted(r[0] for r in rows))
        if len(candidates) > 1:
            return self._issue(conn, tenant, source_system, entity_type, "ambiguous", "multiple-matches", tuple(hashes), candidates)
        columns = self._columns(tenant, prepared)
        table, names = TABLES[entity_type]
        if candidates:
            canonical_id = candidates[0]
            row = conn.execute(f"SELECT version, {', '.join(names)} FROM {SCHEMA}.{table} WHERE canonical_id = %s FOR UPDATE",
                               (canonical_id,)).fetchone()
            if row is None:
                raise RuntimeError(f"identity_alias points at a missing {entity_type}")
            version, stored = row[0], dict(zip(names, row[1:]))
            if {k: _comparable(v) for k, v in stored.items()} == {k: _comparable(v) for k, v in columns.items()}:
                change = None
            else:
                version += 1
                change = "updated"
                conn.execute(f"UPDATE {SCHEMA}.{table} SET {', '.join(f'{n} = %s' for n in names)}, version = %s, updated_at = now() "
                             "WHERE canonical_id = %s", (*(_param(n, columns[n]) for n in names), version, canonical_id))
        else:
            canonical_id = str(uuid.uuid5(CANONICAL_ID_NAMESPACE, f"{tenant}|{entity_type}|{hashes[0]}"))
            version, change = 1, "created"
            conn.execute(f"INSERT INTO {SCHEMA}.{table} (canonical_id, tenant_id, source_identifier_hash, {', '.join(names)}) "
                         f"VALUES (%s, %s, %s, {', '.join(['%s'] * len(names))})",
                         (canonical_id, tenant, hashes[0], *(_param(n, columns[n]) for n in names)))
        for h in hashes:
            conn.execute(f"INSERT INTO {SCHEMA}.identity_alias (tenant_id, entity_type, identifier_hash, canonical_id) "
                         "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING", (tenant, entity_type, h, canonical_id))
        event_id = None
        if change is not None:
            event_id = outbox.write(conn, SCHEMA, self._event(tenant, entity_type, canonical_id, version, change, columns))
        return Resolution("resolved", entity_type, canonical_id, version, change, event_id)
    def _columns(self, tenant: str, prepared: _Prepared) -> dict:
        columns = dict(prepared.columns)
        if prepared.entity_type == VEHICLE:
            vin = columns.pop("vin")
            message = canonical_json(["vin", vin]).encode("utf-8")
            columns = {"vin_hash": hmac.new(self._keys.key(tenant), message, hashlib.sha256).hexdigest(), **columns}
        return columns
    def _event(self, tenant: str, entity_type: str, canonical_id: str, version: int, change: str, columns: dict) -> dict:
        if entity_type == VEHICLE:
            attributes = identity_events.VehicleAttributes(columns["model_year"], columns["trim"], columns["plant"], columns["build_date"])
        elif entity_type == COMPONENT:
            attributes = identity_events.ComponentInstanceAttributes(columns["part_number"], columns["supplier_batch"])
        elif entity_type == SOFTWARE:
            attributes = identity_events.SoftwareArtifactAttributes(columns["ecu"], columns["firmware_version"], columns["calibration_id"])
        else:
            attributes = identity_events.ConfigurationSnapshotAttributes(str(columns["vehicle_id"]), tuple(columns["firmware_set"]),
                                                                         columns["region"])
        entity = identity_events.CanonicalEntity(canonical_id, tenant, entity_type, version, attributes)
        return identity_events.to_event(entity, change, self._clock())
    @staticmethod
    def _issue(conn, tenant, source_system, entity_type, status, reason, hashes, candidates, dependencies=()) -> Resolution:
        issue_id = str(uuid.uuid4())
        conn.execute(
            f"INSERT INTO {SCHEMA}.identity_resolution_issue (id, tenant_id, entity_type, status, reason, source_system, "
            "identifier_hashes, candidate_canonical_ids) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (issue_id, tenant, entity_type, status, reason, source_system, Jsonb(list(hashes)), Jsonb(list(candidates))))
        return Resolution(status, entity_type, reason=reason, candidates=tuple(candidates), issue_id=issue_id,
                          dependencies=tuple(dependencies))
def _param(name: str, value):
    return Jsonb(value) if name in JSONB_COLUMNS else value
def _comparable(value):
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (list, tuple)):
        return [_comparable(v) for v in value]
    return value
