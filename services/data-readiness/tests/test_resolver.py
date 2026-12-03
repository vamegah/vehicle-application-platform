"""Task 6.2: Entity_Resolver validation, identifier hashing, and the per-tenant identity keys (no database).
All identifiers are fictional."""
from __future__ import annotations
import base64
from datetime import date
import pytest
from app.data_readiness import identity_keys
from app.data_readiness.resolver import (ComponentInstanceRecord, ConfigurationSnapshotRecord, EntityResolver, Rejected,
                                         SoftwareArtifactRecord, VehicleRecord, validate)
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
VIN = "1FTEST0000FX00001"  # fictional, 17 characters, no I/O/Q
class StaticKeys:
    def __init__(self):
        self.keys = {TENANT_A: b"\x01" * 32, TENANT_B: b"\x02" * 32}
    def key(self, tenant_id: str) -> bytes:
        return self.keys[tenant_id]
def vehicle(**overrides) -> VehicleRecord:
    values = {"vin": VIN, "model_year": 2027, "trim": "FICTIONAL-TRIM", "plant": "FICTIONAL-PLANT", "build_date": "2026-11-02"}
    return VehicleRecord(**{**values, **overrides})
def software(ecu="FICT-ECU-1", **overrides) -> SoftwareArtifactRecord:
    values = {"ecu": ecu, "firmware_version": "1.0.0", "calibration_id": "FICT-CAL-1"}
    return SoftwareArtifactRecord(**{**values, **overrides})
def reason(record) -> str:
    with pytest.raises(Rejected) as rejected:
        validate(record)
    return rejected.value.reason
def test_a_valid_record_of_each_entity_type_passes():
    validate(vehicle())
    validate(vehicle(vin=VIN.lower(), build_date=date(2026, 11, 2)))
    validate(ComponentInstanceRecord("FICT-PN-1", "FICT-BATCH-1"))
    validate(software())
    validate(ConfigurationSnapshotRecord(vehicle(), [software("FICT-ECU-1"), software("FICT-ECU-2")], "FICT-EU"))
@pytest.mark.parametrize("record, expected", [
    (vehicle(vin=None), "missing-identifier:vin"),
    (vehicle(vin="   "), "missing-identifier:vin"),
    (vehicle(vin=12345678901234567), "malformed-identifier:vin"),
    (vehicle(vin=VIN[:16]), "malformed-identifier:vin"),
    (vehicle(vin=VIN[:16] + "I"), "malformed-identifier:vin"),
    (vehicle(vin=VIN[:16] + "O"), "malformed-identifier:vin"),
    (vehicle(vin=VIN[:16] + "Q"), "malformed-identifier:vin"),
    (vehicle(vin=VIN + "1"), "malformed-identifier:vin"),
    (vehicle(model_year=None), "missing-attribute:modelYear"),
    (vehicle(model_year=1989), "malformed-attribute:modelYear"),
    (vehicle(model_year="2027"), "malformed-attribute:modelYear"),
    (vehicle(model_year=True), "malformed-attribute:modelYear"),
    (vehicle(trim=""), "missing-attribute:trim"),
    (vehicle(plant="P" * 65), "malformed-attribute:plant"),
    (vehicle(build_date=None), "missing-attribute:buildDate"),
    (vehicle(build_date="20261102"), "malformed-attribute:buildDate"),
    (vehicle(build_date="2026-02-30"), "malformed-attribute:buildDate"),
    (vehicle(aliases=("NOT-A-VIN",)), "malformed-identifier:aliases[0]"),
    (ComponentInstanceRecord(None, "FICT-BATCH-1"), "missing-identifier:partNumber"),
    (ComponentInstanceRecord("FICT-PN-1", "B" * 65), "malformed-identifier:supplierBatch"),
    (ComponentInstanceRecord("FICT-PN-1", "FICT\nBATCH"), "malformed-identifier:supplierBatch"),
    (ComponentInstanceRecord("FICT-PN-1", "FICT-BATCH-1", aliases=(("FICT-PN-0",),)), "malformed-identifier:aliases[0]"),
    (software(ecu=None), "missing-identifier:ecu"),
    (software(firmware_version=""), "missing-identifier:firmwareVersion"),
    (software(calibration_id=7), "malformed-identifier:calibrationId"),
    (ConfigurationSnapshotRecord(None, [software()], "FICT-EU"), "missing-identifier:vehicle"),
    (ConfigurationSnapshotRecord(vehicle(vin="BAD"), [software()], "FICT-EU"), "malformed-identifier:vehicle.vin"),
    (ConfigurationSnapshotRecord(vehicle(), [], "FICT-EU"), "missing-identifier:software"),
    (ConfigurationSnapshotRecord(vehicle(), [software(calibration_id=None)], "FICT-EU"), "missing-identifier:software[0].calibrationId"),
    (ConfigurationSnapshotRecord(vehicle(), [software(), software(firmware_version="2.0.0")], "FICT-EU"),
     "conflicting-identifier:software[1].ecu"),
    (ConfigurationSnapshotRecord(vehicle(), [software()], None), "missing-identifier:region"),
    (ConfigurationSnapshotRecord(vehicle(), [software()], "R" * 33), "malformed-identifier:region"),
])
def test_missing_or_malformed_identifiers_are_rejected_with_a_reason_that_names_the_field(record, expected):
    assert reason(record) == expected
def test_reason_codes_never_contain_the_value():
    bad = "FICTIONAL-SECRET-VALUE-" + "X" * 50
    assert "FICTIONAL" not in reason(ComponentInstanceRecord(bad, "FICT-BATCH-1"))
def test_identifier_hash_is_deterministic_keyed_per_tenant_and_per_entity_type():
    resolver = EntityResolver(StaticKeys())
    a = resolver.identifier_hash(TENANT_A, "vehicle", (VIN,))
    assert a == resolver.identifier_hash(TENANT_A, "vehicle", (VIN,))
    assert len(a) == 64 and set(a) <= set("0123456789abcdef")
    assert a != resolver.identifier_hash(TENANT_B, "vehicle", (VIN,))
    assert a != resolver.identifier_hash(TENANT_A, "component-instance", (VIN,))
    # The tuple encoding keeps ("AB", "C") and ("A", "BC") apart.
    assert (resolver.identifier_hash(TENANT_A, "component-instance", ("AB", "C"))
            != resolver.identifier_hash(TENANT_A, "component-instance", ("A", "BC")))
def test_identity_keys_are_read_once_per_tenant_and_validated(monkeypatch):
    reads = []
    secret = base64.b64encode(b"\x07" * 32).decode()
    def read_kv(_client, path):
        reads.append(path)
        return {"key": secret}
    monkeypatch.setattr(identity_keys.config, "read_kv", read_kv)
    keys = identity_keys.VaultIdentityKeys(client=lambda: None)
    assert keys.key(TENANT_A) == b"\x07" * 32
    assert keys.key(TENANT_A) == b"\x07" * 32
    assert reads == [f"kv/tenants/{TENANT_A}/identity/hmac"]
    with pytest.raises(ValueError):
        keys.key("not-a-tenant")
    for bad in (None, "not base64!", base64.b64encode(b"short").decode()):
        with pytest.raises(RuntimeError):
            identity_keys.decode_key(bad)
