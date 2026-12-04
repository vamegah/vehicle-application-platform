"""Task 6.7a unit tests (no database): the batch envelope, per-record validation without submitted values in the errors,
the deterministic stored form of a record, and the normalization of every entity type. All data is fictional."""
from __future__ import annotations
import json
import pytest
from autoreliance_api import ApiError, ProblemType
from app.data_readiness.ingest_schema import MAX_RECORDS, parse_batch, raw_bytes, validate_record
from app.data_readiness.normalizer import NormalizationError, normalize
from app.data_readiness.resolver import (ComponentInstanceRecord, ConfigurationSnapshotRecord, SoftwareArtifactRecord, VehicleRecord)
def body(value) -> bytes:
    return json.dumps(value).encode("utf-8")
def good(**overrides) -> dict:
    return {"sourceRecordKey": "FICT-1", "entityType": "vehicle", "attributes": {"vin": "1FTEST0000FX00001", "modelYear": 2027}, **overrides}
# ---------------------------------------------------------------------- batch envelope
def test_a_valid_batch_is_parsed():
    batch = parse_batch(body({"sourceSystem": "FICTIONAL-ERP", "records": [good(), 5]}))
    assert batch.source_system == "FICTIONAL-ERP" and len(batch.records) == 2, "a bad record is judged later, one at a time"
@pytest.mark.parametrize("payload, pointer", [
    (b"not json", "/"), (b"\xff\xfe", "/"), (b'{"sourceSystem": "A", "records": [NaN]}', "/"), (b"[]", "/"), (b'"x"', "/"),
    (body({"records": [good()]}), "/sourceSystem"), (body({"sourceSystem": "", "records": [good()]}), "/sourceSystem"),
    (body({"sourceSystem": "-A", "records": [good()]}), "/sourceSystem"), (body({"sourceSystem": "A" * 65, "records": [good()]}), "/sourceSystem"),
    (body({"sourceSystem": 5, "records": [good()]}), "/sourceSystem"), (body({"sourceSystem": "A"}), "/records"),
    (body({"sourceSystem": "A", "records": []}), "/records"), (body({"sourceSystem": "A", "records": "x"}), "/records"),
    (body({"sourceSystem": "A", "records": [good()] * (MAX_RECORDS + 1)}), "/records"),
    (body({"sourceSystem": "A", "records": [good()], "tenantId": "x"}), "/tenantId"),
])
def test_a_bad_envelope_is_a_400_that_names_the_field(payload, pointer):
    with pytest.raises(ApiError) as e:
        parse_batch(payload)
    assert e.value.type is ProblemType.BAD_REQUEST
    assert pointer in [x.pointer for x in e.value.errors]
def test_the_largest_batch_is_accepted():
    assert len(parse_batch(body({"sourceSystem": "A", "records": [good()] * MAX_RECORDS})).records) == MAX_RECORDS
# ---------------------------------------------------------------------- one record
def test_a_valid_record_has_no_errors():
    assert validate_record(good()) == []
    assert validate_record(good(attributes={"a": "x", "b": 1, "c": 1.5, "d": True, "e": None})) == []
@pytest.mark.parametrize("record, pointer", [
    ("x", "/"), (5, "/"), (None, "/"), ([], "/"),
    ({"entityType": "vehicle", "attributes": {}}, "/sourceRecordKey"),
    (good(sourceRecordKey=""), "/sourceRecordKey"), (good(sourceRecordKey="K" * 257), "/sourceRecordKey"), (good(sourceRecordKey=5), "/sourceRecordKey"),
    (good(entityType="engine"), "/entityType"), (good(entityType=None), "/entityType"),
    ({"sourceRecordKey": "K", "entityType": "vehicle"}, "/attributes"), (good(attributes=[]), "/attributes"), (good(attributes="x"), "/attributes"),
    (good(attributes={"vin": ["A"]}), "/attributes/vin"), (good(attributes={"vin": {"a": 1}}), "/attributes/vin"),
    (good(extra=1), "/extra"),
])
def test_an_invalid_record_names_the_field(record, pointer):
    errors = validate_record(record)
    assert pointer in [e["pointer"] for e in errors], errors
    assert all(set(e) == {"pointer", "message"} for e in errors)
def test_errors_never_carry_a_submitted_value():
    value = "SECRETVALUE"
    errors = validate_record(good(sourceRecordKey=value * 40, entityType=value, attributes={"vin": [value], "ok": {"x": value}}))
    assert len(errors) >= 3 and value not in json.dumps(errors)
def test_a_long_attribute_name_is_cut_in_the_pointer():
    errors = validate_record(good(attributes={"n" * 500: ["x"]}))
    assert errors and all(len(e["pointer"]) < 100 for e in errors)
# ---------------------------------------------------------------------- stored form
def test_the_stored_form_keeps_every_value_and_is_deterministic():
    record = {"sourceRecordKey": "K", "entityType": "vehicle", "attributes": {"b": 2, "a": "é", "c": None, "d": True}}
    reordered = {"attributes": {"d": True, "c": None, "a": "é", "b": 2}, "entityType": "vehicle", "sourceRecordKey": "K"}
    assert raw_bytes(record) == raw_bytes(reordered)
    assert json.loads(raw_bytes(record)) == record
def test_the_stored_form_covers_fractional_numbers_and_huge_integers():
    record = good(attributes={"x": 1.5, "y": 2 ** 70})
    assert json.loads(raw_bytes(record)) == record
    assert raw_bytes(record) == raw_bytes(json.loads(json.dumps(record)))
# ---------------------------------------------------------------------- normalization
def test_a_vehicle_is_normalized_without_its_vin_in_the_fields():
    n = normalize("vehicle", {"vin": "1FTEST0000FX00001", "modelYear": "2027", "trim": "FICTIONAL-TRIM", "plant": "FICTIONAL-PLANT",
                              "buildDate": "2026-11-02"})
    assert n.record == VehicleRecord("1FTEST0000FX00001", 2027, "FICTIONAL-TRIM", "FICTIONAL-PLANT", "2026-11-02")
    assert n.fields == {"modelYear": 2027, "trim": "FICTIONAL-TRIM", "plant": "FICTIONAL-PLANT", "buildDate": "2026-11-02"}
    assert "vin" not in n.fields
def test_the_model_year_is_converted_only_from_a_string_of_digits():
    assert normalize("vehicle", {"modelYear": "2027"}).record.model_year == 2027
    for value in ("20x7", "-2027", "", " 2027", True, 2027.5, None):
        assert normalize("vehicle", {"modelYear": value}).record.model_year == value
def test_a_component_instance_and_a_software_artifact_are_normalized():
    assert normalize("component-instance", {"partNumber": "P", "supplierBatch": "B"}).record == ComponentInstanceRecord("P", "B")
    n = normalize("software-artifact", {"ecu": "E", "firmwareVersion": "1.0.0", "calibrationId": "C"})
    assert n.record == SoftwareArtifactRecord("E", "1.0.0", "C")
    assert n.fields == {"ecu": "E", "firmwareVersion": "1.0.0", "calibrationId": "C"}
def test_a_missing_attribute_is_left_to_the_resolver_to_reject():
    assert normalize("component-instance", {"partNumber": "P"}).record == ComponentInstanceRecord("P", None)
    assert normalize("vehicle", {}).record == VehicleRecord(None, None, None, None, None)
def snapshot_attributes(**extra) -> dict:
    return {"vehicle.vin": "1FTEST0000FX00001", "vehicle.modelYear": 2027, "vehicle.trim": "T", "vehicle.plant": "P",
            "vehicle.buildDate": "2026-11-02", "software.0.ecu": "E0", "software.0.firmwareVersion": "1", "software.0.calibrationId": "C0",
            "software.1.ecu": "E1", "software.1.firmwareVersion": "2", "software.1.calibrationId": "C1", "region": "FICT-EU", **extra}
def test_a_configuration_snapshot_is_normalized_from_indexed_names():
    n = normalize("configuration-snapshot", snapshot_attributes())
    assert n.record == ConfigurationSnapshotRecord(VehicleRecord("1FTEST0000FX00001", 2027, "T", "P", "2026-11-02"),
                                                   [SoftwareArtifactRecord("E0", "1", "C0"), SoftwareArtifactRecord("E1", "2", "C1")], "FICT-EU")
    assert n.fields["region"] == "FICT-EU" and "vin" not in json.dumps(n.fields)
    assert [s["ecu"] for s in n.fields["software"]] == ["E0", "E1"]
def test_a_snapshot_without_software_is_left_to_the_resolver():
    attrs = {k: v for k, v in snapshot_attributes().items() if not k.startswith("software.")}
    assert normalize("configuration-snapshot", attrs).record.software == []
@pytest.mark.parametrize("entity_type, attributes", [
    ("vehicle", {"vin": "A", "colour": "red"}), ("vehicle", {"VIN": "A"}), ("component-instance", {"partNumber": "P", "vin": "A"}),
    ("software-artifact", {"ecu": "E", "extra": 1}), ("configuration-snapshot", snapshot_attributes(**{"vehicle.colour": "x"})),
    ("configuration-snapshot", snapshot_attributes(**{"software.2.colour": "x"})), ("configuration-snapshot", snapshot_attributes(**{"software.01.ecu": "x"})),
    ("configuration-snapshot", snapshot_attributes(**{"software.100.ecu": "x"})), ("configuration-snapshot", snapshot_attributes(**{"region2": "x"})),
])
def test_an_unknown_attribute_name_is_an_error_and_never_ignored(entity_type, attributes):
    with pytest.raises(NormalizationError) as e:
        normalize(entity_type, attributes)
    assert e.value.errors and all(set(x) == {"pointer", "message"} for x in e.value.errors)
def test_software_indexes_must_have_no_gaps():
    attrs = {k: v for k, v in snapshot_attributes().items() if not k.startswith("software.0.")}
    with pytest.raises(NormalizationError) as e:
        normalize("configuration-snapshot", attrs)
    assert e.value.errors == [{"pointer": "/attributes", "message": "software indexes must run from 0 without gaps"}]
