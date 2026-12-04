"""Task 6.8 property tests (Hypothesis, 100 examples each) of Requirement 2.9: normalizing a valid source record and
denormalizing the result returns the source format with every mapped field value preserved. First on the pure
functions (the resolver record still holds the VIN), then through the real pipeline on PostgreSQL (Testcontainers;
fixtures of test_migrations), where the stored `fields` must equal every denormalized value except the VIN, which
lives only in the raw record (Req 1.9). A model year given as a string of digits comes back as the integer, so the
comparison applies that one conversion and normalizing the result again must reproduce the same normalized record.
All data is fictional."""
from __future__ import annotations
# Feature: autoreliance-phase1-foundation-release-wedge, Property 5: Normalize/denormalize round trip
import json
import itertools
from datetime import date
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from app.data_readiness import resolver
from app.data_readiness.ingest_schema import raw_bytes
from app.data_readiness.normalizer import denormalize, normalize
from ingest_support import TENANT_A, TENANT_B, ingest, rows, runtime
from test_migrations import SCHEMA, database, migrated  # noqa: F401 (fixtures)
VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
KINDS = ("vehicle", "component-instance", "software-artifact", "configuration-snapshot")
SYSTEMS = itertools.count(1)
def core(limit: int):
    return st.text(alphabet=st.characters(categories=("L", "N", "P", "S")), min_size=1, max_size=limit).filter(lambda s: s == s.strip())
def padded(limit: int):
    """A printable text of 1 to `limit` characters, possibly with spaces around it: normalization passes it on unchanged."""
    return st.builds(lambda text, left, right: " " * left + text + " " * right, core(limit), st.integers(0, 3), st.integers(0, 3))
vins = st.text(alphabet=VIN_ALPHABET + VIN_ALPHABET.lower(), min_size=17, max_size=17)
years = st.integers(1990, 2100).flatmap(lambda year: st.sampled_from([year, str(year)]))
dates = st.dates(date(1990, 1, 1), date(2100, 12, 31)).map(date.isoformat)
def vehicle_attributes(prefix: str = ""):
    return st.fixed_dictionaries({prefix + "vin": vins, prefix + "modelYear": years, prefix + "trim": padded(64),
                                  prefix + "plant": padded(64), prefix + "buildDate": dates})
@st.composite
def attributes_of(draw, kind: str) -> dict:
    if kind == "vehicle":
        attributes = draw(vehicle_attributes())
    elif kind == "component-instance":
        attributes = draw(st.fixed_dictionaries({"partNumber": padded(64), "supplierBatch": padded(64)}))
    elif kind == "software-artifact":
        attributes = draw(st.fixed_dictionaries({"ecu": padded(64), "firmwareVersion": padded(64), "calibrationId": padded(64)}))
    else:
        attributes = draw(vehicle_attributes("vehicle."))
        ecus = draw(st.lists(core(64), min_size=1, max_size=12, unique=True))  # one software artifact per ECU
        for index, ecu in enumerate(ecus):
            attributes[f"software.{index}.ecu"] = ecu
            attributes[f"software.{index}.firmwareVersion"] = draw(padded(64))
            attributes[f"software.{index}.calibrationId"] = draw(padded(64))
        attributes["region"] = draw(padded(32))
    return dict(draw(st.permutations(list(attributes.items()))))
records = st.sampled_from(KINDS).flatmap(lambda kind: attributes_of(kind).map(lambda attributes: (kind, attributes)))
def converted(attributes: dict) -> dict:
    """The attributes as normalization reads them: a model year given as digits is the integer."""
    return {name: int(value) if name.endswith("modelYear") and isinstance(value, str) else value for name, value in attributes.items()}
def stored_values(kind: str, fields: dict) -> dict:
    """The stored `fields` of a normalized record, as source attribute names."""
    if kind != "configuration-snapshot":
        return dict(fields)
    flat = {f"vehicle.{name}": value for name, value in fields["vehicle"].items()}
    for index, item in enumerate(fields["software"]):
        flat.update({f"software.{index}.{name}": value for name, value in item.items()})
    flat["region"] = fields["region"]
    return flat
@settings(max_examples=100, deadline=None)
@given(record=records)
def test_normalizing_then_denormalizing_preserves_every_mapped_field_value(record):
    kind, attributes = record
    normalized = normalize(kind, attributes)
    resolver.validate(normalized.record)  # the generated record is valid
    back = denormalize(normalized)
    assert back == converted(attributes), "every mapped value comes back, and nothing else"
    assert normalize(kind, back) == normalized, "a second round changes nothing"
    assert denormalize(normalize(kind, back)) == back
    vin_names = {name for name in back if name == "vin" or name.endswith(".vin")}
    assert stored_values(kind, normalized.fields) == {name: value for name, value in back.items() if name not in vin_names}, \
        "the stored fields hold every mapped value except the VIN"
@pytest.fixture(scope="module")
def rt(migrated):
    return runtime(migrated)
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(record=records, tenant=st.sampled_from([TENANT_A, TENANT_B]))
def test_the_stored_record_preserves_every_mapped_value_but_the_vin(rt, record, tenant):
    kind, attributes = record
    system = f"FICT-RT-{next(SYSTEMS):05d}"
    source = {"sourceRecordKey": f"FICT-KEY-{system}", "entityType": kind, "attributes": attributes}
    view = ingest(rt, tenant, [source], system)
    assert view["counts"] == {"received": 1, "accepted": 1, "rejected": 0, "ambiguous": 0, "duplicate": 0}, view
    (fields, outcome, raw) = rows(rt, tenant, f"SELECT n.fields, n.outcome, r.payload_bytes FROM {SCHEMA}.normalized_record n "
                                              f"JOIN {SCHEMA}.raw_record r ON r.id = n.raw_record_id WHERE n.source_system = %s", (system,))[0]
    back = denormalize(normalize(kind, attributes))
    vin_names = {name for name in back if name == "vin" or name.endswith(".vin")}
    assert outcome == "resolved"
    assert stored_values(kind, fields) == {name: value for name, value in back.items() if name not in vin_names}
    assert bytes(raw) == raw_bytes(source) and json.loads(bytes(raw))["attributes"] == attributes, "the VIN is kept in the raw record only"
