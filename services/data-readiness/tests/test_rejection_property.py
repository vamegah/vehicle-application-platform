"""Task 6.5 property test (Hypothesis, 100 examples): the real EntityResolver on the PostgreSQL image of
platform/docker-compose.yml, migrated with Alembic as the data_readiness role (fixtures of test_migrations). No
broker is involved. Each example takes one to four fictional records, in either seed tenant, and breaks exactly one
required field of each (missing, or malformed in one of several ways; for snapshots also an empty or duplicated
software list). Every broken record must be rejected with a stored reason that names the field and not its value, and
must publish no event or create any canonical or alias row. A valid record submitted afterwards still resolves as
created, version 1 (a rejection leaves no state). Needs Docker. All data is fictional."""
from __future__ import annotations
# Feature: autoreliance-phase1-foundation-release-wedge, Property 3: Missing or malformed identifiers are rejected without publication
import itertools
import secrets
from datetime import datetime
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from app.data_readiness.resolver import (ComponentInstanceRecord, ConfigurationSnapshotRecord, EntityResolver,
                                         SoftwareArtifactRecord, VehicleRecord)
from test_migrations import SCHEMA, TENANT_A, TENANT_B, connect, database, in_tenant, migrated  # noqa: F401 (fixtures)
SOURCE = "FICTIONAL-ERP"
MARKER = "SECRETMARK"
VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
VEHICLE, COMPONENT, SOFTWARE, SNAPSHOT = "vehicle", "component-instance", "software-artifact", "configuration-snapshot"
EXAMPLES = itertools.count(1)
UNSET = object()  # a snapshot argument left at its valid default (None is a value under test)
COUNTED = ["canonical_vehicle", "canonical_component_instance", "canonical_software_artifact",
           "canonical_configuration_snapshot", "identity_alias"]
# kind -> (record attribute, name in reason codes, reason category, maximum length or None)
FIELDS = {
    VEHICLE: [("vin", "vin", "identifier", 17), ("model_year", "modelYear", "attribute", None), ("trim", "trim", "attribute", 64),
              ("plant", "plant", "attribute", 64), ("build_date", "buildDate", "attribute", None)],
    COMPONENT: [("part_number", "partNumber", "identifier", 64), ("supplier_batch", "supplierBatch", "identifier", 64)],
    SOFTWARE: [("ecu", "ecu", "identifier", 64), ("firmware_version", "firmwareVersion", "identifier", 64),
               ("calibration_id", "calibrationId", "identifier", 64)],
}
SENSITIVE = {VEHICLE: ["vin"], COMPONENT: ["part_number", "supplier_batch"], SOFTWARE: ["ecu", "calibration_id"]}
class Keys:
    def __init__(self):
        self._keys: dict[str, bytes] = {}
    def key(self, tenant_id: str) -> bytes:
        return self._keys.setdefault(tenant_id, secrets.token_bytes(32))
RESOLVER = EntityResolver(Keys())
# ------------------------------------------------------------------------------------------------ bad values
letters = st.text(alphabet=VIN_ALPHABET, max_size=6)
unprintable = st.builds(lambda a, c, b: f"{MARKER}{a}{c}{b}", letters, st.sampled_from(["\x00", "\x07", "\x7f", "\u200b", "\x1b"]), letters)
non_text = st.one_of(st.integers(), st.booleans(), st.floats(allow_nan=False), st.lists(st.integers(), max_size=2),
                     st.dictionaries(st.text(max_size=2), st.integers(), max_size=1))
def too_long(limit: int):
    return letters.map(lambda a: (MARKER + a).ljust(limit + 1, "X"))
def text_malformed(limit: int):
    return st.one_of(non_text, unprintable, too_long(limit))
vin_malformed = st.one_of(
    st.builds(lambda v, i, c: v[:i] + c + v[i + 1:], st.text(alphabet=VIN_ALPHABET, min_size=17, max_size=17), st.integers(0, 16),
              st.sampled_from(list("IOQ-!_.#"))),
    st.text(alphabet=VIN_ALPHABET, min_size=1, max_size=16), st.text(alphabet=VIN_ALPHABET, min_size=18, max_size=30),
    non_text, unprintable)
year_malformed = st.one_of(st.integers(max_value=1989), st.integers(min_value=2101), st.booleans(), st.floats(allow_nan=False),
                           st.text(max_size=6))
date_malformed = st.one_of(
    st.sampled_from(["20261102", "2026-02-30", "2026-13-01", "2026-1-2", "0000-01-01", "2026-11-02T00:00:00", 20261102,
                     datetime(2026, 11, 2)]),
    st.integers(1000, 9999).map(lambda y: f"{y}-02-30"), st.integers(1000, 9999).map(lambda y: f"{y}-00-10"))
MISSING_TEXT = st.sampled_from([None, "", "   ", "\t\n"])
def bad_value(field: tuple, mode: str):
    name, _, _, limit = field
    if mode == "missing":
        return st.just(None) if name == "model_year" else MISSING_TEXT
    special = {"vin": vin_malformed, "model_year": year_malformed, "build_date": date_malformed}
    return special[name] if name in special else text_malformed(limit)
def field_break(kind: str):
    return st.sampled_from(FIELDS[kind]).flatmap(lambda f: st.sampled_from(["missing", "malformed"]).flatmap(
        lambda mode: bad_value(f, mode).map(lambda v: (f, mode, v))))
ALIASES = {VEHICLE: vin_malformed, COMPONENT: st.sampled_from(["x", 5, ("A",), ("A", "B", "C")]),
           SOFTWARE: st.sampled_from(["x", 5, ("A",), ("A", "B")])}
@st.composite
def specs(draw):
    kind = draw(st.sampled_from([VEHICLE, COMPONENT, SOFTWARE, SNAPSHOT]))
    if kind != SNAPSHOT:
        if draw(st.integers(0, 6)) == 0:
            return {"kind": kind, "field": None, "value": draw(ALIASES[kind])}
        field, mode, value = draw(field_break(kind))
        return {"kind": kind, "field": field, "mode": mode, "value": value}
    variant = draw(st.sampled_from(["vehicle-field", "vehicle", "software-list", "software-item", "software-field",
                                    "duplicate-ecu", "region"]))
    n = draw(st.integers(2 if variant == "duplicate-ecu" else 1, 3))
    spec = {"kind": kind, "variant": variant, "n": n, "index": draw(st.integers(0, n - 1))}
    if variant == "vehicle-field":
        spec["field"], spec["mode"], spec["value"] = draw(field_break(VEHICLE))
    elif variant == "software-field":
        spec["field"], spec["mode"], spec["value"] = draw(field_break(SOFTWARE))
    elif variant == "vehicle":
        spec["value"] = draw(st.sampled_from([None, "VIN", 5, ("A",)]))
    elif variant == "software-list":
        spec["value"] = draw(st.sampled_from([None, [], (), "x", 5, {}, ""]))
    elif variant == "software-item":
        spec["value"] = draw(st.sampled_from(["x", 5, None, ("A", "B", "C")]))
    elif variant == "region":
        spec["mode"] = draw(st.sampled_from(["missing", "malformed"]))
        spec["value"] = draw(MISSING_TEXT if spec["mode"] == "missing" else text_malformed(32))
    return spec
# ------------------------------------------------------------------------------------------------ records
def valid_values(kind: str, nonce: str) -> dict:
    if kind == VEHICLE:
        return {"vin": "".join(secrets.choice(VIN_ALPHABET) for _ in range(17)), "model_year": 2027, "trim": "FICTIONAL-TRIM",
                "plant": "FICTIONAL-PLANT", "build_date": "2026-11-02"}
    if kind == COMPONENT:
        return {"part_number": f"FICT-PN-{nonce}", "supplier_batch": f"FICT-BATCH-{nonce}"}
    return {"ecu": f"FICT-ECU-{nonce}", "firmware_version": "1.0.0", "calibration_id": f"FICT-CAL-{nonce}"}
def make(kind: str, values: dict, aliases: tuple = ()):
    return {VEHICLE: VehicleRecord, COMPONENT: ComponentInstanceRecord, SOFTWARE: SoftwareArtifactRecord}[kind](**values, aliases=aliases)
def reason(mode: str, category: str, name: str) -> str:
    return f"{mode}-{category}:{name}"
def build(spec: dict, nonce: str):
    """(valid record, broken record, expected reason, entity type, values that must never be stored)."""
    kind = spec["kind"]
    if kind != SNAPSHOT:
        values = valid_values(kind, nonce)
        sensitive = [values[k] for k in SENSITIVE[kind]]
        if spec["field"] is None:
            return make(kind, values), make(kind, values, (spec["value"],)), "malformed-identifier:aliases[0]", kind, sensitive
        _, camel, category, _ = spec["field"]
        broken = make(kind, {**values, spec["field"][0]: spec["value"]})
        return make(kind, values), broken, reason(spec["mode"], category, camel), kind, sensitive
    vehicle_values = valid_values(VEHICLE, nonce)
    software_values = [valid_values(SOFTWARE, f"{nonce}-{i}") for i in range(spec["n"])]
    sensitive = [vehicle_values["vin"]] + [v[k] for v in software_values for k in SENSITIVE[SOFTWARE]]
    def snapshot(vehicle=UNSET, software=UNSET, region="FICT-EU"):
        return ConfigurationSnapshotRecord(make(VEHICLE, vehicle_values) if vehicle is UNSET else vehicle,
                                           [make(SOFTWARE, v) for v in software_values] if software is UNSET else software, region)
    valid, variant, i, value = snapshot(), spec["variant"], spec["index"], spec.get("value")
    items = [make(SOFTWARE, v) for v in software_values]
    if variant == "vehicle-field":
        _, camel, category, _ = spec["field"]
        broken = snapshot(vehicle=make(VEHICLE, {**vehicle_values, spec["field"][0]: value}))
        expected = reason(spec["mode"], category, f"vehicle.{camel}")
    elif variant == "vehicle":
        broken, expected = snapshot(vehicle=value), reason("missing" if value is None else "malformed", "identifier", "vehicle")
    elif variant == "software-list":
        empty = value is None or (isinstance(value, (list, tuple)) and not value)
        broken, expected = snapshot(software=value), reason("missing" if empty else "malformed", "identifier", "software")
    elif variant == "software-item":
        broken, expected = snapshot(software=items[:i] + [value] + items[i + 1:]), reason("malformed", "identifier", f"software[{i}]")
    elif variant == "software-field":
        _, camel, category, _ = spec["field"]
        items[i] = make(SOFTWARE, {**software_values[i], spec["field"][0]: value})
        broken, expected = snapshot(software=items), reason(spec["mode"], category, f"software[{i}].{camel}")
    elif variant == "duplicate-ecu":
        items[1] = make(SOFTWARE, {**software_values[1], "ecu": software_values[0]["ecu"]})
        broken, expected = snapshot(software=items), "conflicting-identifier:software[1].ecu"
    else:
        broken, expected = snapshot(region=value), reason(spec["mode"], "identifier", "region")
    return valid, broken, expected, SNAPSHOT, sensitive
# ------------------------------------------------------------------------------------------------ observation
def counts(db, tenant: str) -> dict:
    with in_tenant(db, tenant) as conn:
        found = {t: conn.execute(f"SELECT count(*) FROM {SCHEMA}.{t}").fetchone()[0] for t in COUNTED}
        found["events"] = conn.execute(f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = 'vehicle.identity.resolved'").fetchone()[0]
        found["issues"] = conn.execute(f"SELECT count(*) FROM {SCHEMA}.identity_resolution_issue").fetchone()[0]
        return found
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(items=st.lists(st.tuples(st.sampled_from([TENANT_A, TENANT_B]), specs()), min_size=1, max_size=4))
def test_missing_or_malformed_identifiers_are_rejected_without_publication(migrated, items):
    example = next(EXAMPLES)
    valid_after = []
    with connect(migrated, SCHEMA) as conn:
        for position, (tenant, spec) in enumerate(items):
            valid, broken, expected, entity_type, sensitive = build(spec, f"{example:04d}{position}{secrets.token_hex(3).upper()}")
            before = counts(migrated, tenant)
            result = RESOLVER.resolve(conn, tenant, SOURCE, broken)
            assert (result.status, result.reason, result.entity_type) == ("rejected", expected, entity_type), (spec, result)
            assert (result.canonical_id, result.event_id, result.entity_version, result.change, result.dependencies) == (None, None, None, None, ())
            after = counts(migrated, tenant)
            assert after.pop("issues") == before.pop("issues") + 1, "exactly one rejection is stored"
            assert after == before, "no event, canonical row, or alias is created"
            other = TENANT_B if tenant == TENANT_A else TENANT_A
            with in_tenant(migrated, tenant) as db:
                issue = db.execute(f"SELECT status, reason, source_system, entity_type, identifier_hashes, candidate_canonical_ids, "
                                   f"resolved_at, row_to_json(i)::text FROM {SCHEMA}.identity_resolution_issue i WHERE id = %s",
                                   (result.issue_id,)).fetchone()
            assert issue[:7] == ("rejected", expected, SOURCE, entity_type, [], [], None), issue
            text = issue[7]
            assert MARKER not in text, "the reason names the field, never its value"
            for value in sensitive:
                assert value not in text and value.upper() not in text.upper(), "no raw identifier is stored in the issue"
            with in_tenant(migrated, other) as db:
                assert db.execute(f"SELECT count(*) FROM {SCHEMA}.identity_resolution_issue WHERE id = %s",
                                  (result.issue_id,)).fetchone()[0] == 0, "the other tenant cannot see the issue"
            valid_after.append((tenant, valid))
        # A rejection leaves no state: the valid record resolves as new, with every dependency new too.
        for tenant, valid in valid_after:
            result = RESOLVER.resolve(conn, tenant, SOURCE, valid)
            assert (result.status, result.change, result.entity_version) == ("resolved", "created", 1), result
            assert all(d.change == "created" and d.entity_version == 1 for d in result.dependencies), result.dependencies
