"""Task 6.2: the Entity_Resolver against PostgreSQL (Testcontainers, the image pinned in compose, migrated with
Alembic as the data_readiness role). Checks resolution per entity type, stable Canonical_IDs, versioning, rejection
and ambiguity without an event, the outbox row, and that no raw source identifier reaches a published event.
Needs Docker; nothing is skipped. All identifiers are fictional."""
from __future__ import annotations
import json
import secrets
import pytest
from autoreliance_events import validate_inbound
from app.data_readiness.resolver import (ComponentInstanceRecord, ConfigurationSnapshotRecord, EntityResolver,
                                         SoftwareArtifactRecord, VehicleRecord)
from test_migrations import SCHEMA, TENANT_A, TENANT_B, connect, database, in_tenant, migrated  # noqa: F401 (fixtures)
VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
SOURCE = "FICTIONAL-ERP"
class StaticKeys:
    def __init__(self):
        self.keys = {TENANT_A: secrets.token_bytes(32), TENANT_B: secrets.token_bytes(32)}
    def key(self, tenant_id: str) -> bytes:
        return self.keys[tenant_id]
RESOLVER = EntityResolver(StaticKeys())
def fictional_vin() -> str:
    return "".join(secrets.choice(VIN_ALPHABET) for _ in range(17))
def fictional(label: str) -> str:
    return f"FICT-{label}-{secrets.token_hex(4).upper()}"
def vehicle(vin=None, **overrides) -> VehicleRecord:
    values = {"vin": vin or fictional_vin(), "model_year": 2027, "trim": "FICTIONAL-TRIM", "plant": "FICTIONAL-PLANT",
              "build_date": "2026-11-02"}
    return VehicleRecord(**{**values, **overrides})
def software(ecu=None) -> SoftwareArtifactRecord:
    return SoftwareArtifactRecord(ecu or fictional("ECU"), "1.0.0", fictional("CAL"))
def resolve(db, record, tenant=TENANT_A):
    with connect(db, SCHEMA) as conn:  # autocommit: the resolver's transaction commits on success
        return RESOLVER.resolve(conn, tenant, SOURCE, record)
def outbox_rows(db, tenant=TENANT_A) -> list[tuple]:
    with in_tenant(db, tenant) as conn:
        return conn.execute(f"SELECT id::text, partition_key, payload FROM {SCHEMA}.outbox "
                            "WHERE event_type = 'vehicle.identity.resolved' ORDER BY created_at, id").fetchall()
def event(db, event_id, tenant=TENANT_A) -> dict:
    rows = [r for r in outbox_rows(db, tenant) if r[0] == event_id]
    assert len(rows) == 1
    return rows[0][2]
def count(db, sql, params=(), tenant=TENANT_A) -> int:
    with in_tenant(db, tenant) as conn:
        return conn.execute(sql, params).fetchone()[0]
# ---------------------------------------------------------------------------------------------- per entity type
def test_vehicle_resolution_is_stable_and_versioned(migrated):
    record = vehicle()
    first = resolve(migrated, record)
    assert (first.status, first.entity_type, first.entity_version, first.change) == ("resolved", "vehicle", 1, "created")
    before = len(outbox_rows(migrated))
    again = resolve(migrated, record)
    assert (again.canonical_id, again.entity_version, again.change, again.event_id) == (first.canonical_id, 1, None, None)
    assert resolve(migrated, VehicleRecord(record.vin.lower(), 2027, "FICTIONAL-TRIM", "FICTIONAL-PLANT", "2026-11-02")).change is None
    assert len(outbox_rows(migrated)) == before, "an identical resubmission writes no event"
    changed = resolve(migrated, vehicle(record.vin, trim="FICTIONAL-TRIM-2"))
    assert (changed.canonical_id, changed.entity_version, changed.change) == (first.canonical_id, 2, "updated")
    payload = event(migrated, changed.event_id)["payload"]
    assert payload["attributes"] == {"modelYear": 2027, "trim": "FICTIONAL-TRIM-2", "plant": "FICTIONAL-PLANT", "buildDate": "2026-11-02"}
    assert (payload["canonicalId"], payload["entityVersion"], payload["change"]) == (first.canonical_id, 2, "updated")
    with in_tenant(migrated, TENANT_A) as conn:
        row = conn.execute(f"SELECT row_to_json(v)::text FROM {SCHEMA}.canonical_vehicle v WHERE canonical_id = %s",
                           (first.canonical_id,)).fetchone()[0]
    assert record.vin not in row.upper(), "no raw VIN is stored"
def test_component_instance_resolution_is_stable(migrated):
    record = ComponentInstanceRecord(fictional("PN"), fictional("BATCH"))
    first = resolve(migrated, record)
    assert (first.status, first.entity_type, first.change) == ("resolved", "component-instance", "created")
    assert resolve(migrated, ComponentInstanceRecord(f"  {record.part_number} ", record.supplier_batch)).canonical_id == first.canonical_id
    other = resolve(migrated, ComponentInstanceRecord(record.part_number, fictional("BATCH")))
    assert other.canonical_id != first.canonical_id
    assert event(migrated, first.event_id)["payload"]["attributes"] == {"partNumber": record.part_number,
                                                                        "supplierBatch": record.supplier_batch}
def test_software_artifact_resolution_is_stable(migrated):
    record = software()
    first = resolve(migrated, record)
    assert (first.status, first.entity_type, first.change) == ("resolved", "software-artifact", "created")
    assert resolve(migrated, record).canonical_id == first.canonical_id
    assert event(migrated, first.event_id)["payload"]["attributes"] == {
        "ecu": record.ecu, "firmwareVersion": "1.0.0", "calibrationId": record.calibration_id}
def test_configuration_snapshot_resolves_its_vehicle_and_software_first(migrated):
    car, ecu1, ecu2 = vehicle(), software(), software()
    first = resolve(migrated, ConfigurationSnapshotRecord(car, [ecu1, ecu2], "FICT-EU"))
    assert (first.status, first.entity_type, first.change) == ("resolved", "configuration-snapshot", "created")
    vehicle_id = resolve(migrated, car).canonical_id
    artifact_ids = sorted(resolve(migrated, s).canonical_id for s in (ecu1, ecu2))
    assert [d.canonical_id for d in first.dependencies] == [vehicle_id] + [resolve(migrated, s).canonical_id for s in (ecu1, ecu2)]
    # The order of the installed software does not change the snapshot.
    again = resolve(migrated, ConfigurationSnapshotRecord(car, [ecu2, ecu1], "FICT-EU"))
    assert (again.canonical_id, again.change) == (first.canonical_id, None)
    assert resolve(migrated, ConfigurationSnapshotRecord(car, [ecu1, ecu2], "FICT-NA")).canonical_id != first.canonical_id
    assert event(migrated, first.event_id)["payload"]["attributes"] == {
        "vehicleCanonicalId": vehicle_id, "softwareArtifactCanonicalIds": artifact_ids, "region": "FICT-EU"}
    with in_tenant(migrated, TENANT_A) as conn:
        stored = conn.execute(f"SELECT vehicle_id::text, ecu_set, firmware_set FROM {SCHEMA}.canonical_configuration_snapshot "
                              "WHERE canonical_id = %s", (first.canonical_id,)).fetchone()
    assert stored == (vehicle_id, sorted([ecu1.ecu, ecu2.ecu]), artifact_ids)
def test_the_same_identifiers_in_another_tenant_resolve_to_another_entity(migrated):
    record = vehicle()
    a, b = resolve(migrated, record, TENANT_A), resolve(migrated, record, TENANT_B)
    assert a.canonical_id != b.canonical_id
    assert event(migrated, b.event_id, TENANT_B)["tenantId"] == TENANT_B
    assert count(migrated, f"SELECT count(*) FROM {SCHEMA}.canonical_vehicle WHERE canonical_id = %s", (b.canonical_id,)) == 0
def test_a_transaction_bound_to_another_tenant_is_refused(migrated):
    with in_tenant(migrated, TENANT_B) as conn:
        with pytest.raises(ValueError, match="another tenant"):
            RESOLVER.resolve(conn, TENANT_A, SOURCE, vehicle())
# ---------------------------------------------------------------------------------------------- rejection, ambiguity
def test_rejected_records_store_a_reason_and_write_no_event(migrated):
    before = len(outbox_rows(migrated))
    vin = fictional_vin()
    cases = [(vehicle(vin=vin[:16] + "I"), "malformed-identifier:vin"),
             (vehicle(vin=vin, build_date=None), "missing-attribute:buildDate"),
             (ComponentInstanceRecord(None, fictional("BATCH")), "missing-identifier:partNumber"),
             (ConfigurationSnapshotRecord(vehicle(vin=vin), [], "FICT-EU"), "missing-identifier:software")]
    for record, reason in cases:
        result = resolve(migrated, record)
        assert (result.status, result.reason, result.canonical_id, result.event_id) == ("rejected", reason, None, None)
        with in_tenant(migrated, TENANT_A) as conn:
            issue = conn.execute(f"SELECT status, reason, source_system, row_to_json(i)::text FROM {SCHEMA}.identity_resolution_issue i "
                                 "WHERE id = %s", (result.issue_id,)).fetchone()
        assert issue[:3] == ("rejected", reason, SOURCE)
        assert vin not in issue[3] and vin[:16] not in issue[3], "the issue row holds no raw identifier"
    assert len(outbox_rows(migrated)) == before
    assert resolve(migrated, vehicle(vin=vin)).change == "created", "a rejected snapshot created no vehicle"
def test_a_record_matching_two_entities_is_ambiguous_and_writes_no_event(migrated):
    vin1, vin2 = fictional_vin(), fictional_vin()
    one, two = resolve(migrated, vehicle(vin1)), resolve(migrated, vehicle(vin2))
    before = len(outbox_rows(migrated))
    result = resolve(migrated, vehicle(vin1, aliases=(vin2,)))
    assert (result.status, result.reason, result.event_id) == ("ambiguous", "multiple-matches", None)
    assert result.candidates == tuple(sorted([one.canonical_id, two.canonical_id]))
    with in_tenant(migrated, TENANT_A) as conn:
        issue = conn.execute(f"SELECT status, candidate_canonical_ids, jsonb_array_length(identifier_hashes), resolved_at "
                             f"FROM {SCHEMA}.identity_resolution_issue WHERE id = %s", (result.issue_id,)).fetchone()
    assert issue == ("ambiguous", list(result.candidates), 2, None)
    # A snapshot whose vehicle is ambiguous is withheld too.
    snapshot = resolve(migrated, ConfigurationSnapshotRecord(vehicle(vin1, aliases=(vin2,)), [software()], "FICT-EU"))
    assert (snapshot.status, snapshot.reason, snapshot.event_id) == ("ambiguous", "ambiguous-dependency:vehicle", None)
    assert len(outbox_rows(migrated)) == before + 1, "only the snapshot's new software artifact was published"
def test_an_alias_resolves_to_the_existing_entity_and_is_remembered(migrated):
    old_vin, new_vin = fictional_vin(), fictional_vin()
    original = resolve(migrated, vehicle(old_vin))
    via_alias = resolve(migrated, vehicle(new_vin, aliases=(old_vin,)))
    assert via_alias.canonical_id == original.canonical_id
    assert resolve(migrated, vehicle(new_vin)).canonical_id == original.canonical_id
# ---------------------------------------------------------------------------------------------- the published event
def test_outbox_rows_are_valid_events_without_raw_identifiers(migrated):
    vin, ecu, cal = fictional_vin(), fictional("ECU"), fictional("CAL")
    car = vehicle(vin)
    result = resolve(migrated, ConfigurationSnapshotRecord(car, [SoftwareArtifactRecord(ecu, "9.9.9", cal)], "FICT-EU"))
    ids = [d.event_id for d in result.dependencies] + [result.event_id]
    rows = {r[0]: r for r in outbox_rows(migrated)}
    with in_tenant(migrated, TENANT_A) as conn:  # no published value may equal any hash the resolver stored
        stored_hashes = {r[0] for r in conn.execute(f"SELECT identifier_hash FROM {SCHEMA}.identity_alias")}
        stored_hashes |= {r[0] for r in conn.execute(f"SELECT vin_hash FROM {SCHEMA}.canonical_vehicle")}
    assert stored_hashes
    for event_id in ids:
        _, partition_key, payload = rows[event_id]
        text = json.dumps(payload)
        inbound = validate_inbound(text.encode("utf-8"))
        assert inbound.status.name == "VALID", inbound
        assert payload["eventId"] == event_id and payload["tenantId"] == TENANT_A
        assert partition_key == f"{TENANT_A}:{payload['payload']['canonicalId']}"
        assert vin not in text.upper(), "the VIN is never published"
        assert not any(h in text for h in stored_hashes), "no identifier hash is published"
    snapshot = rows[result.event_id][2]["payload"]
    assert set(snapshot["attributes"]) == {"vehicleCanonicalId", "softwareArtifactCanonicalIds", "region"}
    assert ecu not in json.dumps(snapshot) and cal not in json.dumps(snapshot), "the snapshot references software by Canonical_ID only"
