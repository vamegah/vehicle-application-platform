"""Task 6.6 property test (Hypothesis, 100 examples): the real EntityResolver on the PostgreSQL image of
platform/docker-compose.yml, migrated with Alembic as the data_readiness role (fixtures of test_migrations). No
broker is involved. Each example creates two to four fictional entities of one type (some with an alias identifier
set), then submits a record whose identifier sets match two or more of them, once to three times; for snapshots the
vehicle or one installed software artifact is the ambiguous part. Every such record must be flagged ambiguous with
the matched Canonical_IDs as candidates and publish no event; no existing entity changes; the stored issue holds
hashes, never raw identifiers. Resolving each original entity again still returns its Canonical_ID unchanged.
Phase 1 has no operator step that resolves an ambiguity, so only the withholding is tested. Needs Docker. All data
is fictional."""
from __future__ import annotations
# Feature: autoreliance-phase1-foundation-release-wedge, Property 4: Ambiguous matches withhold publication
import secrets
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from app.data_readiness.resolver import (ComponentInstanceRecord, ConfigurationSnapshotRecord, EntityResolver,
                                         SoftwareArtifactRecord, VehicleRecord)
from test_migrations import SCHEMA, TENANT_A, TENANT_B, connect, database, in_tenant, migrated  # noqa: F401 (fixtures)
SOURCE = "FICTIONAL-ERP"
VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
VEHICLE, COMPONENT, SOFTWARE, SNAPSHOT = "vehicle", "component-instance", "software-artifact", "configuration-snapshot"
ENTITY_KIND = {VEHICLE: VEHICLE, COMPONENT: COMPONENT, SOFTWARE: SOFTWARE, "snapshot-vehicle": VEHICLE, "snapshot-software": SOFTWARE}
COUNTED = ["canonical_vehicle", "canonical_component_instance", "canonical_software_artifact",
           "canonical_configuration_snapshot", "identity_alias"]
class Keys:
    def __init__(self):
        self._keys: dict[str, bytes] = {}
    def key(self, tenant_id: str) -> bytes:
        return self._keys.setdefault(tenant_id, secrets.token_bytes(32))
RESOLVER = EntityResolver(Keys())
# ------------------------------------------------------------------------------------------------ scenarios
@st.composite
def scenarios(draw):
    kind = draw(st.sampled_from([VEHICLE, COMPONENT, SOFTWARE, "snapshot-vehicle", "snapshot-software"]))
    n = draw(st.integers(2, 4))
    spec = {"kind": kind, "tenant": draw(st.sampled_from([TENANT_A, TENANT_B])), "n": n,
            "has_alias": draw(st.lists(st.booleans(), min_size=n, max_size=n)),
            "chosen": draw(st.lists(st.integers(0, n - 1), min_size=2, max_size=n, unique=True)),
            "extras": draw(st.integers(0, 2)), "duplicate": draw(st.booleans()), "pad": draw(st.integers(0, 3)),
            "lower": draw(st.booleans()), "repeats": draw(st.integers(1, 3)), "shuffle": draw(st.randoms(use_true_random=False)),
            "items": draw(st.integers(1, 3))}
    spec["use_alias"] = [draw(st.booleans()) for _ in spec["chosen"]]
    spec["index"] = draw(st.integers(0, spec["items"] - 1))
    return spec
def new_set(entity_kind: str) -> tuple:
    token = secrets.token_hex(4).upper()
    if entity_kind == VEHICLE:
        return ("".join(secrets.choice(VIN_ALPHABET) for _ in range(17)),)
    if entity_kind == COMPONENT:
        return (f"FICT-PN-{token}", f"FICT-BATCH-{token}")
    return (f"FICT-ECU-{token}", "1.0.0", f"FICT-CAL-{token}")
def make(entity_kind: str, primary: tuple, aliases: tuple = ()):
    if entity_kind == VEHICLE:
        return VehicleRecord(primary[0], 2027, "FICTIONAL-TRIM", "FICTIONAL-PLANT", "2026-11-02", tuple(a[0] for a in aliases))
    if entity_kind == COMPONENT:
        return ComponentInstanceRecord(*primary, aliases=tuple(aliases))
    return SoftwareArtifactRecord(*primary, aliases=tuple(aliases))
def surface(entity_kind: str, identifiers: tuple, pad: int, lower: bool) -> tuple:
    if entity_kind == VEHICLE:
        return (" " * (pad & 1) + (identifiers[0].lower() if lower else identifiers[0]) + " " * (pad >> 1),)
    return tuple(" " * (pad & 1) + x + " " * (pad >> 1) for x in identifiers)
def normalized(entity_kind: str, identifiers: tuple) -> tuple:
    return (identifiers[0].strip().upper(),) if entity_kind == VEHICLE else tuple(x.strip() for x in identifiers)
# ------------------------------------------------------------------------------------------------ observation
def counts(db, tenant: str) -> dict:
    with in_tenant(db, tenant) as conn:
        found = {t: conn.execute(f"SELECT count(*) FROM {SCHEMA}.{t}").fetchone()[0] for t in COUNTED}
        events = f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = 'vehicle.identity.resolved'"
        found["events"] = conn.execute(events).fetchone()[0]
        found["snapshot_events"] = conn.execute(events + " AND payload->'payload'->>'entityType' = 'configuration-snapshot'").fetchone()[0]
        found["issues"] = conn.execute(f"SELECT count(*) FROM {SCHEMA}.identity_resolution_issue").fetchone()[0]
        return found
def issue_row(db, tenant: str, issue_id: str):
    with in_tenant(db, tenant) as conn:
        return conn.execute(
            f"SELECT status, reason, source_system, entity_type, identifier_hashes, candidate_canonical_ids, resolved_at, "
            f"row_to_json(i)::text FROM {SCHEMA}.identity_resolution_issue i WHERE id = %s", (issue_id,)).fetchone()
def assert_ambiguous_issue(db, tenant, spec_kind, issue_id, expected_sets, candidates, secrets_in_issue):
    status, reason, source, entity_type, hashes, stored_candidates, resolved_at, text = issue_row(db, tenant, issue_id)
    assert (status, reason, source, entity_type, resolved_at) == ("ambiguous", "multiple-matches", SOURCE, spec_kind, None)
    assert stored_candidates == list(candidates)
    assert sorted(hashes) == sorted(RESOLVER.identifier_hash(tenant, spec_kind, s) for s in expected_sets), "one hash per distinct set"
    for value in secrets_in_issue:
        assert value not in text and value.upper() not in text.upper(), "no raw identifier is stored in the issue"
    other = TENANT_B if tenant == TENANT_A else TENANT_A
    with in_tenant(db, other) as conn:
        assert conn.execute(f"SELECT count(*) FROM {SCHEMA}.identity_resolution_issue WHERE id = %s", (issue_id,)).fetchone()[0] == 0
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(items=st.lists(scenarios(), min_size=1, max_size=2))
def test_a_record_matching_several_entities_is_ambiguous_and_publishes_nothing(migrated, items):
    vins: list[str] = []
    with connect(migrated, SCHEMA) as conn:
        for spec in items:
            tenant, kind = spec["tenant"], spec["kind"]
            ek = ENTITY_KIND[kind]
            primaries = [new_set(ek) for _ in range(spec["n"])]
            aliases = [new_set(ek) if spec["has_alias"][i] else None for i in range(spec["n"])]
            originals = []
            for i in range(spec["n"]):
                record = make(ek, primaries[i], (aliases[i],) if aliases[i] else ())
                created = RESOLVER.resolve(conn, tenant, SOURCE, record)
                assert (created.status, created.change, created.entity_version) == ("resolved", "created", 1), created
                originals.append((record, created.canonical_id))
            # The ambiguous record: the identifier sets of the chosen entities (primary or alias), brand-new sets, a repeat.
            sets = [aliases[i] if use_alias and aliases[i] else primaries[i] for i, use_alias in zip(spec["chosen"], spec["use_alias"])]
            sets += [new_set(ek) for _ in range(spec["extras"])]
            if spec["duplicate"]:
                sets.append(sets[0])
            spec["shuffle"].shuffle(sets)
            shown = [surface(ek, s, spec["pad"], spec["lower"]) for s in sets]
            expected_sets = {normalized(ek, s) for s in sets}
            candidates = tuple(sorted(originals[i][1] for i in spec["chosen"]))
            vins += [s[0] for s in primaries + [a for a in aliases if a] + sets] if ek == VEHICLE else []
            all_values = [x for s in primaries + [a for a in aliases if a] + sets for x in s if x != "1.0.0"]
            ambiguous = make(ek, shown[0], tuple(shown[1:]))
            if kind == "snapshot-vehicle":
                fresh = new_set(SOFTWARE)
                record = ConfigurationSnapshotRecord(ambiguous, [make(SOFTWARE, fresh)], "FICT-EU")
                name = "vehicle"
            elif kind == "snapshot-software":
                fresh_vehicle = new_set(VEHICLE)
                vins.append(fresh_vehicle[0])
                software = [make(SOFTWARE, new_set(SOFTWARE)) for _ in range(spec["items"])]
                software[spec["index"]] = ambiguous
                record = ConfigurationSnapshotRecord(make(VEHICLE, fresh_vehicle), software, "FICT-EU")
                name = f"software[{spec['index']}]"
            else:
                record, name = ambiguous, None
            for _ in range(spec["repeats"]):
                before = counts(migrated, tenant)
                result = RESOLVER.resolve(conn, tenant, SOURCE, record)
                after = counts(migrated, tenant)
                assert (result.canonical_id, result.event_id, result.entity_version, result.change) == (None, None, None, None), result
                assert result.status == "ambiguous" and result.entity_type == (SNAPSHOT if name else kind), result
                if name is None:
                    assert (result.reason, result.candidates) == ("multiple-matches", candidates)
                    assert after.pop("issues") == before.pop("issues") + 1, "exactly one ambiguity is stored"
                    assert after == before, "no event, canonical row, or alias is created or changed"
                    assert_ambiguous_issue(migrated, tenant, ek, result.issue_id, expected_sets, candidates, all_values)
                    continue
                # A snapshot is withheld; its unambiguous parts are legitimate entities and publish as usual.
                assert result.reason == f"ambiguous-dependency:{name}" and result.candidates == (), result
                bad = [d for d in result.dependencies if d.status != "resolved"]
                assert len(bad) == 1 and bad[0].reason == "multiple-matches" and bad[0].candidates == candidates, result.dependencies
                made = [d for d in result.dependencies if d.status == "resolved" and d.change is not None]
                assert all(d.change == "created" for d in made)
                assert after["issues"] == before["issues"] + 2, "the ambiguous part and the snapshot are each stored"
                assert after["canonical_configuration_snapshot"] == before["canonical_configuration_snapshot"]
                assert after["snapshot_events"] == before["snapshot_events"], "no snapshot event"
                assert after["events"] == before["events"] + len(made)
                assert after["identity_alias"] == before["identity_alias"] + len(made)
                new_entities = sum(after[t] - before[t] for t in COUNTED[:3])
                assert new_entities == len(made)
                assert_ambiguous_issue(migrated, tenant, ek, bad[0].issue_id, expected_sets, candidates, all_values)
                status, reason, _, entity_type, hashes, stored_candidates, resolved_at, text = issue_row(migrated, tenant, result.issue_id)
                assert (status, reason, entity_type, hashes, stored_candidates, resolved_at) == (
                    "ambiguous", f"ambiguous-dependency:{name}", SNAPSHOT, [], [], None)
                assert not any(v in text for v in all_values)
            # Ambiguity corrupted nothing: every original entity still resolves to its Canonical_ID, unchanged.
            for record, canonical_id in originals:
                again = RESOLVER.resolve(conn, tenant, SOURCE, record)
                assert (again.status, again.canonical_id, again.entity_version, again.change, again.event_id) == (
                    "resolved", canonical_id, 1, None, None), again
    # No raw VIN reaches any published event.
    for tenant in {spec["tenant"] for spec in items}:
        with in_tenant(migrated, tenant) as db:
            for vin in {v.strip().upper() for v in vins}:
                assert db.execute(f"SELECT count(*) FROM {SCHEMA}.outbox WHERE position(%s in upper(payload::text)) > 0",
                                  (vin,)).fetchone()[0] == 0, "a VIN was published"
