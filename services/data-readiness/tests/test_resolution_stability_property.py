"""Task 6.3 property test (Hypothesis, 100 examples): the real EntityResolver on the PostgreSQL image of
platform/docker-compose.yml, migrated with Alembic as the data_readiness role (fixtures of test_migrations). No
broker is involved. Each example generates fresh fictional identities of all four entity types, submits each one to
one or both seed tenants one to four times in shuffled order, varying only the surface form (VIN case, surrounding
whitespace, the order of a snapshot's installed software) and, for vehicles, the descriptive attributes. It then
replays the same submissions in reverse order in a fresh tenant pair. Needs Docker."""
from __future__ import annotations
# Feature: autoreliance-phase1-foundation-release-wedge, Property 1: Entity resolution is stable under repetition
import itertools
import secrets
import uuid
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from app.data_readiness.resolver import (ComponentInstanceRecord, ConfigurationSnapshotRecord, EntityResolver,
                                         SoftwareArtifactRecord, VehicleRecord)
from test_migrations import SCHEMA, TENANT_A, TENANT_B, connect, database, in_tenant, migrated  # noqa: F401 (fixtures)
SOURCE = "FICTIONAL-ERP"
VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
TABLES = {"vehicle": "canonical_vehicle", "component-instance": "canonical_component_instance",
          "software-artifact": "canonical_software_artifact", "configuration-snapshot": "canonical_configuration_snapshot"}
EXAMPLES = itertools.count(1)
class Keys:
    """A random 32-byte identity key per tenant, created on first use (any tenant UUID)."""
    def __init__(self):
        self._keys: dict[str, bytes] = {}
    def key(self, tenant_id: str) -> bytes:
        return self._keys.setdefault(tenant_id, secrets.token_bytes(32))
RESOLVER = EntityResolver(Keys())
def surface(text: str, pad: int, lower: bool = False) -> str:
    value = text.lower() if lower else text
    return " " * (pad & 1) + value + " " * (pad >> 1)
@st.composite
def scenario(draw):
    """Identities and a shuffled list of submissions: (tenant slot, kind, identity index, variant)."""
    n_vehicles = draw(st.integers(1, 3))
    n_components = draw(st.integers(1, 3))
    n_software = draw(st.integers(1, 3))
    snapshots = draw(st.lists(st.tuples(st.integers(0, n_vehicles - 1),
                                        st.lists(st.booleans(), min_size=n_software, max_size=n_software).filter(any),
                                        st.sampled_from(["FICT-EU", "FICT-NA"])), max_size=2, unique_by=lambda s: (s[0], tuple(s[1]), s[2])))
    identities = [("vehicle", i) for i in range(n_vehicles)] + [("component-instance", i) for i in range(n_components)] + \
                 [("software-artifact", i) for i in range(n_software)] + [("configuration-snapshot", i) for i in range(len(snapshots))]
    submissions = []
    for kind, index in identities:
        for slot in draw(st.sampled_from([(0,), (1,), (0, 1)])):
            for _ in range(draw(st.integers(1, 4))):
                variant = draw(st.fixed_dictionaries({"pad": st.integers(0, 3), "lower": st.booleans(),
                                                      "trim": st.sampled_from(["FICTIONAL-TRIM-1", "FICTIONAL-TRIM-2"]),
                                                      "reverse": st.booleans()}))
                submissions.append((slot, kind, index, variant))
    order = draw(st.permutations(range(len(submissions))))
    return {"vehicles": n_vehicles, "components": n_components, "software": n_software, "snapshots": snapshots,
            "submissions": [submissions[i] for i in order]}
def records(example: int, s: dict):
    """Record builders for the example's fresh identities; each takes a surface variant."""
    nonce = f"{example:04d}{secrets.token_hex(3).upper()}"
    vins = ["".join(secrets.choice(VIN_ALPHABET) for _ in range(17)) for _ in range(s["vehicles"])]
    def vehicle(i, v):
        return VehicleRecord(surface(vins[i], v["pad"], v["lower"]), 2027, v["trim"], "FICTIONAL-PLANT", "2026-11-02")
    def component(i, v):
        return ComponentInstanceRecord(surface(f"FICT-PN-{nonce}-{i}", v["pad"]), surface(f"FICT-BATCH-{nonce}-{i}", v["pad"] >> 1))
    def software(i, v):
        return SoftwareArtifactRecord(surface(f"FICT-ECU-{nonce}-{i}", v["pad"]), "1.0.0", f"FICT-CAL-{nonce}-{i}")
    def snapshot(i, v):
        vehicle_index, installed, region = s["snapshots"][i]
        items = [software(j, v) for j, on in enumerate(installed) if on]
        return ConfigurationSnapshotRecord(vehicle(vehicle_index, v), items[::-1] if v["reverse"] else items, surface(region, v["pad"]))
    return {"vehicle": vehicle, "component-instance": component, "software-artifact": software, "configuration-snapshot": snapshot,
            "snapshots": s["snapshots"]}
def run(db, tenants: tuple[str, str], builders: dict, submissions: list) -> tuple[dict, list]:
    """Resolve every submission; return {(slot, kind, index): {canonical ids}} and every resolution (with dependencies)."""
    seen: dict[tuple, set] = {}
    results = []
    with connect(db, SCHEMA) as conn:
        for slot, kind, index, variant in submissions:
            result = RESOLVER.resolve(conn, tenants[slot], SOURCE, builders[kind](index, variant))
            assert result.status == "resolved", result
            seen.setdefault((slot, kind, index), set()).add(result.canonical_id)
            if kind == "configuration-snapshot":  # its vehicle and software resolve to the same IDs as when submitted alone
                vehicle_index, installed, _ = builders["snapshots"][index]
                software = [j for j, on in enumerate(installed) if on]
                keys = [("vehicle", vehicle_index)] + [("software-artifact", j) for j in (software[::-1] if variant["reverse"] else software)]
                assert len(keys) == len(result.dependencies)
                for (dep_kind, dep_index), dep in zip(keys, result.dependencies):
                    seen.setdefault((slot, dep_kind, dep_index), set()).add(dep.canonical_id)
            results.append((slot, result))
            results.extend((slot, d) for d in result.dependencies)
    return seen, results
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(s=scenario())
def test_resolving_the_same_identifiers_again_returns_the_same_canonical_id(migrated, s):
    builders = records(next(EXAMPLES), s)
    seen, results = run(migrated, (TENANT_A, TENANT_B), builders, s["submissions"])
    # Stable: one Canonical_ID per (tenant, identity), however often and in whatever surface form it was submitted.
    assert all(len(ids) == 1 for ids in seen.values()), seen
    ids = {key: next(iter(v)) for key, v in seen.items()}
    # Distinct: other identifiers, or the same identifiers in the other tenant, never share a Canonical_ID.
    assert len(set(ids.values())) == len(ids)
    # One row per entity, and one event per creation or attribute change (none for an identical resubmission).
    tenants = (TENANT_A, TENANT_B)
    for (slot, kind, _), canonical_id in ids.items():
        with in_tenant(migrated, tenants[slot]) as conn:
            assert conn.execute(f"SELECT count(*) FROM {SCHEMA}.{TABLES[kind]} WHERE canonical_id = %s",
                                (canonical_id,)).fetchone()[0] == 1
    for slot in (0, 1):
        expected = sum(1 for s_, r in results if s_ == slot and r.change is not None)
        mine = sorted({r.canonical_id for s_, r in results if s_ == slot})
        with in_tenant(migrated, tenants[slot]) as conn:
            events = conn.execute(f"SELECT count(*) FROM {SCHEMA}.outbox WHERE event_type = 'vehicle.identity.resolved' "
                                  "AND payload->'payload'->>'canonicalId' = ANY(%s)", (mine,)).fetchone()[0]
        assert events == expected
        created = [r.canonical_id for s_, r in results if s_ == slot and r.change == "created"]
        assert len(created) == len(set(created)) == len(mine), "each entity is created exactly once"
    # Order-independent: the reversed submissions in a fresh tenant pair group the identities the same way.
    fresh = (str(uuid.uuid4()), str(uuid.uuid4()))
    replay, _ = run(migrated, fresh, builders, list(reversed(s["submissions"])))
    assert set(replay) == set(seen)
    assert all(len(v) == 1 for v in replay.values())
    replay_ids = {key: next(iter(v)) for key, v in replay.items()}
    assert len(set(replay_ids.values())) == len(replay_ids)
    assert not set(replay_ids.values()) & set(ids.values()), "another tenant never reuses a Canonical_ID"
