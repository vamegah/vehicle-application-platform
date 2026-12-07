#!/usr/bin/env python3
"""Build libs/test-vectors/events.json, the shared fixtures of the Java and Python event libraries (task 4.1).

    python libs/tools/build_test_vectors.py            # write
    python libs/tools/build_test_vectors.py --check    # fail when the committed file is stale

Expected values come from the contracts, not from either library: valid events are the golden examples of
contracts/tests/golden, schema-invalid events are their mutations that the contract JSON Schema rejects, content
hashes and eventIds are computed with the reference rules of contracts/tests (erp_mes_rules, document_rules), and the
RFC 8785 string vector is the example of RFC 8785 section 3.2.2.2. Both libraries' tests read this file, so equal
results in Java and Python follow from both matching it. Requires the contract-test requirements (PyYAML, jsonschema).
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import uuid
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "contracts" / "tests"))
import contract_lib as cl  # noqa: E402
import erp_mes_rules  # noqa: E402

OUT = REPO / "libs" / "test-vectors" / "events.json"
TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
DOC_NS = uuid.UUID("8f3fe46b-2e15-4f9a-9edc-92db17782478")
SOURCE_NS = uuid.UUID("5aebf2d8-b259-40a3-a845-8395f935e626")
CANONICAL_DOC_NS = uuid.UUID("6a989323-5593-4151-a580-cea41ce243ab")
RFC8785_STRING = "\u20ac$\u000f\u000aA'\u0042\u0022\u005c\\\"/"
RFC8785_STRING_CANONICAL = '"€$\\u000f\\nA\'B\\"\\\\\\\\\\"/"'
MAX_SAFE = 9007199254740991


def golden_events():
    valid, invalid = [], []
    for path in cl.golden_files():
        g = cl.load_yaml(path)
        doc_file, message = g["doc"], g["message"]
        for name, event in (g.get("valid") or {}).items():
            if isinstance(event, dict) and "eventType" in event and "version" in event:
                valid.append({"name": f"{path.stem}/{name}", "event": json.loads(json.dumps(event, default=str))})
        bases = g.get("valid") or {}
        for case in g.get("invalid") or []:
            base = bases.get(case.get("base"))
            if not isinstance(base, dict) or "eventType" not in base:
                continue
            event = json.loads(json.dumps(cl.apply_mutation(base, case), default=str))
            # Keep only cases the JSON Schema itself rejects; cross-field rules are checked by other code.
            if cl.errors_for(doc_file, message, event):
                invalid.append({"name": f"{path.stem}/{case['name']}", "event": event})
    return valid, invalid


def content_hash_vectors():
    cases = {
        "rfc8785-string": {"s": RFC8785_STRING},
        "integers": {"i": [0, 1, -1, 42, MAX_SAFE, -MAX_SAFE]},
        "literals": {"t": True, "f": False, "n": None, "empty": {}, "list": []},
        "key-order-a": {"b": 1, "a": 2, "c": {"y": 1, "x": 2}},
        "key-order-b": {"a": 2, "c": {"x": 2, "y": 1}, "b": 1},
        "utf16-key-order": {"\ufb33": 1, "\U0001f600": 2, "\u20ac": 3, "a": 4},
        "unicode-values": {"name": "Grüße", "cjk": "部品", "emoji": "\U0001f697", "combining": "e\u0301"},
        "whitespace-in-values": {"s": "  a\tb\n  ", "nested": [" x ", {"k": " v "}]},
        "control-characters": {"s": "\u0000\u0007\u001f\u007f"},
    }
    out = []
    for name, payload in cases.items():
        canonical = erp_mes_rules.canonical_json(payload)
        out.append({"name": name, "payload": payload, "canonical": canonical, "sha256": erp_mes_rules.content_hash(payload)})
    by_name = {c["name"]: c for c in out}
    assert json.loads(by_name["rfc8785-string"]["canonical"])["s"] == RFC8785_STRING
    assert by_name["rfc8785-string"]["canonical"] == '{"s":' + RFC8785_STRING_CANONICAL + "}"
    assert by_name["key-order-a"]["sha256"] == by_name["key-order-b"]["sha256"]
    assert by_name["utf16-key-order"]["canonical"].startswith('{"a":4,"€":3,"\U0001f600":2,"\ufb33":1')
    rejects = [
        {"name": "fractional-number", "json": '{"x": 1.5}'},
        {"name": "integer-above-ijson-range", "json": '{"x": 9007199254740992}'},
        {"name": "integer-below-ijson-range", "json": '{"x": -9007199254740992}'},
        {"name": "lone-surrogate", "json": '{"x": "\\ud800"}'},
    ]
    return out, rejects


LAYOUT_SEED = 434  # Property 34 (task 4.11): a fixed seed, so the generated corpus is stable and --check works.
SOURCE_TOPICS = {"erp.masterdata.changed", "erp.purchaseorder.updated", "mes.workorder.reported", "mes.quality.inspection.recorded"}
KEY_CHARS = ["a", "b", "z", "A", "_", "-", "0", "9", "\u00e4", "\u20ac", "\ufb33", "\U0001f600", "\u0301", " "]
VALUE_CHARS = KEY_CHARS + ['"', "\\", "/", "\t", "\n", "\r", "\u0000", "\u001f", "\u007f", "\u2028", "\u90e8"]


def _random_string(rng: random.Random, chars: list[str], max_len: int) -> str:
    return "".join(rng.choice(chars) for _ in range(rng.randint(0, max_len)))


def _random_value(rng: random.Random, depth: int):
    kind = rng.choice(["str", "str", "int", "bool", "null", "list", "obj"] if depth < 3 else ["str", "int", "bool", "null"])
    if kind == "str":
        return _random_string(rng, VALUE_CHARS, 8)
    if kind == "int":
        return rng.choice([0, 1, -1, rng.randint(-MAX_SAFE, MAX_SAFE), MAX_SAFE, -MAX_SAFE])
    if kind == "bool":
        return rng.random() < 0.5
    if kind == "null":
        return None
    if kind == "list":
        return [_random_value(rng, depth + 1) for _ in range(rng.randint(0, 3))]
    return _random_object(rng, depth + 1)


def _random_object(rng: random.Random, depth: int) -> dict:
    out = {}
    for _ in range(rng.randint(0, 5)):
        out[_random_string(rng, KEY_CHARS, 4)] = _random_value(rng, depth)
    return out


def layout_vectors(valid_events: list[dict]) -> list[dict]:
    """Property 34 corpus: the ACL-mapped payloads of the ERP and MES golden events plus seeded generated payloads,
    each with its RFC 8785 form and contentHash from the contract reference rules (not from either library)."""
    payloads = [(f"golden/{v['name']}", v["event"]["payload"]) for v in valid_events if v["event"]["eventType"] in SOURCE_TOPICS]
    rng = random.Random(LAYOUT_SEED)
    payloads += [(f"generated/{i:02d}", _random_object(rng, 0)) for i in range(40)]
    out = []
    for name, payload in payloads:
        out.append({"name": name, "payload": payload, "canonical": erp_mes_rules.canonical_json(payload),
                    "sha256": erp_mes_rules.content_hash(payload)})
    return out


def natural_key_vectors():
    cases = [
        (["SAP-ERP-01", "part", "MAT-1001", "PL01"], "SAP-ERP-01|part|MAT-1001|PL01"),
        (["  SAP-ERP-01 ", " PO-77 "], "SAP-ERP-01|PO-77"),
        (["MES-02", "PL|A", "WO%9"], "MES-02|PL%7CA|WO%259"),
        (["MES-02", "Pl01", "insp-0001"], "MES-02|Pl01|insp-0001"),
    ]
    rejects = [["SAP-ERP-01", ""], ["SAP-ERP-01", "   "], []]
    return [{"segments": s, "key": k} for s, k in cases], [{"segments": r} for r in rejects]


def event_id_vectors():
    docs, sources, canon = [], [], []
    for tenant in (TENANT_A, TENANT_B):
        for doc_id, sha in (("607cdc4a-fadb-5321-8722-39301687815b", "efa06ec78455c1c966fd055aa5bdc448e87da81cbe55c980e2e51a7c1edade81"),
                            ("5d1c4b3a-2f1e-5d0c-9b8a-7f6e5d4c3b2a", "0" * 64)):
            docs.append({"tenantId": tenant, "canonicalDocumentId": doc_id, "contentSha256": sha,
                         "eventId": str(uuid.uuid5(DOC_NS, f"{tenant}|{doc_id}|{sha}"))})
        for event_type, key in (("erp.masterdata.changed", "SAP-ERP-01|part|MAT-1001|PL01"), ("mes.workorder.reported", "MES-02|PL01|WO-9")):
            h = erp_mes_rules.content_hash({"k": key})
            for extracted in ("2026-11-26T10:00:00Z", "2026-11-26T10:00:01Z"):
                fields = {"tenantId": tenant, "eventType": event_type, "naturalKey": key, "contentHash": h, "extractedAt": extracted}
                sources.append({**fields, "eventId": erp_mes_rules.event_id({**fields})})
        for source, key in (("DMS-01", "DOC-0001"), ("DMS-01", "DOC-0002")):
            canon.append({"tenantId": tenant, "sourceSystem": source, "sourceDocKey": key,
                          "canonicalDocumentId": str(uuid.uuid5(CANONICAL_DOC_NS, f"{tenant}|{source}|{key}"))})
    return docs, sources, canon


def comparator_vectors():
    h1, h2 = "1" * 64, "2" * 64
    t1, t2 = "2026-11-26T10:00:00Z", "2026-11-26T10:00:05Z"

    def s(v, t, h):
        return {"sourceRecordVersion": v, "extractedAt": t, "contentHash": h}

    cases = [
        # Rule 1 (ADR-016 amendment of 2026-12-05): the same content changes nothing, and a later position advances the stored one.
        ("equal-content-hash-higher-version-advances", s(5, t2, h1), s(4, t1, h1), "ADVANCE", []),
        ("equal-content-hash-lower-version-is-no-op", s(4, t2, h1), s(5, t1, h1), "NO_OP", []),
        ("equal-content-hash-same-position-is-no-op", s(4, t1, h1), s(4, t1, h1), "NO_OP", []),
        ("equal-content-hash-later-time-advances-without-versions", s(None, t2, h1), s(None, t1, h1), "ADVANCE", []),
        ("equal-content-hash-earlier-time-is-no-op", s(None, t1, h1), s(None, t2, h1), "NO_OP", []),
        ("equal-content-hash-same-version-later-time-advances-without-conflict", s(4, t2, h1), s(4, t1, h1), "ADVANCE", []),
        ("equal-content-hash-mixed-presence-advances-and-flags", s(None, t2, h1), s(9, t1, h1), "ADVANCE", ["source_version_mixed"]),
        ("equal-content-hash-mixed-presence-earlier-is-no-op", s(9, t1, h1), s(None, t2, h1), "NO_OP", []),
        ("higher-version-wins", s(5, t1, h1), s(4, t2, h2), "APPLY", []),
        ("lower-version-loses", s(3, t2, h2), s(4, t1, h1), "IGNORE", []),
        ("later-extracted-at-wins-without-versions", s(None, t2, h1), s(None, t1, h2), "APPLY", []),
        ("earlier-extracted-at-loses", s(None, t1, h2), s(None, t2, h1), "IGNORE", []),
        ("equal-time-larger-hash-wins", s(None, t1, h2), s(None, t1, h1), "APPLY", []),
        ("equal-time-smaller-hash-loses", s(None, t1, h1), s(None, t1, h2), "IGNORE", []),
        ("equal-version-later-time-wins-and-flags-conflict", s(4, t2, h2), s(4, t1, h1), "APPLY", ["source_version_conflict"]),
        ("equal-version-same-time-larger-hash-wins", s(4, t1, h2), s(4, t1, h1), "APPLY", ["source_version_conflict"]),
        ("mixed-presence-uses-extracted-at", s(9, t1, h2), s(None, t2, h1), "IGNORE", ["source_version_mixed"]),
        ("mixed-presence-other-way", s(None, t2, h2), s(9, t1, h1), "APPLY", ["source_version_mixed"]),
        ("same-instant-different-offset-is-equal-time", s(None, "2026-11-26T11:00:00+01:00", h2), s(None, t1, h1), "APPLY", []),
        ("no-stored-state-applies", s(None, t1, h1), None, "APPLY", []),
    ]
    return [{"name": n, "incoming": i, "stored": st, "outcome": o, "metrics": m} for n, i, st, o, m in cases]


def build() -> str:
    valid, invalid = golden_events()
    hashes, hash_rejects = content_hash_vectors()
    keys, key_rejects = natural_key_vectors()
    docs, sources, canon = event_id_vectors()
    vectors = {
        "comment": "GENERATED by libs/tools/build_test_vectors.py from the contracts. Shared by the Java and Python event "
                   "library tests (task 4.1). All values are fictional.",
        "validEvents": valid,
        "schemaInvalidEvents": invalid,
        "contentHash": hashes,
        "contentHashRejects": hash_rejects,
        "naturalKey": keys,
        "naturalKeyRejects": key_rejects,
        "documentEventId": docs,
        "sourceRecordEventId": sources,
        "canonicalDocumentId": canon,
        "comparator": comparator_vectors(),
        "layoutIndependence": layout_vectors(valid),
    }
    return json.dumps(vectors, indent=2, ensure_ascii=False) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    text = build()
    current = OUT.read_bytes().replace(b"\r\n", b"\n").decode("utf-8") if OUT.is_file() else None
    if args.check:
        if current != text:
            print(f"STALE {OUT.relative_to(REPO).as_posix()}: regenerate with python libs/tools/build_test_vectors.py")
            return 1
        print("build_test_vectors: OK")
        return 0
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_bytes(text.encode("utf-8"))
    data = json.loads(text)
    print(f"wrote {OUT.relative_to(REPO).as_posix()}: {len(data['validEvents'])} valid, {len(data['schemaInvalidEvents'])} schema-invalid events")
    return 0


if __name__ == "__main__":
    sys.exit(main())
