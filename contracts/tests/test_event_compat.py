"""Task 2.5: unit tests of contracts/tools/check_event_compat.py on fixture trees (no git needed)."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import check_event_compat as compat  # noqa: E402


def envelope(event_type: str, version, payload: dict) -> dict:
    return {"type": "object", "required": ["eventType", "version", "payload"],
            "properties": {"eventType": {"type": "string", "const": event_type},
                           "version": {"type": "integer", "const": version}, "payload": payload}}


PAYLOAD = {"type": "object", "additionalProperties": False, "required": ["score"],
           "properties": {"score": {"type": "number", "minimum": 0, "maximum": 100},
                          "band": {"type": "string", "enum": ["low", "medium", "high"]},
                          "note": {"type": "string", "maxLength": 200}}}


def tree(tmp: str, name: str, *messages: dict) -> Path:
    root = Path(tmp) / name
    (root / "contracts/asyncapi").mkdir(parents=True)
    doc = {"asyncapi": "3.0.0", "components": {"messages": {f"M{i}": {"payload": m} for i, m in enumerate(messages)}}}
    (root / "contracts/asyncapi/x.risk.scored.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    return root


def problems(old: list[dict], new: list[dict]) -> list[str]:
    with tempfile.TemporaryDirectory() as tmp:
        return compat.check(compat.messages(tree(tmp, "base", *old)), compat.messages(tree(tmp, "head", *new)))


def changed(**edits) -> dict:
    p = yaml.safe_load(yaml.safe_dump(PAYLOAD))
    for path, value in edits.items():
        node = p
        *parents, last = path.split("__")
        for part in parents:
            node = node[part]
        if value is None:
            node.pop(last)
        else:
            node[last] = value
    return p


class Compatibility(unittest.TestCase):
    def test_identical_schemas_pass(self):
        self.assertEqual(problems([envelope("x.risk.scored", 1, PAYLOAD)], [envelope("x.risk.scored", 1, PAYLOAD)]), [])

    def test_adding_an_optional_property_passes(self):
        new = changed(properties__extra={"type": "string"})
        self.assertEqual(problems([envelope("x.risk.scored", 1, PAYLOAD)], [envelope("x.risk.scored", 1, new)]), [])

    def test_incompatible_changes_without_a_new_version_fail_and_name_the_element(self):
        cases = {
            "property removed": (changed(properties__note=None), "$.payload.note"),
            "made required": (changed(required=["score", "band"]), "$.payload.band"),
            "type changed": (changed(properties__score={"type": "string"}), "$.payload.score"),
            "enum values removed": (changed(properties__band={"type": "string", "enum": ["low", "high"]}), "$.payload.band"),
            "maxLength tightened": (changed(properties__note={"type": "string", "maxLength": 50}), "$.payload.note"),
            "minimum tightened": (changed(properties__score={"type": "number", "minimum": 10, "maximum": 100}), "$.payload.score"),
        }
        for label, (payload, element) in cases.items():
            with self.subTest(change=label):
                out = problems([envelope("x.risk.scored", 1, PAYLOAD)], [envelope("x.risk.scored", 1, payload)])
                self.assertTrue(out, label)
                self.assertTrue(any(element in p and "x.risk.scored v1" in p and "x.risk.scored.yaml" in p for p in out), out)

    def test_new_version_that_retains_the_old_one_passes(self):
        new = changed(properties__note=None)
        out = problems([envelope("x.risk.scored", 1, PAYLOAD)],
                       [envelope("x.risk.scored", 1, PAYLOAD), envelope("x.risk.scored", 2, new)])
        self.assertEqual(out, [])

    def test_new_version_that_drops_the_old_one_fails(self):
        out = problems([envelope("x.risk.scored", 1, PAYLOAD)], [envelope("x.risk.scored", 2, changed(properties__note=None))])
        self.assertTrue(any("previous version not retained" in p for p in out), out)

    def test_removed_event_type_fails(self):
        out = problems([envelope("x.risk.scored", 1, PAYLOAD)], [envelope("y.risk.scored", 1, PAYLOAD)])
        self.assertTrue(any("event type removed" in p for p in out), out)

    def test_repository_has_no_incompatible_change_against_itself(self):
        repo = compat.REPO
        self.assertEqual(compat.check(compat.messages(repo), compat.messages(repo)), [])
        self.assertGreaterEqual(len(compat.messages(repo)), 15)


if __name__ == "__main__":
    unittest.main()
