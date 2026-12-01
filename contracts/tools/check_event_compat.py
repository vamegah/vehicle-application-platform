#!/usr/bin/env python3
"""Event schema-compatibility check (task 2.5, Req 13.8, 14.x).

    python contracts/tools/check_event_compat.py                    # branch vs. main
    python contracts/tools/check_event_compat.py --base-ref origin/main

For every event type (the envelope's `eventType` const), compares each schema version (the envelope's `version`
const) defined on the base ref with the same version on the working tree. It fails when:
  - a version's schema changed incompatibly without a new `version`, or
  - a version that exists on the base ref is gone (the previous version must be retained), or
  - an event type that exists on the base ref is gone.
Incompatible (decided by the user on 2026-12-01): removing a property, making a property required, changing a
type, format, or pattern, removing an enum value or changing a const, tightening a length, size, or range bound,
and changing the schema shape (composition branches, items). Adding an optional property is compatible.

Every problem names the contract file, the event type and version, and the JSON path of the diverging element.
Requires PyYAML (contracts/tests/requirements.txt).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
ASYNCAPI = "contracts/asyncapi"

TIGHTER_IF_HIGHER = ("minLength", "minItems", "minimum", "exclusiveMinimum", "minProperties")
TIGHTER_IF_LOWER = ("maxLength", "maxItems", "maximum", "exclusiveMaximum", "maxProperties")
SAME_REQUIRED = ("type", "format", "pattern", "const", "contentEncoding", "contentMediaType")


class Resolver:
    """Inlines $refs (local and relative-file) of the AsyncAPI documents under one root."""

    def __init__(self, root: Path):
        self.root = root
        self.cache: dict[Path, dict] = {}

    def load(self, path: Path) -> dict:
        path = path.resolve()
        if path not in self.cache:
            self.cache[path] = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        return self.cache[path]

    def pointer(self, doc, pointer: str):
        node = doc
        for part in [p for p in pointer.split("/") if p]:
            node = node[part.replace("~1", "/").replace("~0", "~")]
        return node

    def inline(self, file: Path, node, depth: int = 0):
        if depth > 60:
            raise RecursionError(f"$ref nesting too deep in {file}")
        if isinstance(node, dict):
            if "$ref" in node:
                ref = node["$ref"]
                file_part, _, ptr = ref.partition("#")
                target = (file.parent / file_part).resolve() if file_part else file
                resolved = self.inline(target, self.pointer(self.load(target), ptr), depth + 1)
                siblings = {k: v for k, v in node.items() if k != "$ref"}
                if siblings and isinstance(resolved, dict):
                    return {**resolved, **{k: self.inline(file, v, depth + 1) for k, v in siblings.items()}}
                return resolved
            return {k: self.inline(file, v, depth + 1) for k, v in node.items()}
        if isinstance(node, list):
            return [self.inline(file, v, depth + 1) for v in node]
        return node


def find_const(schema, prop: str):
    if not isinstance(schema, dict):
        return None
    p = (schema.get("properties") or {}).get(prop)
    if isinstance(p, dict) and "const" in p:
        return p["const"]
    for key in ("allOf", "oneOf", "anyOf"):
        for branch in schema.get(key) or []:
            found = find_const(branch, prop)
            if found is not None:
                return found
    return None


def messages(root: Path) -> dict[tuple[str, object], tuple[str, dict]]:
    """(eventType, version) -> (contract file, fully inlined envelope schema)."""
    resolver = Resolver(root)
    out: dict[tuple[str, object], tuple[str, dict]] = {}
    base = root / ASYNCAPI
    if not base.is_dir():
        return out
    for path in sorted(p for p in base.glob("*.yaml")):
        doc = resolver.load(path)
        found = list((doc.get("components") or {}).get("messages", {}).values())
        for channel in (doc.get("channels") or {}).values():
            if isinstance(channel, dict):
                found += list((channel.get("messages") or {}).values())
        for msg in found:
            msg = resolver.inline(path, msg)
            if not isinstance(msg, dict) or "payload" not in msg:
                continue
            payload = msg["payload"]
            event_type, version = find_const(payload, "eventType"), find_const(payload, "version")
            if event_type is None or version is None:
                continue
            rel = path.relative_to(root).as_posix()
            key = (event_type, version)
            # A topic file defines the message; index files reference it. Prefer the per-topic file name.
            if key not in out or Path(rel).stem == event_type:
                out[key] = (rel, payload)
    return out


def incompatibilities(old, new, path: str = "$") -> list[str]:
    out: list[str] = []
    if not isinstance(old, dict) or not isinstance(new, dict):
        if old != new:
            out.append(f"{path}: value changed")
        return out
    for key in SAME_REQUIRED:
        if key in old and old.get(key) != new.get(key):
            out.append(f"{path}: {key} changed from {json.dumps(old[key])} to {json.dumps(new.get(key))}")
        elif key in new and key not in old and key in ("type", "const", "pattern", "format"):
            out.append(f"{path}: {key} {json.dumps(new[key])} added")
    if "enum" in old:
        removed = [v for v in old["enum"] if v not in (new.get("enum") or [])]
        if removed or "enum" not in new and "const" in new:
            out.append(f"{path}: enum values removed {json.dumps(removed)}")
    elif "enum" in new:
        out.append(f"{path}: enum restriction added")
    for key in TIGHTER_IF_HIGHER:
        if key in new and (key not in old or new[key] > old[key]):
            out.append(f"{path}: {key} tightened to {new[key]}")
    for key in TIGHTER_IF_LOWER:
        if key in new and (key not in old or new[key] < old[key]):
            out.append(f"{path}: {key} tightened to {new[key]}")
    old_props, new_props = old.get("properties") or {}, new.get("properties") or {}
    for name in old_props:
        if name not in new_props:
            out.append(f"{path}.{name}: property removed")
        else:
            out += incompatibilities(old_props[name], new_props[name], f"{path}.{name}")
    for name in sorted(set(new.get("required") or []) - set(old.get("required") or [])):
        out.append(f"{path}.{name}: property made required")
    if "items" in old or "items" in new:
        out += incompatibilities(old.get("items", {}), new.get("items", {}), f"{path}[]")
    for key in ("allOf", "oneOf", "anyOf"):
        a, b = old.get(key) or [], new.get(key) or []
        if len(a) != len(b):
            if a or b:
                out.append(f"{path}.{key}: number of branches changed from {len(a)} to {len(b)}")
        else:
            for i, (x, y) in enumerate(zip(a, b)):
                out += incompatibilities(x, y, f"{path}.{key}[{i}]")
    if old.get("additionalProperties") is not False and new.get("additionalProperties") is False and old_props == new_props:
        out.append(f"{path}: additionalProperties closed")
    if isinstance(old.get("additionalProperties"), dict):
        out += incompatibilities(old["additionalProperties"], new.get("additionalProperties") or {}, f"{path}.*")
    return out


def check(base: dict, head: dict) -> list[str]:
    problems = []
    head_types = {t for t, _ in head}
    for (event_type, version), (file, schema) in sorted(base.items(), key=lambda kv: (kv[0][0], str(kv[0][1]))):
        where = f"{event_type} v{version}"
        if (event_type, version) not in head:
            if event_type in head_types:
                problems.append(f"{file}: {where}: previous version not retained (a new version must keep the old one)")
            else:
                problems.append(f"{file}: {where}: event type removed")
            continue
        head_file, head_schema = head[(event_type, version)]
        for p in incompatibilities(schema, head_schema):
            problems.append(f"{head_file}: {where}: {p}: incompatible change without a new event version")
    return problems


def export_ref(ref: str, dest: Path) -> bool:
    proc = subprocess.run(["git", "ls-tree", "-r", "--name-only", ref, "--", ASYNCAPI], cwd=REPO, capture_output=True, text=True)
    if proc.returncode != 0:
        return False
    for name in proc.stdout.split():
        data = subprocess.run(["git", "show", f"{ref}:{name}"], cwd=REPO, capture_output=True, check=True).stdout
        target = dest / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base-ref", default="main")
    parser.add_argument("--root", type=Path, default=REPO, help="working tree to check (default: this repository)")
    parser.add_argument("--base-root", type=Path, help="compare against this tree instead of --base-ref")
    args = parser.parse_args(argv)
    head = messages(args.root.resolve())
    if args.base_root:
        base = messages(args.base_root.resolve())
    else:
        with tempfile.TemporaryDirectory() as tmp:
            if not export_ref(args.base_ref, Path(tmp)):
                print(f"check_event_compat: ERROR: cannot read {args.base_ref} (fetch it, or pass --base-root)", file=sys.stderr)
                return 2
            base = messages(Path(tmp))
    problems = check(base, head)
    for p in problems:
        print(f"INCOMPATIBLE {p}")
    if problems:
        return 1
    print(f"check_event_compat: OK ({len(head)} event versions, {len(base)} on the base)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
