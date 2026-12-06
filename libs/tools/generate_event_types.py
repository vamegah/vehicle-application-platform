#!/usr/bin/env python3
"""Generate the event catalog and bundled schemas of the shared event libraries from contracts/asyncapi (task 4.1).

    python libs/tools/generate_event_types.py            # write the generated files
    python libs/tools/generate_event_types.py --check    # fail, naming the file, when the committed output is stale

For every event type and version in the AsyncAPI contracts (the envelope's eventType and version consts):
  - the fully resolved envelope schema (JSON, no $ref) into both libraries' resources, identical bytes;
  - one catalog entry, in Java (EventCatalog.java) and Python (catalog.py): envelope kind (base or source-ingestion),
    partition-key field and where it lives (envelope or payload, from the Kafka key description in the contract),
    the UUIDv5 eventId rule (x-event-id), and the schema resource name.
Payloads stay JSON trees validated against the bundled schema; no per-field payload class is generated.
Requires PyYAML; reuses the $ref resolver of contracts/tools/check_event_compat.py.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "contracts" / "tools"))
from check_event_compat import Resolver, find_const  # noqa: E402

ASYNCAPI = REPO / "contracts" / "asyncapi"
JAVA_PKG = "com.autoreliance.events"
JAVA_SCHEMAS = Path("libs/java/events/src/main/resources/com/autoreliance/events/schemas")
JAVA_CATALOG = Path("libs/java/events/src/main/java/com/autoreliance/events/EventCatalog.java")
PY_SCHEMAS = Path("libs/python/events/src/autoreliance_events/schemas")
PY_CATALOG = Path("libs/python/events/src/autoreliance_events/catalog.py")
DEAD_LETTER = "dead-letter-record.json"
SOURCE_FIELDS = {"sourceSystem", "naturalKey", "contentHash", "extractedAt"}
ENVELOPE_KEY_FIELDS = {"naturalKey"}


def key_field(description: str) -> list[str]:
    """Partition-key field names from '"{tenantId}:{x}" (canonicalId = a, or b for ...)'."""
    m = re.match(r'^"\{tenantId\}:\{(\w+)\}"', description.strip())
    if not m:
        raise ValueError(f"unrecognised Kafka key description: {description!r}")
    name = m.group(1)
    mapping = re.search(r"\(canonicalId = ([^)]+)\)", description)
    if name == "canonicalId" and mapping:
        return [part.strip().split()[0] for part in re.split(r",\s*or\s+|\s+or\s+", mapping.group(1))]
    return [name]


def collect() -> list[dict]:
    resolver = Resolver(REPO)
    events: dict[tuple[str, int], dict] = {}
    for path in sorted(ASYNCAPI.glob("*.yaml")):
        doc = resolver.load(path)
        rule = (doc.get("info") or {}).get("x-event-id")
        found = list((doc.get("components") or {}).get("messages", {}).values())
        for channel in (doc.get("channels") or {}).values():
            if isinstance(channel, dict):
                found += list((channel.get("messages") or {}).values())
        for raw in found:
            msg = resolver.inline(path, raw)
            if not isinstance(msg, dict) or "payload" not in msg:
                continue
            event_type, version = find_const(msg["payload"], "eventType"), find_const(msg["payload"], "version")
            if event_type is None or version is None:
                continue
            key = (event_type, version)
            if key in events and path.stem != event_type:
                continue
            description = (((msg.get("bindings") or {}).get("kafka") or {}).get("key") or {}).get("description", "")
            fields = key_field(description)
            props = set((msg["payload"].get("properties") or {}))
            events[key] = {
                "eventType": event_type,
                "version": version,
                "envelope": "SOURCE_INGESTION" if SOURCE_FIELDS <= props else "BASE",
                "keyFields": fields,
                "keyLocation": "ENVELOPE" if fields[0] in ENVELOPE_KEY_FIELDS else "PAYLOAD",
                "eventId": {"namespace": rule["namespace"], "name": rule["name"]} if rule and path.stem == event_type else None,
                "schema": f"{event_type}.v{version}.json",
                "contract": path.relative_to(REPO).as_posix(),
                "payload": msg["payload"],
            }
    return [events[k] for k in sorted(events)]


def reserved() -> list[str]:
    """Phase 2 to 4 event names of contracts/asyncapi/common/reserved-topics.yaml (no consumer in Phase 1)."""
    import yaml

    doc = yaml.safe_load((ASYNCAPI / "common" / "reserved-topics.yaml").read_text(encoding="utf-8"))
    return sorted(t["name"] for t in doc["reservedTopics"])


def schema_json(event: dict) -> str:
    return json.dumps(event["payload"], indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def jstr(value) -> str:
    return "null" if value is None else json.dumps(value)


def java_catalog(events: list[dict], reserved_names: list[str]) -> str:
    rows = []
    for e in events:
        rule = "null" if e["eventId"] is None else f"new EventIdRule({jstr(e['eventId']['namespace'])}, {jstr(e['eventId']['name'])})"
        fields = ", ".join(jstr(f) for f in e["keyFields"])
        rows.append(f"            new EventDefinition({jstr(e['eventType'])}, {e['version']}, Envelope.{e['envelope']},\n"
                    f"                    List.of({fields}), KeyLocation.{e['keyLocation']}, {rule},\n"
                    f"                    {jstr(e['schema'])}, {jstr(e['contract'])})")
    joined = ",\n".join(rows)
    reserved_java = ", ".join(jstr(r) for r in reserved_names)
    return f"""// GENERATED by libs/tools/generate_event_types.py from contracts/asyncapi. Do not edit; regenerate.
package {JAVA_PKG};

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Every event type and version defined in contracts/asyncapi (task 4.1). */
public final class EventCatalog {{

    /** Base envelope, or the source-ingestion envelope of the five legacy-integration topics. */
    public enum Envelope {{ BASE, SOURCE_INGESTION }}

    /** Where the partition-key field lives. */
    public enum KeyLocation {{ ENVELOPE, PAYLOAD }}

    /** UUIDv5 eventId rule (x-event-id): namespace and the name template over envelope and payload fields. */
    public record EventIdRule(String namespace, String nameTemplate) {{
    }}

    /**
     * One event type and version. {{@code keyFields}} lists the partition-key field and its alternatives in order
     * (for example resourceId, then targetTenantId for an operator audit record).
     */
    public record EventDefinition(String eventType, int version, Envelope envelope, List<String> keyFields,
            KeyLocation keyLocation, EventIdRule eventIdRule, String schemaResource, String contract) {{
    }}

    public static final List<EventDefinition> ALL = List.of(
{joined});

    /** Phase 2 to 4 event names reserved in the catalog; a Phase 1 consumer tolerates them (no consumer exists). */
    public static final java.util.Set<String> RESERVED = java.util.Set.of({reserved_java});

    private static final Map<String, EventDefinition> BY_KEY = ALL.stream()
            .collect(Collectors.toUnmodifiableMap(d -> d.eventType() + "@" + d.version(), Function.identity()));

    private EventCatalog() {{
    }}

    public static Optional<EventDefinition> find(String eventType, int version) {{
        return Optional.ofNullable(BY_KEY.get(eventType + "@" + version));
    }}

    public static boolean isKnownType(String eventType) {{
        return ALL.stream().anyMatch(d -> d.eventType().equals(eventType));
    }}
}}
"""


def py_catalog(events: list[dict], reserved_names: list[str]) -> str:
    rows = []
    for e in events:
        rule = "None" if e["eventId"] is None else f"EventIdRule({e['eventId']['namespace']!r}, {e['eventId']['name']!r})"
        rows.append(f"    EventDefinition({e['eventType']!r}, {e['version']}, {e['envelope']!r}, {tuple(e['keyFields'])!r}, "
                    f"{e['keyLocation']!r},\n                    {rule}, {e['schema']!r}, {e['contract']!r}),")
    joined = "\n".join(rows)
    return f'''# GENERATED by libs/tools/generate_event_types.py from contracts/asyncapi. Do not edit; regenerate.
"""Every event type and version defined in contracts/asyncapi (task 4.1)."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EventIdRule:
    """UUIDv5 eventId rule (x-event-id): namespace and the name template over envelope and payload fields."""

    namespace: str
    name_template: str


@dataclass(frozen=True)
class EventDefinition:
    """One event type and version. key_fields lists the partition-key field and its alternatives in order."""

    event_type: str
    version: int
    envelope: str  # "BASE" or "SOURCE_INGESTION"
    key_fields: tuple[str, ...]
    key_location: str  # "ENVELOPE" or "PAYLOAD"
    event_id_rule: EventIdRule | None
    schema_resource: str
    contract: str


ALL: tuple[EventDefinition, ...] = (
{joined}
)

# Phase 2 to 4 event names reserved in the catalog; a Phase 1 consumer tolerates them (no consumer exists).
RESERVED: frozenset[str] = frozenset({tuple(reserved_names)!r})

_BY_KEY = {{(d.event_type, d.version): d for d in ALL}}


def find(event_type: str, version: int) -> EventDefinition | None:
    return _BY_KEY.get((event_type, version))


def is_known_type(event_type: str) -> bool:
    return any(d.event_type == event_type for d in ALL)
'''


def dead_letter_schema() -> str:
    """DeadLetterRecord of contracts/asyncapi/common/dead-letter.yaml (the dlt.<consumer-group-id> record, task 4.3)."""
    import yaml

    doc = yaml.safe_load((ASYNCAPI / "common" / "dead-letter.yaml").read_text(encoding="utf-8"))
    return json.dumps(doc["components"]["schemas"]["DeadLetterRecord"], indent=2, sort_keys=True, ensure_ascii=False) + "\n"


# ---------------------------------------------------------------------------------------- typed source payloads (task 6.13a)
SOURCE_TOPICS = ("erp.masterdata.changed", "erp.purchaseorder.updated", "mes.workorder.reported", "mes.quality.inspection.recorded")
PY_PAYLOADS = Path("services/data-readiness/app/data_readiness/source_payloads")
def pascal(text: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in re.split(r"[^A-Za-z0-9]+", text) if part)
def _field_args(schema: dict) -> list[str]:
    args = []
    for key, name in (("minLength", "min_length"), ("maxLength", "max_length"), ("minItems", "min_length"), ("maxItems", "max_length"),
                      ("minimum", "ge")):
        if key in schema:
            args.append(f"{name}={schema[key]!r}")
    if "pattern" in schema:
        args.append(f"pattern={schema['pattern']!r}")
    return args
def _py_type(schema: dict, class_name: str, classes: dict[str, str]) -> str:
    kind = schema.get("type")
    if "enum" in schema:
        return "Literal[" + ", ".join(repr(v) for v in schema["enum"]) + "]"
    if kind == "string":
        return "str"
    if kind == "integer":
        return "int"
    if kind == "array":
        return f"tuple[{_py_type(schema['items'], class_name + 'Item', classes)}, ...]"
    if kind == "object":
        classes[class_name] = _py_class(schema, class_name, classes)
        return class_name
    raise ValueError(f"unsupported schema for a typed payload: {schema}")
def _py_class(schema: dict, name: str, classes: dict[str, str]) -> str:
    required = set(schema.get("required", []))
    lines = [f"class {name}(BaseModel):", '    model_config = ConfigDict(extra="forbid", frozen=True)']
    for field, prop in schema["properties"].items():
        annotation = _py_type(prop, name + pascal(field), classes)
        args = _field_args(prop)
        if field in required:
            default = f" = Field({', '.join(args)})" if args else ""
        else:
            annotation += " | None"
            default = f" = Field(None{', ' if args else ''}{', '.join(args)})"
        lines.append(f"    {field}: {annotation}{default}")
    conditions = []
    for rule in schema.get("allOf", []):
        ((prop, const),) = [(k, v["const"]) for k, v in rule["if"]["properties"].items()]
        conditions.append((prop, const, rule["then"]["required"]))
    if conditions:
        lines += ["", '    @model_validator(mode="after")', "    def _conditionally_required(self):"]
        for prop, const, fields in conditions:
            for field in fields:
                lines += [f"        if self.{prop} == {const!r} and self.{field} is None:",
                          f'            raise ValueError("{field} is required when {prop} is {const}")']
        lines.append("        return self")
    return "\n".join(lines)
def py_payload_module(event: dict) -> str:
    topic = event["eventType"]
    classes: dict[str, str] = {}
    top = pascal(topic) + "Payload"
    _py_type(event["payload"]["properties"]["payload"], top, classes)
    body = "\n\n\n".join(classes[name] for name in sorted(classes, key=lambda n: (n == top, n)))
    return (f"# GENERATED by libs/tools/generate_event_types.py from {event['contract']}. Do not edit; regenerate.\n"
            f'"""Typed payload of `{topic}` (task 6.13a). It is generated from this topic\'s own AsyncAPI file, and no model is shared with\n'
            "another topic. Field names are the contract's JSON names; an unknown field is an error.\"\"\"\n"
            "from __future__ import annotations\n"
            "from typing import Literal\n"
            "from pydantic import BaseModel, ConfigDict, Field, model_validator\n"
            f"TOPIC = {topic!r}\n{body}\n")
def outputs(events: list[dict]) -> dict[Path, str]:
    names = reserved()
    files: dict[Path, str] = {JAVA_CATALOG: java_catalog(events, names), PY_CATALOG: py_catalog(events, names)}
    files[JAVA_SCHEMAS / DEAD_LETTER] = files[PY_SCHEMAS / DEAD_LETTER] = dead_letter_schema()
    for e in events:
        files[JAVA_SCHEMAS / e["schema"]] = schema_json(e)
        files[PY_SCHEMAS / e["schema"]] = schema_json(e)
        if e["eventType"] in SOURCE_TOPICS:
            files[PY_PAYLOADS / (e["eventType"].replace(".", "_") + ".py")] = py_payload_module(e)
    files[PY_PAYLOADS / "__init__.py"] = '"""Typed payload models of the four ERP and MES topics, generated by libs/tools/generate_event_types.py (task 6.13a)."""\n'
    return files


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    files = outputs(collect())
    schema_dirs = {REPO / JAVA_SCHEMAS, REPO / PY_SCHEMAS}
    expected = {REPO / p for p in files}
    stale = []
    for path, text in files.items():
        target = REPO / path
        current = target.read_bytes().replace(b"\r\n", b"\n").decode("utf-8") if target.is_file() else None
        if current != text:
            stale.append(f"{path.as_posix()}: {'missing' if current is None else 'content differs'}")
            if not args.check:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(text.encode("utf-8"))
    for d in schema_dirs:
        for extra in sorted(p for p in d.glob("*.json") if p not in expected) if d.is_dir() else []:
            stale.append(f"{extra.relative_to(REPO).as_posix()}: not generated (remove it)")
            if not args.check:
                extra.unlink()
    if args.check:
        for s in stale:
            print(f"STALE {s}")
        print(f"generate_event_types: {'FAILED' if stale else 'OK'} ({len(files)} files, {len(stale)} stale)")
        if stale:
            print("regenerate with: python libs/tools/generate_event_types.py")
        return 1 if stale else 0
    print(f"generate_event_types: wrote {len(stale)} of {len(files)} files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
