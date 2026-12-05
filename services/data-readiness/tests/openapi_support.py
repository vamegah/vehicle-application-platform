"""Loads contracts/openapi (task 6.11; not a test module): every OpenAPI document is read with PyYAML, every `$ref` is made an
absolute URI, and the documents go into a `referencing` registry, so a schema or a whole response object of the contract can
be resolved and a real response validated against it with jsonschema (Draft 2020-12, which OpenAPI 3.1 uses)."""
from __future__ import annotations
import re
from pathlib import Path
from urllib.parse import urljoin
import yaml
from jsonschema import Draft202012Validator, FormatChecker, validators
from jsonschema.exceptions import ValidationError
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012
REPO = Path(__file__).resolve().parents[3]
CONTRACTS = REPO / "contracts" / "openapi"
BASE = "https://contracts.test/openapi/"
DOCUMENT = BASE + "data-readiness.yaml"
def absolutize(node, base: str):
    if isinstance(node, dict):
        return {k: (urljoin(base, v) if k == "$ref" and isinstance(v, str) else absolutize(v, base)) for k, v in node.items()}
    if isinstance(node, list):
        return [absolutize(v, base) for v in node]
    return node
def load() -> tuple[dict, Registry]:
    registry, documents = Registry(), {}
    for path in sorted(CONTRACTS.rglob("*.yaml")):
        uri = BASE + path.relative_to(CONTRACTS).as_posix()
        documents[uri] = absolutize(yaml.safe_load(path.read_text(encoding="utf-8")), uri)
        registry = registry.with_resource(uri, Resource.from_contents(documents[uri], default_specification=DRAFT202012))
    return documents[DOCUMENT], registry
CONTRACT, REGISTRY = load()
def resolve(node: dict) -> dict:
    """Follow `$ref` links until the object itself (a response, a parameter, or a schema)."""
    while isinstance(node, dict) and "$ref" in node:
        node = REGISTRY.resolver().lookup(node["$ref"]).contents
    return node
_FORMATS = FormatChecker()
@_FORMATS.checks("date-time")
def _date_time(value) -> bool:
    return not isinstance(value, str) or re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})", value) is not None
def _ecma_pattern(validator, pattern, instance, schema):
    """JSON Schema patterns are ECMA 262: `$` matches only at the end of the text, unlike Python's `$` before a final newline."""
    if validator.is_type(instance, "string") and not re.search(pattern[:-1] + r"\Z" if pattern.endswith("$") else pattern, instance):
        yield ValidationError(f"{instance!r} does not match {pattern!r}")
Validator = validators.extend(Draft202012Validator, {"pattern": _ecma_pattern})
def validator_for(schema: dict) -> Draft202012Validator:
    return Validator(schema, registry=REGISTRY, format_checker=_FORMATS)
def errors(schema: dict, instance) -> list[str]:
    return [f"{'/'.join(str(p) for p in e.absolute_path) or '/'}: {e.message}" for e in validator_for(schema).iter_errors(instance)]
def operations() -> dict[str, dict]:
    """operationId -> {path, method, responses (status -> response object), roles, parameters, requestBody}."""
    found = {}
    for path, item in CONTRACT["paths"].items():
        item = resolve(item)
        for method in ("get", "post", "put", "patch", "delete"):
            if method in item:
                operation = item[method]
                security = operation.get("security", CONTRACT.get("security", []))
                found[operation["operationId"]] = {
                    "path": path, "method": method, "responses": {str(s): resolve(r) for s, r in operation["responses"].items()},
                    "roles": {role for entry in security for roles in entry.values() for role in roles},
                    "parameters": [resolve(p) for p in operation.get("parameters", [])], "requestBody": operation.get("requestBody")}
    return found
