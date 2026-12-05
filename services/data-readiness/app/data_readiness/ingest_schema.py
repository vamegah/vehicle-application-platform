"""Request schema of POST /api/v1/data-readiness/ingest/{sourceType} (contracts/openapi/data-readiness.yaml:
SourceRecordBatch and SourceRecord), checked in two steps so that one bad record never fails its batch (Req 2.5):
parse_batch checks the envelope (400 for the whole request), and validate_record checks one record at a time (a
failure goes to the dead-letter store). Error lists name fields by JSON pointer and never carry a submitted value,
because a value may be a raw identifier. raw_bytes is the stored form of a record (Req 2.1)."""
from __future__ import annotations
import json
import re
from dataclasses import dataclass
from typing import Literal, Union
from autoreliance_api import ApiError, FieldError
from autoreliance_events import canonical_json
from pydantic import BaseModel, ConfigDict, Field, ValidationError
MAX_BODY_BYTES = 5 * 1024 * 1024
MAX_RECORDS = 1000
SOURCE_TYPES = ("erp", "mes", "plm", "legacy-db", "can-log")
SOURCE_SYSTEM = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")  # \Z, not $: the contract pattern is ECMA 262, where $ ignores a final newline
ENTITY_TYPES = ("vehicle", "component-instance", "software-artifact", "configuration-snapshot")
MAX_POINTER_SEGMENT = 64
class SourceRecordModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    sourceRecordKey: str = Field(min_length=1, max_length=256)
    entityType: Literal["vehicle", "component-instance", "software-artifact", "configuration-snapshot"]
    attributes: dict[str, Union[str, int, float, bool, None]]
@dataclass(frozen=True)
class Batch:
    source_system: str
    records: list
def _reject_constant(name: str):
    raise ValueError(f"{name} is not valid JSON")
def pointer(parts) -> str:
    out = []
    for part in parts:
        text = str(part).replace("~", "~0").replace("/", "~1")
        out.append(text[:MAX_POINTER_SEGMENT])
    return "/" + "/".join(out) if out else "/"
def parse_batch(body: bytes) -> Batch:
    """The envelope of a JSON batch; ApiError (400) for anything that is not {sourceSystem, records[1..1000]}."""
    try:
        value = json.loads(body.decode("utf-8"), parse_constant=_reject_constant)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise ApiError.bad_request("The request body is not valid JSON.", FieldError("/", "not valid JSON")) from None
    if not isinstance(value, dict):
        raise ApiError.bad_request("The request body must be a JSON object.", FieldError("/", "must be an object"))
    errors = [FieldError(f"/{name}", "is not allowed") for name in sorted(value) if name not in ("sourceSystem", "records")]
    system, records = value.get("sourceSystem"), value.get("records")
    if not isinstance(system, str) or not SOURCE_SYSTEM.match(system):
        errors.append(FieldError("/sourceSystem", "must be 1 to 64 characters: letters, digits, '.', '_' or '-', starting with a letter or digit"))
    if not isinstance(records, list) or not 1 <= len(records) <= MAX_RECORDS:
        errors.append(FieldError("/records", f"must be an array of 1 to {MAX_RECORDS} records"))
    if errors:
        raise ApiError.bad_request("The request body does not match the contract.", *errors)
    return Batch(system, records)
def validate_record(record) -> list[dict]:
    """Errors of one record against SourceRecord, as [{"pointer", "message"}] (empty when valid)."""
    try:
        SourceRecordModel.model_validate(record)
    except ValidationError as e:
        found: list[dict] = []
        for err in e.errors(include_input=False, include_url=False):
            loc, message = tuple(err["loc"]), err["msg"]
            if len(loc) >= 3 and loc[0] == "attributes":  # one error per attribute, not one per union member type
                loc, message = loc[:2], "must be a string, a number, a boolean, or null"
            item = {"pointer": pointer(loc), "message": message}
            if item not in found:
                found.append(item)
        return found
    return []
def raw_bytes(record) -> bytes:
    """The stored form of a record: its values unchanged, serialized deterministically (RFC 8785 where that applies;
    otherwise sorted keys, for the fractional numbers RFC 8785 support does not cover), so equal records have equal bytes."""
    try:
        return canonical_json(record).encode("utf-8")
    except (ValueError, TypeError):
        return json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8", "replace")
