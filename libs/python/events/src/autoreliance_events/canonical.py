"""RFC 8785 (JSON Canonicalization Scheme) form and the contentHash (design "Source key strategy").

Object members sorted by the UTF-16 code units of their names, no insignificant whitespace, strings escaped as in
RFC 8785 section 3.2.2.2 (only ", \\, and control characters; \\b \\f \\n \\r \\t, else \\u00xx), and integers in decimal.
The contracts carry only strings, integers, booleans, arrays, and objects, so fractional numbers are rejected instead
of guessing the ECMAScript number form, and integers outside the I-JSON range (|n| > 2^53 - 1) are rejected because
they have no exact ECMAScript representation. Lone surrogates are rejected (not valid UTF-8).
"""
from __future__ import annotations

import hashlib
import json

MAX_SAFE_INTEGER = 2**53 - 1


def _string(text: str) -> str:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as e:
        raise ValueError("canonical_json: a string contains a lone surrogate") from e
    return json.dumps(text, ensure_ascii=False)


def canonical_json(value) -> str:
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int):
        if abs(value) > MAX_SAFE_INTEGER:
            raise ValueError(f"canonical_json: integer {value} is outside the I-JSON range")
        return str(value)
    if isinstance(value, float):
        raise ValueError("canonical_json: fractional numbers are not supported (no contract payload has one)")
    if isinstance(value, str):
        return _string(value)
    if isinstance(value, list):
        return "[" + ",".join(canonical_json(v) for v in value) + "]"
    if isinstance(value, dict):
        if not all(isinstance(k, str) for k in value):
            raise TypeError("canonical_json: object member names must be strings")
        keys = sorted(value, key=lambda k: k.encode("utf-16-be", "surrogatepass"))
        return "{" + ",".join(_string(k) + ":" + canonical_json(value[k]) for k in keys) + "}"
    raise TypeError(f"canonical_json: unsupported type {type(value).__name__}")


def content_hash(payload: dict) -> str:
    """SHA-256, lowercase hex, of the RFC 8785 form of the ACL-mapped payload, UTF-8 encoded."""
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
