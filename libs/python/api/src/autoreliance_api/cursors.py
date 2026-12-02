"""Opaque, signed, tenant-bound cursors (Req 12.11, 12.12; the Java CursorCodec, the same format, so a cursor issued by
one language verifies in the other with the same keys). A cursor is base64url(payload) "." base64url(HMAC-SHA256),
payload {"v":1,"kid","t":tenantId,"p":position,"e":expiresAtEpochSeconds}. The current key signs; every key in the set
verifies. A malformed, over-long, unknown-key, tampered, expired, or other-tenant cursor is a 400 (pointer /cursor) with
one generic reason. Keys come from Vault KV v2 `kv/platform/api/cursor-signing` (fields kid, key, previousKid,
previousKey), read once at startup by the component (codec_from_fields)."""
from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import re
import time
from typing import Callable

from .problems import ApiError, FieldError

MAX_LENGTH = 512
DEFAULT_TTL = 3600
VAULT_PATH = "platform/api/cursor-signing"
INVALID = "The cursor is invalid or expired."
_KID = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_SEGMENT = re.compile(r"^[A-Za-z0-9_-]+$")


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(segment: str) -> bytes:
    return base64.b64decode(segment + "=" * (-len(segment) % 4), altchars=b"-_", validate=True)


def invalid() -> ApiError:
    return ApiError.bad_request(INVALID, FieldError("/cursor", INVALID))


class CursorCodec:
    def __init__(self, keys: dict[str, bytes], current_kid: str, ttl: int = DEFAULT_TTL, clock: Callable[[], float] = time.time):
        if current_kid not in keys:
            raise ValueError("the current cursor key is missing")
        for kid, key in keys.items():
            if not _KID.match(kid) or not isinstance(key, (bytes, bytearray)) or len(key) < 32:
                raise ValueError("a cursor key has a valid kid and at least 32 bytes")
        self._keys, self._kid, self._ttl, self._clock = dict(keys), current_kid, ttl, clock

    def issue(self, principal, position: str) -> str:
        if not position:
            raise ValueError("a cursor needs a position")
        payload = {"v": 1, "kid": self._kid, "t": str(principal.tenant_id), "p": position, "e": int(self._clock()) + self._ttl}
        body = _b64(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        cursor = f"{body}.{_b64(self._mac(self._keys[self._kid], body))}"
        if len(cursor) > MAX_LENGTH:
            raise ValueError(f"the position is too long for a cursor of {MAX_LENGTH} characters")
        return cursor

    def position(self, principal, cursor: str | None) -> str:
        if not isinstance(cursor, str) or not cursor or len(cursor) > MAX_LENGTH or cursor.count(".") != 1:
            raise invalid()
        body, sig = cursor.split(".")
        if not _SEGMENT.match(body) or not _SEGMENT.match(sig):
            raise invalid()
        try:
            payload = json.loads(_unb64(body).decode("utf-8"))
            signature = _unb64(sig)
        except (binascii.Error, ValueError, UnicodeDecodeError):
            raise invalid() from None
        if not isinstance(payload, dict) or payload.get("v") != 1:
            raise invalid()
        key = self._keys.get(payload.get("kid")) if isinstance(payload.get("kid"), str) else None
        if key is None or not hmac.compare_digest(self._mac(key, body), signature):
            raise invalid()
        if payload.get("t") != str(principal.tenant_id):
            raise invalid()
        expires = payload.get("e")
        if not isinstance(expires, int) or isinstance(expires, bool) or self._clock() >= expires:
            raise invalid()
        position = payload.get("p")
        if not isinstance(position, str) or not position:
            raise invalid()
        return position

    @staticmethod
    def _mac(key: bytes, body: str) -> bytes:
        return hmac.new(key, body.encode("ascii"), hashlib.sha256).digest()


def codec_from_fields(fields: dict, ttl: int = DEFAULT_TTL, clock: Callable[[], float] = time.time) -> CursorCodec:
    """A codec from the KV fields of kv/platform/api/cursor-signing (kid, key base64, optional previousKid/previousKey)."""
    kid, key = fields.get("kid"), fields.get("key")
    if not isinstance(kid, str) or not isinstance(key, str):
        raise ValueError("the cursor signing secret has no kid and key")
    keys = {kid: base64.b64decode(key)}
    if isinstance(fields.get("previousKid"), str) and isinstance(fields.get("previousKey"), str):
        keys[fields["previousKid"]] = base64.b64decode(fields["previousKey"])
    return CursorCodec(keys, kid, ttl, clock)
