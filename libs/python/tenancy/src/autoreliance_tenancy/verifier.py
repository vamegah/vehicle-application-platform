"""Internal_Principal verification (task 4.4b; the same rules as com.autoreliance.tenancy.PrincipalVerifier).

A compact JWS signed with Ed25519 (alg EdDSA) by the Vault transit key internal-principal, kid
internal-principal:<version>. Deliberately narrow: one algorithm, a fixed header (alg, typ, kid), a fixed claim set
(iss, aud, sub, roles, tenantId, targetTenantId, traceId, iat, exp, optional nbf and jti), duplicate members rejected,
and every check fails closed. iss is autoreliance-gateway; aud names the receiving context; exp is at most 5 minutes
after iat, with 30 s clock skew. A platform-operator principal holds no other role and no tenantId; every other
principal has a tenantId and only tenant roles; targetTenantId is for operator principals only.
"""
from __future__ import annotations

import base64
import binascii
import enum
import json
import re
import time
import uuid
from datetime import datetime, timezone
from typing import Callable

from cryptography.exceptions import InvalidSignature

from .keys import KeySource
from .principal import _VERIFIED, OPERATOR_ROLE, TENANT_ROLES, OperatorPrincipal, RequestPrincipal, TenantPrincipal

ISSUER = "autoreliance-gateway"
MAX_LIFETIME = 300
CLOCK_SKEW = 30
MAX_TOKEN_LENGTH = 8192
_HEADER_FIELDS = {"alg", "typ", "kid"}
_CLAIMS = {"iss", "aud", "sub", "roles", "tenantId", "targetTenantId", "traceId", "iat", "exp", "nbf", "jti"}
_SEGMENT = re.compile(r"^[A-Za-z0-9_-]+$")
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_TRACE = re.compile(r"^[0-9a-f]{32}$")


class Reason(enum.Enum):
    MISSING = "MISSING"
    MALFORMED = "MALFORMED"
    UNSUPPORTED_ALGORITHM = "UNSUPPORTED_ALGORITHM"
    UNKNOWN_KEY = "UNKNOWN_KEY"
    BAD_SIGNATURE = "BAD_SIGNATURE"
    WRONG_ISSUER = "WRONG_ISSUER"
    WRONG_AUDIENCE = "WRONG_AUDIENCE"
    EXPIRED = "EXPIRED"
    NOT_YET_VALID = "NOT_YET_VALID"
    LIFETIME_TOO_LONG = "LIFETIME_TOO_LONG"
    INVALID_CLAIMS = "INVALID_CLAIMS"


class PrincipalVerificationError(Exception):
    """The principal is missing or failed verification. The message never contains the token."""

    def __init__(self, reason: Reason, detail: str):
        super().__init__(f"{reason.value}: {detail}")
        self.reason = reason


def _fail(reason: Reason, detail: str):
    raise PrincipalVerificationError(reason, detail)


def _no_duplicates(pairs):
    out = {}
    for k, v in pairs:
        if k in out:
            raise ValueError(f"duplicate member {k}")
        out[k] = v
    return out


def _b64(segment: str) -> bytes:
    try:
        return base64.b64decode(segment + "=" * (-len(segment) % 4), altchars=b"-_", validate=True)
    except (binascii.Error, ValueError):
        _fail(Reason.MALFORMED, "segment is not base64url")


def _json(segment: str, what: str) -> dict:
    try:
        value = json.loads(_b64(segment).decode("utf-8"), object_pairs_hook=_no_duplicates)
    except (UnicodeDecodeError, ValueError):
        _fail(Reason.MALFORMED, f"{what} is not JSON")
    if not isinstance(value, dict):
        _fail(Reason.MALFORMED, f"{what} is not a JSON object")
    return value


def _int(claims: dict, name: str) -> int:
    v = claims.get(name)
    if not isinstance(v, int) or isinstance(v, bool):
        _fail(Reason.INVALID_CLAIMS, f"{name} must be an integer NumericDate")
    return v


def _uuid_claim(claims: dict, name: str) -> uuid.UUID | None:
    v = claims.get(name)
    if v is None:
        return None
    if not isinstance(v, str) or not _UUID.match(v):
        _fail(Reason.INVALID_CLAIMS, f"{name} must be a lowercase UUID")
    return uuid.UUID(v)


class PrincipalVerifier:
    def __init__(self, keys: KeySource, clock: Callable[[], float] = time.time):
        self._keys, self._clock = keys, clock

    def verify(self, token: str | None, audience: str) -> RequestPrincipal:
        """Verify token for audience; return the TenantPrincipal or OperatorPrincipal."""
        if not token:
            _fail(Reason.MISSING, "no Internal_Principal")
        if len(token) > MAX_TOKEN_LENGTH:
            _fail(Reason.MALFORMED, "token too long")
        parts = token.split(".")
        if len(parts) != 3 or not all(_SEGMENT.match(p) for p in parts):
            _fail(Reason.MALFORMED, "not a compact JWS")
        header = _json(parts[0], "header")
        extra = set(header) - _HEADER_FIELDS
        if extra:
            _fail(Reason.MALFORMED, f"unexpected header field {sorted(extra)[0]}")
        if header.get("alg") != "EdDSA":
            _fail(Reason.UNSUPPORTED_ALGORITHM, "alg must be EdDSA")
        if "typ" in header and header["typ"] != "JWT":
            _fail(Reason.MALFORMED, "typ must be JWT")
        kid = header.get("kid")
        key = self._keys.find(kid) if isinstance(kid, str) else None
        if key is None:
            _fail(Reason.UNKNOWN_KEY, f"unknown kid {kid if isinstance(kid, str) else '(none)'}")
        signature = _b64(parts[2])
        try:
            if len(signature) != 64:
                raise InvalidSignature()
            key.verify(signature, f"{parts[0]}.{parts[1]}".encode("ascii"))
        except InvalidSignature:
            _fail(Reason.BAD_SIGNATURE, "signature does not verify")
        return self._claims(_json(parts[1], "payload"), audience)

    def _claims(self, c: dict, audience: str) -> RequestPrincipal:
        extra = set(c) - _CLAIMS
        if extra:
            _fail(Reason.INVALID_CLAIMS, f"unexpected claim {sorted(extra)[0]}")
        if c.get("iss") != ISSUER:
            _fail(Reason.WRONG_ISSUER, f"iss must be {ISSUER}")
        aud = c.get("aud")
        if not audience or not (aud == audience or (isinstance(aud, list) and audience in [a for a in aud if isinstance(a, str)])):
            _fail(Reason.WRONG_AUDIENCE, f"aud does not name {audience}")
        now = self._clock()
        iat, exp = _int(c, "iat"), _int(c, "exp")
        if now > exp + CLOCK_SKEW:
            _fail(Reason.EXPIRED, f"expired at {exp}")
        if iat > now + CLOCK_SKEW:
            _fail(Reason.NOT_YET_VALID, "issued in the future")
        if "nbf" in c and _int(c, "nbf") > now + CLOCK_SKEW:
            _fail(Reason.NOT_YET_VALID, "not valid yet")
        if exp <= iat or exp - iat > MAX_LIFETIME:
            _fail(Reason.LIFETIME_TOO_LONG, f"exp must be after iat and within {MAX_LIFETIME} s")
        sub = c.get("sub")
        if not isinstance(sub, str) or not sub or len(sub) > 256:
            _fail(Reason.INVALID_CLAIMS, "sub is missing or too long")
        trace = c.get("traceId")
        if not isinstance(trace, str) or not _TRACE.match(trace):
            _fail(Reason.INVALID_CLAIMS, "traceId must be 32 lowercase hex")
        roles = c.get("roles")
        if not isinstance(roles, list) or not roles:
            _fail(Reason.INVALID_CLAIMS, "roles must be a non-empty array")
        for r in roles:
            if not isinstance(r, str) or not (r in TENANT_ROLES or r == OPERATOR_ROLE):
                _fail(Reason.INVALID_CLAIMS, f"unknown role {r!r}")
        tenant, target = _uuid_claim(c, "tenantId"), _uuid_claim(c, "targetTenantId")
        expires = datetime.fromtimestamp(exp, tz=timezone.utc)
        if OPERATOR_ROLE in roles:
            if set(roles) != {OPERATOR_ROLE}:
                _fail(Reason.INVALID_CLAIMS, "a platform-operator principal holds no tenant role")
            if tenant is not None:
                _fail(Reason.INVALID_CLAIMS, "a platform-operator principal carries no tenantId")
            return OperatorPrincipal(sub, target, trace, audience, expires, _VERIFIED)
        if tenant is None:
            _fail(Reason.INVALID_CLAIMS, "a tenant principal carries tenantId")
        if target is not None:
            _fail(Reason.INVALID_CLAIMS, "targetTenantId is for platform-operator principals only")
        return TenantPrincipal(sub, frozenset(roles), tenant, trace, audience, expires, _VERIFIED)
