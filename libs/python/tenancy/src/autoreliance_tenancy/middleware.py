"""ASGI middleware of every Python context (Req 15.10, 15.11, 15.12); works with FastAPI and any ASGI app.

The Internal_Principal arrives as Authorization: Bearer <jws> (the tenantPrincipal and platformOperator security
schemes of contracts/openapi/common/components.yaml).
- No principal, more than one, or one that fails verification: 401. A bare X-Tenant-Id is never accepted in place of
  a principal.
- Tenant routes: the principal must be a tenant principal (a principal with no tenant is rejected, 403); X-Tenant-Id,
  if present, is informational and must equal the principal's tenant (403 otherwise).
- /admin/* routes: the principal must be a platform operator whose targetTenantId equals the tenant in the path
  /admin/v<N>/<resource>/{tenantId}; X-Tenant-Id must be absent (403).
Errors are application/problem+json (RFC 9457). Every rejection goes to the listener, which the context wires to its
audit outbox. The principal is bound to autoreliance_tenancy.context for the request.
"""
from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass
from typing import Callable

from . import context
from .principal import OperatorPrincipal, TenantPrincipal
from .verifier import PrincipalVerificationError, PrincipalVerifier

TENANT_HEADER = "x-tenant-id"
PROBLEM_BASE = "https://errors.autoreliance.example/"  # the same type URIs as autoreliance_api.problems.BASE
_ADMIN = re.compile(r"^/admin/v[0-9]+/[a-z][a-z0-9-]*/([^/]+)(?:/.*)?$")


@dataclass(frozen=True)
class Rejection:
    """One rejected call, for the audit outbox. kind: UNAUTHENTICATED, TENANT_MISMATCH, NO_TENANT, NOT_OPERATOR."""
    kind: str
    reason: str
    subject: str | None
    principal_tenant: str | None
    claimed_tenant: str | None
    route: str


class PrincipalMiddleware:
    def __init__(self, app, verifier: PrincipalVerifier, audience: str, open_paths=(),
                 listener: Callable[[Rejection], None] | None = None):
        self.app, self._verifier, self._audience = app, verifier, audience
        self._open = frozenset(open_paths)
        self._listener = listener or (lambda r: None)

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        if scope["type"] == "http" and path in self._open:
            await self.app(scope, receive, send)
            return
        headers = [(k.decode("latin-1").lower(), v.decode("latin-1")) for k, v in scope.get("headers", [])]
        tenants = [v for k, v in headers if k == TENANT_HEADER]
        claimed = tenants[0] if tenants else None
        auth = [v for k, v in headers if k == "authorization"]
        if len(auth) != 1 or not auth[0].startswith("Bearer "):
            reason = ("more than one Authorization header" if len(auth) > 1
                      else "a bare X-Tenant-Id without a verified Internal_Principal is rejected" if claimed is not None
                      else "no Internal_Principal")
            await self._reject(scope, send, 401, Rejection("UNAUTHENTICATED", reason, None, None, claimed, path))
            return
        try:
            principal = self._verifier.verify(auth[0][len("Bearer "):].strip(), self._audience)
        except PrincipalVerificationError as e:
            await self._reject(scope, send, 401, Rejection("UNAUTHENTICATED", str(e), None, None, claimed, path))
            return
        denied = self._check_admin(principal, path, tenants) if path.startswith("/admin/") else self._check_tenant(principal, path, tenants)
        if denied is not None:
            await self._reject(scope, send, 403, denied)
            return
        with context.bind(principal):
            await self.app(scope, receive, send)

    @staticmethod
    def _check_tenant(principal, path, tenants) -> Rejection | None:
        if not isinstance(principal, TenantPrincipal):
            return Rejection("NO_TENANT", "a principal with no tenant may call only /admin/ routes", principal.subject, None, None, path)
        own = str(principal.tenant_id)
        for t in tenants:
            if t != own:
                return Rejection("TENANT_MISMATCH", "X-Tenant-Id differs from the principal tenant", principal.subject, own, t, path)
        return None

    @staticmethod
    def _check_admin(principal, path, tenants) -> Rejection | None:
        if not isinstance(principal, OperatorPrincipal):
            own = str(principal.tenant_id) if isinstance(principal, TenantPrincipal) else None
            return Rejection("NOT_OPERATOR", "/admin/ routes need the platform-operator role", principal.subject, own, None, path)
        m = _ADMIN.match(path)
        path_tenant = m.group(1) if m else None
        if path_tenant is None or principal.target_tenant_id is None or str(principal.target_tenant_id) != path_tenant:
            return Rejection("NOT_OPERATOR", "the principal targetTenantId does not match the path tenant", principal.subject, None,
                             path_tenant, path)
        if tenants:
            return Rejection("TENANT_MISMATCH", "an operator call carries no X-Tenant-Id", principal.subject, None, tenants[0], path)
        return None

    async def _reject(self, scope, send, status: int, rejection: Rejection):
        self._listener(rejection)
        if scope["type"] != "http":
            await send({"type": "websocket.close", "code": 1008})
            return
        # The Problem schema of contracts/openapi/common/components.yaml: a type URI and a correlationId are required.
        body = json.dumps({"type": PROBLEM_BASE + ("unauthorized" if status == 401 else "forbidden"),
                           "title": "Unauthorized" if status == 401 else "Forbidden", "status": status,
                           "detail": rejection.reason, "correlationId": str(uuid.uuid4())}).encode("utf-8")
        headers = [(b"content-type", b"application/problem+json"), (b"content-length", str(len(body)).encode())]
        if status == 401:
            headers.append((b"www-authenticate", b"Bearer"))
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body})
