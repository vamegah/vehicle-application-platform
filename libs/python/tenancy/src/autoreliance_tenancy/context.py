"""The verified principal of the current request (a context variable, so it follows asyncio tasks and threads).

The caller-tenant accessors (tenant, require_tenant_id) and the operator accessor (operator) are separate (ADR-023):
require_tenant_id never returns an /admin/* target tenant, because an operator principal has no caller tenant.
"""
from __future__ import annotations

import uuid
from contextlib import contextmanager
from contextvars import ContextVar

from .principal import MissingTenantError, OperatorPrincipal, RequestPrincipal, TenantPrincipal

_CURRENT: ContextVar[RequestPrincipal | None] = ContextVar("autoreliance_principal", default=None)


@contextmanager
def bind(principal: RequestPrincipal):
    token = _CURRENT.set(principal)
    try:
        yield principal
    finally:
        _CURRENT.reset(token)


def current() -> RequestPrincipal | None:
    return _CURRENT.get()


def tenant() -> TenantPrincipal | None:
    p = _CURRENT.get()
    return p if isinstance(p, TenantPrincipal) else None


def require_tenant_id() -> uuid.UUID:
    p = tenant()
    if p is None:
        raise MissingTenantError("the current request has no tenant principal")
    return p.tenant_id


def operator() -> OperatorPrincipal | None:
    p = _CURRENT.get()
    return p if isinstance(p, OperatorPrincipal) else None
