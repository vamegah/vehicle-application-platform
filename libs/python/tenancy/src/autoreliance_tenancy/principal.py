"""Verified principals (task 4.4b). Only the verifier creates them: the constructors check a private marker.

The two kinds keep the tenants apart by type (ADR-023): the caller's tenant is readable only from a TenantPrincipal
(tenant_id), and the target tenant of an /admin/* call only from an OperatorPrincipal (target_tenant_id). Neither type
has an attribute that returns the other's tenant.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime

OPERATOR_ROLE = "platform-operator"
TENANT_ROLES = frozenset({"release-manager", "firmware-engineer", "configuration-engineer", "data-engineer", "auditor",
                          "tenant-administrator"})
_VERIFIED = object()


@dataclass(frozen=True)
class TenantPrincipal:
    subject: str
    roles: frozenset
    tenant_id: uuid.UUID
    trace_id: str
    audience: str
    expires_at: datetime
    _marker: object = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        if self._marker is not _VERIFIED:
            raise TypeError("a TenantPrincipal comes from PrincipalVerifier.verify only")


@dataclass(frozen=True)
class OperatorPrincipal:
    """A platform-operator principal: not tenant-scoped; target_tenant_id is the /admin/* target, never a caller tenant."""
    subject: str
    target_tenant_id: uuid.UUID | None
    trace_id: str
    audience: str
    expires_at: datetime
    _marker: object = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        if self._marker is not _VERIFIED:
            raise TypeError("an OperatorPrincipal comes from PrincipalVerifier.verify only")

    @property
    def operator_principal(self) -> str:
        return self.subject

    @property
    def roles(self) -> frozenset:
        return frozenset({OPERATOR_ROLE})


RequestPrincipal = TenantPrincipal | OperatorPrincipal


class MissingTenantError(RuntimeError):
    """A tenant-scoped operation ran without a verified tenant."""


class TenantMismatchError(PermissionError):
    """A request, in-process call, or event names a tenant other than the verified or authorized one."""
