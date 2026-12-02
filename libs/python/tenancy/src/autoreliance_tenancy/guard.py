"""Tenant re-checks (Req 15.11): a request tenant_id field, an event tenantId, and in-process calls between contexts in
one deployable, which carry the same verified principal object and are re-checked by the receiving context."""
from __future__ import annotations

import uuid

from .principal import MissingTenantError, RequestPrincipal, TenantMismatchError, TenantPrincipal


def require_same_tenant(principal: TenantPrincipal | None, claimed, what: str) -> None:
    if not isinstance(principal, TenantPrincipal):
        raise MissingTenantError(f"{what}: no verified tenant principal")
    if claimed is None or str(claimed) != str(principal.tenant_id):
        raise TenantMismatchError(f"{what} {claimed if claimed is not None else '(none)'} differs from the principal tenant "
                                  f"{principal.tenant_id}")


def require_authorized(authorized, tenant) -> None:
    """Raise unless tenant is one of the consumer's authorized tenants (Kafka, Req 15.6)."""
    if tenant is None or str(tenant) not in {str(t) for t in (authorized or ())}:
        raise TenantMismatchError(f"tenant {tenant} is not authorized")


def receive_in_process(principal: RequestPrincipal | None, request_tenant, receiving_context: str) -> TenantPrincipal:
    """Entry check of an in-process call from another context in the same deployable."""
    if not isinstance(principal, TenantPrincipal):
        raise MissingTenantError(f"{receiving_context}: an in-process call needs a verified tenant principal")
    require_same_tenant(principal, request_tenant, f"{receiving_context} request tenant")
    return principal


def as_uuid(value) -> uuid.UUID:
    return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))
