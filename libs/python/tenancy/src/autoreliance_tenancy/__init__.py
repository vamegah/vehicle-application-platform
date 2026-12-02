"""Shared tenancy library, Python (task 4.4b): Internal_Principal verification (Ed25519 JWS, public keys from the
Vault transit key through hvac), the request principal context, an ASGI middleware, tenant re-checks, and tenant-scoped
PostgreSQL access (`db` extra). The gRPC interceptor and the Neo4j builder are Java only (libs/java/tenancy)."""
from .guard import receive_in_process, require_authorized, require_same_tenant
from .keys import StaticKeys, VaultTransitKeys
from .middleware import PrincipalMiddleware, Rejection
from .principal import (OPERATOR_ROLE, TENANT_ROLES, MissingTenantError, OperatorPrincipal, RequestPrincipal,
                        TenantMismatchError, TenantPrincipal)
from .verifier import PrincipalVerificationError, PrincipalVerifier, Reason

__all__ = [
    "receive_in_process", "require_authorized", "require_same_tenant", "StaticKeys", "VaultTransitKeys",
    "PrincipalMiddleware", "Rejection", "OPERATOR_ROLE", "TENANT_ROLES", "MissingTenantError", "OperatorPrincipal",
    "RequestPrincipal", "TenantMismatchError", "TenantPrincipal", "PrincipalVerificationError", "PrincipalVerifier",
    "Reason",
]
