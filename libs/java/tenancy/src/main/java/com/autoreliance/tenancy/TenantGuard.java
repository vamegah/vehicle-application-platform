package com.autoreliance.tenancy;

import java.util.Set;
import java.util.UUID;

/**
 * Tenant re-checks for values that name a tenant (Req 15.11): a request {@code tenant_id} field, an event
 * {@code tenantId}, and in-process calls between contexts in one deployable, which carry the same verified principal
 * object and are re-checked by the receiving context.
 */
public final class TenantGuard {

    private TenantGuard() {
    }

    /** Throws unless {@code claimed} is the principal's tenant. {@code what} names the value in the message. */
    public static void requireSameTenant(TenantPrincipal principal, String claimed, String what) {
        if (principal == null) {
            throw new MissingTenantException(what + ": no verified tenant principal");
        }
        if (claimed == null || !claimed.equals(principal.tenantId().toString())) {
            throw new TenantMismatchException(what + " " + (claimed == null ? "(none)" : claimed)
                    + " differs from the principal tenant " + principal.tenantId());
        }
    }

    /** Throws unless {@code tenant} is one of the consumer's authorized tenants (Kafka, Req 15.6). */
    public static void requireAuthorized(Set<UUID> authorized, UUID tenant) {
        if (tenant == null || authorized == null || !authorized.contains(tenant)) {
            throw new TenantMismatchException("tenant " + tenant + " is not authorized");
        }
    }

    /**
     * Entry check of an in-process call from another context in the same deployable: the caller passes the verified
     * principal it received and the tenant its request names. Returns the tenant principal for the receiving context.
     */
    public static TenantPrincipal receiveInProcess(RequestPrincipal principal, String requestTenant, String receivingContext) {
        if (!(principal instanceof TenantPrincipal tenant)) {
            throw new MissingTenantException(receivingContext + ": an in-process call needs a verified tenant principal");
        }
        requireSameTenant(tenant, requestTenant, receivingContext + " request tenant");
        return tenant;
    }
}
