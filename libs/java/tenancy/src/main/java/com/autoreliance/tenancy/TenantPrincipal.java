package com.autoreliance.tenancy;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/** A tenant-scoped principal: one of the six tenant roles and the caller's tenant. */
public final class TenantPrincipal implements RequestPrincipal {

    private final String subject;
    private final Set<String> roles;
    private final UUID tenantId;
    private final String traceId;
    private final String audience;
    private final Instant expiresAt;

    TenantPrincipal(String subject, Set<String> roles, UUID tenantId, String traceId, String audience, Instant expiresAt) {
        this.subject = subject;
        this.roles = Set.copyOf(roles);
        this.tenantId = tenantId;
        this.traceId = traceId;
        this.audience = audience;
        this.expiresAt = expiresAt;
    }

    /** The caller's tenant, taken from the verified principal only. */
    public UUID tenantId() {
        return tenantId;
    }

    @Override
    public String subject() {
        return subject;
    }

    @Override
    public Set<String> roles() {
        return roles;
    }

    @Override
    public String traceId() {
        return traceId;
    }

    @Override
    public String audience() {
        return audience;
    }

    @Override
    public Instant expiresAt() {
        return expiresAt;
    }

    @Override
    public String toString() {
        return "TenantPrincipal[subject=" + subject + ", tenantId=" + tenantId + ", roles=" + roles + "]";
    }
}
