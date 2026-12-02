package com.autoreliance.tenancy;

import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * A platform-operator principal (ADR-023): not tenant-scoped, no tenant role, and no caller tenant. The target tenant of
 * an {@code /admin/*} call is a separate, explicit value ({@link #targetTenantId()}) and is never the caller's tenant.
 */
public final class OperatorPrincipal implements RequestPrincipal {

    public static final String ROLE = "platform-operator";

    private final String subject;
    private final UUID targetTenantId;
    private final String traceId;
    private final String audience;
    private final Instant expiresAt;

    OperatorPrincipal(String subject, UUID targetTenantId, String traceId, String audience, Instant expiresAt) {
        this.subject = subject;
        this.targetTenantId = targetTenantId;
        this.traceId = traceId;
        this.audience = audience;
        this.expiresAt = expiresAt;
    }

    /** The operator, as recorded in the audit event's {@code operatorPrincipal} field. */
    public String operatorPrincipal() {
        return subject;
    }

    /** The tenant the operator acts on ({@code targetTenantId} claim), when the principal names one. */
    public Optional<UUID> targetTenantId() {
        return Optional.ofNullable(targetTenantId);
    }

    @Override
    public String subject() {
        return subject;
    }

    @Override
    public Set<String> roles() {
        return Set.of(ROLE);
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
        return "OperatorPrincipal[operator=" + subject + ", targetTenantId=" + targetTenantId + "]";
    }
}
