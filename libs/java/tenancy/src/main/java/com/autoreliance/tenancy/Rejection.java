package com.autoreliance.tenancy;

/**
 * One rejected call, reported to the {@link Listener} so the context can write {@code audit.event.recorded} through its
 * outbox (the library has no database). Never carries the token.
 *
 * @param subject         the verified principal's subject, or null when verification failed
 * @param principalTenant the verified tenant, or null
 * @param claimedTenant   the tenant the call named ({@code X-Tenant-Id}, {@code tenant_id}, path), or null
 * @param route           the HTTP path or the gRPC full method name
 */
public record Rejection(Kind kind, String reason, String subject, String principalTenant, String claimedTenant, String route) {

    public enum Kind {
        /** No principal, or the principal failed verification (HTTP 401, gRPC UNAUTHENTICATED). */
        UNAUTHENTICATED,
        /** The call names a tenant other than the principal's (HTTP 403, gRPC PERMISSION_DENIED). */
        TENANT_MISMATCH,
        /** A principal with no tenant called a tenant-scoped route. */
        NO_TENANT,
        /** A non-operator principal called an {@code /admin/*} route, or the target tenant does not match the path. */
        NOT_OPERATOR
    }

    @FunctionalInterface
    public interface Listener {
        void rejected(Rejection rejection);

        Listener NONE = r -> { };
    }
}
