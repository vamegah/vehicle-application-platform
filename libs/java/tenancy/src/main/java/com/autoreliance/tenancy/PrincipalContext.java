package com.autoreliance.tenancy;

import java.util.Optional;
import java.util.UUID;

/**
 * The verified principal of the current request, bound to the handling thread by {@link PrincipalFilter} and
 * {@link PrincipalServerInterceptor} for the duration of one callback, and cleared afterwards.
 *
 * <p>The caller-tenant accessors ({@link #tenant()}, {@link #requireTenantId()}) and the operator accessor
 * ({@link #operator()}) are separate (ADR-023): {@code requireTenantId()} never returns an {@code /admin/*} target
 * tenant, because an operator principal has no caller tenant.
 */
public final class PrincipalContext {

    private static final ThreadLocal<RequestPrincipal> CURRENT = new ThreadLocal<>();

    private PrincipalContext() {
    }

    /** Restores the previous binding when closed. */
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    /** Binds {@code principal} to this thread until the returned scope is closed. */
    public static Scope bind(RequestPrincipal principal) {
        RequestPrincipal previous = CURRENT.get();
        CURRENT.set(principal);
        return () -> {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    public static Optional<RequestPrincipal> current() {
        return Optional.ofNullable(CURRENT.get());
    }

    /** The caller's tenant principal; empty for an operator principal or when nothing is bound. */
    public static Optional<TenantPrincipal> tenant() {
        return CURRENT.get() instanceof TenantPrincipal t ? Optional.of(t) : Optional.empty();
    }

    /** The caller's tenant; throws {@link MissingTenantException} when the request has none. */
    public static UUID requireTenantId() {
        return tenant().map(TenantPrincipal::tenantId)
                .orElseThrow(() -> new MissingTenantException("the current request has no tenant principal"));
    }

    /** The operator principal of an {@code /admin/*} call, with its separate target tenant. */
    public static Optional<OperatorPrincipal> operator() {
        return CURRENT.get() instanceof OperatorPrincipal o ? Optional.of(o) : Optional.empty();
    }
}
