package com.autoreliance.tenancy;

import java.time.Instant;
import java.util.Set;

/**
 * A verified Internal_Principal. Only {@link PrincipalVerifier} creates one (the implementations have package-private
 * constructors), so code that receives a {@code RequestPrincipal} knows its signature, expiry, and audience were
 * checked.
 *
 * <p>The two kinds keep the tenants apart by type (ADR-023): the caller's tenant is readable only from a
 * {@link TenantPrincipal}, and the target tenant of an {@code /admin/*} call only from an {@link OperatorPrincipal}.
 * Neither type has an accessor that returns the other's tenant.
 */
public sealed interface RequestPrincipal permits TenantPrincipal, OperatorPrincipal {

    /** The {@code sub} claim. */
    String subject();

    Set<String> roles();

    /** W3C trace ID of the request the gateway minted the principal for (32 lowercase hex). */
    String traceId();

    /** The audience the principal was verified for (the receiving context). */
    String audience();

    Instant expiresAt();
}
