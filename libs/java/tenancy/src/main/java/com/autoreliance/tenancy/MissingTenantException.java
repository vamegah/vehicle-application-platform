package com.autoreliance.tenancy;

/** A tenant-scoped operation ran without a verified tenant. */
public final class MissingTenantException extends IllegalStateException {
    public MissingTenantException(String message) {
        super(message);
    }
}
