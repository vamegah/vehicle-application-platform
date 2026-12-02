package com.autoreliance.tenancy;

/** A request, gRPC message, in-process call, or event names a tenant other than the verified or authorized one. */
public final class TenantMismatchException extends SecurityException {
    public TenantMismatchException(String message) {
        super(message);
    }
}
