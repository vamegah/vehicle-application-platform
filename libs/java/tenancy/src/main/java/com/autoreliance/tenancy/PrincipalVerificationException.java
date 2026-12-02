package com.autoreliance.tenancy;

/** The Internal_Principal is missing or failed verification. The message never contains the token. */
public final class PrincipalVerificationException extends Exception {

    public enum Reason {
        MISSING, MALFORMED, UNSUPPORTED_ALGORITHM, UNKNOWN_KEY, BAD_SIGNATURE, WRONG_ISSUER, WRONG_AUDIENCE, EXPIRED,
        NOT_YET_VALID, LIFETIME_TOO_LONG, INVALID_CLAIMS
    }

    private final Reason reason;

    public PrincipalVerificationException(Reason reason, String detail) {
        super(reason + ": " + detail);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
