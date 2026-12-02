package com.autoreliance.api;

import java.util.List;

/** A request the context rejects with a problem+json response. {@code detail} is shown to the caller: never a secret. */
public final class ApiException extends RuntimeException {

    /** One field-level error: a JSON Pointer to the field or parameter, and a message. */
    public record FieldError(String pointer, String message) {
    }

    private final ProblemType type;
    private final String detail;
    private final String code;
    private final List<FieldError> errors;

    public ApiException(ProblemType type, String detail, String code, List<FieldError> errors) {
        super(type + ": " + detail);
        this.type = type;
        this.detail = detail;
        this.code = code;
        this.errors = errors == null ? List.of() : List.copyOf(errors);
    }

    public static ApiException badRequest(String detail, FieldError... errors) {
        return new ApiException(ProblemType.BAD_REQUEST, detail, null, List.of(errors));
    }

    /** The single body for a missing entity and for an entity of another tenant (Req 12.10, 15.4). */
    public static ApiException notFound() {
        return new ApiException(ProblemType.NOT_FOUND, Problems.NOT_FOUND_DETAIL, null, List.of());
    }

    public ProblemType type() {
        return type;
    }

    public String detail() {
        return detail;
    }

    public String code() {
        return code;
    }

    public List<FieldError> errors() {
        return errors;
    }
}
