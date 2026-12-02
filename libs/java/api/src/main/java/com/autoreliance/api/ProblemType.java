package com.autoreliance.api;

/** The problem types of the platform (RFC 9457 {@code type} = {@value #BASE}{@code <slug>}). */
public enum ProblemType {
    BAD_REQUEST(400, "bad-request", "Bad Request"),
    UNAUTHORIZED(401, "unauthorized", "Unauthorized"),
    FORBIDDEN(403, "forbidden", "Forbidden"),
    NOT_FOUND(404, "not-found", "Not Found"),
    PAYLOAD_TOO_LARGE(413, "payload-too-large", "Payload Too Large"),
    INTERNAL_ERROR(500, "internal-error", "Internal Server Error"),
    GATEWAY_TIMEOUT(504, "gateway-timeout", "Gateway Timeout");

    public static final String BASE = "https://errors.autoreliance.example/";

    private final int status;
    private final String slug;
    private final String title;

    ProblemType(int status, String slug, String title) {
        this.status = status;
        this.slug = slug;
        this.title = title;
    }

    public int status() {
        return status;
    }

    public String uri() {
        return BASE + slug;
    }

    public String title() {
        return title;
    }
}
