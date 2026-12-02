package com.autoreliance.api;

import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.tenancy.MissingTenantException;
import com.autoreliance.tenancy.PrincipalVerificationException;
import com.autoreliance.tenancy.TenantMismatchException;
import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * RFC 9457 {@code application/problem+json} bodies (Req 12.10; contracts/openapi/common/components.yaml {@code Problem}):
 * {@code type}, {@code title}, {@code status}, {@code detail}, {@code correlationId} (a new UUID per response, logged
 * with the trace ID), {@code traceId}, and optional {@code code} and {@code errors}. {@code instance} is never set, so a
 * cross-tenant 404 and a missing-entity 404 have the same body apart from correlationId and traceId. Bodies never carry
 * a credential, a stack trace, or the message of an unexpected exception.
 */
public final class Problems {

    public static final String CONTENT_TYPE = "application/problem+json";
    public static final String NOT_FOUND_DETAIL = "The requested resource does not exist.";
    private static final System.Logger LOG = System.getLogger(Problems.class.getName());

    /** A status and its body, ready to write with {@link ApiEnvelope#write}. */
    public record Response(int status, ObjectNode body) {
    }

    private Problems() {
    }

    public static Response of(ProblemType type, String detail, String code, List<FieldError> errors, String traceId) {
        ObjectNode body = ApiEnvelope.MAPPER.createObjectNode();
        body.put("type", type.uri());
        body.put("title", type.title());
        body.put("status", type.status());
        if (detail != null && !detail.isEmpty()) {
            body.put("detail", detail);
        }
        String correlationId = UUID.randomUUID().toString();
        body.put("correlationId", correlationId);
        if (traceId != null && ApiEnvelope.TRACE_ID.matcher(traceId).matches()) {
            body.put("traceId", traceId);
        }
        if (code != null) {
            body.put("code", code);
        }
        if (errors != null && !errors.isEmpty()) {
            ArrayNode list = body.putArray("errors");
            errors.forEach(e -> list.addObject().put("pointer", e.pointer()).put("message", e.message()));
        }
        LOG.log(type.status() >= 500 ? System.Logger.Level.ERROR : System.Logger.Level.INFO,
                "problem {0} {1} correlationId={2} traceId={3}", type.status(), type.uri(), correlationId, traceId);
        return new Response(type.status(), body);
    }

    /** The one 404 body, for a missing entity and for another tenant's entity alike. */
    public static Response notFound(String traceId) {
        return of(ProblemType.NOT_FOUND, NOT_FOUND_DETAIL, null, List.of(), traceId);
    }

    /**
     * Maps an exception: {@link ApiException} to its type; principal failures to 401; tenant mismatches to 403;
     * downstream timeouts to 504; anything else to 500 with a generic detail (the cause is logged, not returned).
     */
    public static Response from(Throwable error, String traceId) {
        Throwable e = error;
        if (e instanceof ApiException api) {
            return of(api.type(), api.detail(), api.code(), api.errors(), traceId);
        }
        if (e instanceof PrincipalVerificationException || e instanceof MissingTenantException) {
            return of(ProblemType.UNAUTHORIZED, "A verified principal is required.", null, List.of(), traceId);
        }
        if (e instanceof TenantMismatchException) {
            return of(ProblemType.FORBIDDEN, "The request names a tenant other than the caller's.", null, List.of(), traceId);
        }
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof TimeoutException || t instanceof HttpTimeoutException || t instanceof SocketTimeoutException) {
                return of(ProblemType.GATEWAY_TIMEOUT, "A downstream dependency did not answer in time.", null, List.of(), traceId);
            }
        }
        LOG.log(System.Logger.Level.ERROR, "unexpected error, traceId=" + traceId, e);
        return of(ProblemType.INTERNAL_ERROR, "An unexpected error occurred.", null, List.of(), traceId);
    }
}
