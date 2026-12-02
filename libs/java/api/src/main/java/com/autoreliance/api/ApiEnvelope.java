package com.autoreliance.api;

import com.autoreliance.tenancy.TenantPrincipal;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The success envelope of every tenant route (api-standards.md, contracts/openapi/common/components.yaml {@code Meta}
 * and {@code ListMeta}, Req 12.9, 12.11): {@code { "data": ..., "meta": { "traceId", "tenantId" } }}, and for a page
 * {@code meta.nextCursor} (null on the last page). The tenant always comes from the verified {@link TenantPrincipal},
 * never from the request.
 */
public final class ApiEnvelope {

    public static final String CONTENT_TYPE = "application/json";
    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final Pattern TRACE_ID = Pattern.compile("^[0-9a-f]{32}$");

    private ApiEnvelope() {
    }

    /** {@code { data, meta { traceId, tenantId } }}. */
    public static ObjectNode of(JsonNode data, TenantPrincipal principal, String traceId) {
        ObjectNode body = MAPPER.createObjectNode();
        body.set("data", data == null ? MAPPER.nullNode() : data);
        meta(body, principal, traceId);
        return body;
    }

    /** {@code { data: [items], meta { traceId, tenantId, nextCursor } }}; {@code nextCursor} null on the last page. */
    public static ObjectNode page(ArrayNode items, TenantPrincipal principal, String traceId, String nextCursor) {
        ObjectNode body = MAPPER.createObjectNode();
        body.set("data", items == null ? MAPPER.createArrayNode() : items);
        ObjectNode meta = meta(body, principal, traceId);
        if (nextCursor == null) {
            meta.putNull("nextCursor");
        } else {
            meta.put("nextCursor", nextCursor);
        }
        return body;
    }

    /** Serializes a body with the Jackson 3 {@code JsonMapper} (ADR-006). */
    public static String write(JsonNode body) {
        return MAPPER.writeValueAsString(body);
    }

    /** The mapper the library writes with (tests assert it is the Jackson 3 JsonMapper). */
    public static JsonMapper mapper() {
        return MAPPER;
    }

    private static ObjectNode meta(ObjectNode body, TenantPrincipal principal, String traceId) {
        if (principal == null) {
            throw new IllegalArgumentException("the envelope needs the verified tenant principal");
        }
        if (traceId == null || !TRACE_ID.matcher(traceId).matches()) {
            throw new IllegalArgumentException("traceId must be 32 lowercase hex");
        }
        ObjectNode meta = body.putObject("meta");
        meta.put("traceId", traceId);
        meta.put("tenantId", principal.tenantId().toString());
        return meta;
    }
}
