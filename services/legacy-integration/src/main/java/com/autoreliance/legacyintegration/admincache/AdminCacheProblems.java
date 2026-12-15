package com.autoreliance.legacyintegration.admincache;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * The problem bodies of the admin-cache port (task 7.17): the AdminProblem of contracts/openapi/admin.yaml, an RFC 9457 Problem with the
 * platform type URI, {@code detail}, {@code instance}, {@code traceId}, and a {@code correlationId}, as {@code application/problem+json}.
 */
final class AdminCacheProblems {
    static final String BASE = "https://errors.autoreliance.example/";
    static final JsonMapper JSON = JsonMapper.builder().build();
    private AdminCacheProblems() {
    }
    static ObjectNode body(int status, String slug, String title, String detail, String instance, String traceId) {
        ObjectNode body = JSON.createObjectNode();
        body.put("type", BASE + slug);
        body.put("title", title);
        body.put("status", status);
        body.put("detail", detail);
        body.put("instance", instance);
        body.put("traceId", traceId);
        body.put("correlationId", UUID.randomUUID().toString());
        return body;
    }
    static void write(HttpServletResponse response, ObjectNode body) throws IOException {
        response.setStatus(body.get("status").asInt());
        response.setContentType("application/problem+json");
        response.getOutputStream().write(JSON.writeValueAsString(body).getBytes(StandardCharsets.UTF_8));
    }
    static ObjectNode notFound(String instance, String traceId) {
        return body(404, "not-found", "Not Found", "no such tenant", instance, traceId);
    }
    static ObjectNode unavailable(String detail, String instance, String traceId) {
        return body(503, "service-unavailable", "Service Unavailable", detail, instance, traceId);
    }
}
