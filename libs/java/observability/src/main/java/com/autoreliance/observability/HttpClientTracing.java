package com.autoreliance.observability;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/**
 * Outgoing HTTP calls with {@code java.net.http} (task 4.5): a CLIENT span per call and the W3C trace headers injected
 * into the request, so the server continues the caller's trace (the admin-path call from {@code legacy-integration} to
 * the {@code data-readiness} cache endpoint is the Phase 1 user).
 */
public final class HttpClientTracing {

    private final Telemetry telemetry;

    public HttpClientTracing(Telemetry telemetry) {
        this.telemetry = telemetry;
    }

    public <T> HttpResponse<T> send(HttpClient client, HttpRequest.Builder request, String method, String route,
            HttpResponse.BodyHandler<T> handler) throws IOException, InterruptedException {
        Span span = telemetry.tracer().spanBuilder(method + " " + route).setSpanKind(SpanKind.CLIENT)
                .setAttribute("http.request.method", method).setAttribute("http.route", route).startSpan();
        try (Scope ignored = span.makeCurrent()) {
            telemetry.openTelemetry().getPropagators().getTextMapPropagator().inject(Context.current(), request, (b, k, v) -> b.setHeader(k, v));
            HttpResponse<T> response = client.send(request.build(), handler);
            span.setAttribute("http.response.status_code", response.statusCode());
            if (response.statusCode() >= 500) {
                span.setStatus(StatusCode.ERROR);
            }
            return response;
        } catch (IOException | RuntimeException e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }
}
