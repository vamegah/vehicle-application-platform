package com.autoreliance.observability;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Set;

/**
 * HTTP server span and request metrics (task 4.5). Extracts W3C {@code traceparent}/{@code tracestate} from the request,
 * starts a SERVER span for the request, makes it current for the handler (so logs, outbox writes, and outgoing calls
 * carry its trace), and records {@link PlatformMetrics} request, error, and latency series. The route label is the
 * Spring MVC route template when the handler set one ({@value #ROUTE_ATTRIBUTE}), else {@code unmatched}, so raw paths
 * (which may hold IDs) never become labels. Register it before the tenancy filter so rejected calls are traced too.
 */
public final class HttpServerTracingFilter implements Filter {

    public static final String ROUTE_ATTRIBUTE = "org.springframework.web.servlet.HandlerMapping.bestMatchingPattern";
    private static final TextMapGetter<HttpServletRequest> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(HttpServletRequest carrier) {
            return Collections.list(carrier.getHeaderNames());
        }

        @Override
        public String get(HttpServletRequest carrier, String key) {
            return carrier == null ? null : carrier.getHeader(key);
        }
    };

    private final Telemetry telemetry;
    private final PlatformMetrics metrics;
    private final Set<String> untracedPaths;

    /** {@code untracedPaths}: exact paths with neither span nor metrics (the health probe). */
    public HttpServerTracingFilter(Telemetry telemetry, PlatformMetrics metrics, Set<String> untracedPaths) {
        this.telemetry = telemetry;
        this.metrics = metrics;
        this.untracedPaths = Set.copyOf(untracedPaths);
    }

    @Override
    public void doFilter(ServletRequest req, ServletResponse res, FilterChain chain) throws IOException, ServletException {
        HttpServletRequest request = (HttpServletRequest) req;
        HttpServletResponse response = (HttpServletResponse) res;
        String path = request.getRequestURI().substring(request.getContextPath().length());
        if (untracedPaths.contains(path)) {
            chain.doFilter(req, res);
            return;
        }
        Context parent = telemetry.openTelemetry().getPropagators().getTextMapPropagator().extract(Context.root(), request, GETTER);
        Span span = telemetry.tracer().spanBuilder(request.getMethod()).setParent(parent).setSpanKind(SpanKind.SERVER)
                .setAttribute("http.request.method", request.getMethod()).setAttribute("url.path", path).startSpan();
        long start = System.nanoTime();
        Throwable failure = null;
        try (Scope ignored = span.makeCurrent()) {
            chain.doFilter(req, res);
        } catch (IOException | ServletException | RuntimeException e) {
            failure = e;
            throw e;
        } finally {
            int status = failure != null && response.getStatus() < 500 ? 500 : response.getStatus();
            Object template = request.getAttribute(ROUTE_ATTRIBUTE);
            String route = template instanceof String s && !s.isEmpty() ? s : "unmatched";
            span.updateName(request.getMethod() + " " + route);
            span.setAttribute("http.route", route);
            span.setAttribute("http.response.status_code", status);
            if (status >= 500) {
                span.setStatus(StatusCode.ERROR);
            }
            if (failure != null) {
                span.recordException(failure);
            }
            span.end();
            metrics.httpRequest(route, request.getMethod(), status, Duration.ofNanos(System.nanoTime() - start));
        }
    }
}
