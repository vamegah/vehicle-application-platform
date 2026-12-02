package com.autoreliance.observability;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executors;

/**
 * {@code GET /metrics} in the Prometheus text format on the internal management port (default {@value #DEFAULT_PORT},
 * decided by the user on 2026-12-02). Not routed by the gateway and not part of the OpenAPI contracts. Other paths are
 * 404, other methods 405. Pre-scrape hooks (consumer lag sampling) run before each scrape; a failing hook is logged and
 * the scrape still answers with the last values.
 */
public final class MetricsEndpoint implements AutoCloseable {

    public static final int DEFAULT_PORT = 9464;
    public static final String CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8";
    private static final System.Logger LOG = System.getLogger(MetricsEndpoint.class.getName());
    private final HttpServer server;

    public interface Hook {
        void run() throws Exception;
    }

    private MetricsEndpoint(HttpServer server) {
        this.server = server;
    }

    /** Starts the endpoint; {@code port} 0 picks a free port (tests). */
    public static MetricsEndpoint start(String bindAddress, int port, PlatformMetrics metrics, List<Hook> beforeScrape) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(bindAddress, port), 0);
        server.createContext("/", exchange -> handle(exchange, metrics, beforeScrape));
        server.setExecutor(Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "metrics-endpoint");
            t.setDaemon(true);
            return t;
        }));
        server.start();
        return new MetricsEndpoint(server);
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private static void handle(HttpExchange exchange, PlatformMetrics metrics, List<Hook> hooks) throws IOException {
        try (exchange) {
            if (!"/metrics".equals(exchange.getRequestURI().getPath())) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            if (!"GET".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            for (Hook h : hooks) {
                try {
                    h.run();
                } catch (Exception e) {
                    LOG.log(System.Logger.Level.WARNING, "pre-scrape hook failed: {0}", e.toString());
                }
            }
            byte[] body = metrics.scrape().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", CONTENT_TYPE);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
