package com.autoreliance.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The platform's fixed metric set (task 4.5, Req 19.4), the same names in Java and Python. Labels never carry a tenant
 * ID, so the series count stays bounded. Prometheus names:
 * <ul>
 *   <li>{@value #REQUESTS}: HTTP requests (context, route, method, status class); request rate is its rate</li>
 *   <li>{@value #ERRORS}: HTTP 5xx responses (context, route, method); error rate is its rate</li>
 *   <li>{@value #DURATION}: HTTP latency histogram (context, route, method, status class)</li>
 *   <li>{@value #LAG}: consumer lag per consumer group, topic, and partition</li>
 *   <li>{@value #DLT}: records sent to a dead-letter topic (context, consumer group, failure kind)</li>
 *   <li>{@value #CACHE_ERRORS}: cache errors (context, cache, operation)</li>
 * </ul>
 */
public final class PlatformMetrics {

    public static final String REQUESTS = "autoreliance_http_server_requests_total";
    public static final String ERRORS = "autoreliance_http_server_errors_total";
    public static final String DURATION = "autoreliance_http_server_request_duration_seconds";
    public static final String LAG = "autoreliance_kafka_consumer_lag";
    public static final String DLT = "autoreliance_dlt_records_total";
    public static final String CACHE_ERRORS = "autoreliance_cache_errors_total";

    private final PrometheusMeterRegistry registry;
    private final String context;
    private final Map<String, AtomicLong> lag = new ConcurrentHashMap<>();

    public PlatformMetrics(String context) {
        this.registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        this.context = context;
    }

    public PrometheusMeterRegistry registry() {
        return registry;
    }

    /** One finished HTTP server request; {@code route} is the route template, never the raw path. */
    public void httpRequest(String route, String method, int status, Duration elapsed) {
        String statusClass = (status / 100) + "xx";
        Tags tags = Tags.of("context", context, "route", route, "method", method);
        Counter.builder("autoreliance.http.server.requests").tags(tags).tag("status_class", statusClass).register(registry).increment();
        Timer.builder("autoreliance.http.server.request.duration").tags(tags).tag("status_class", statusClass)
                .publishPercentileHistogram().register(registry).record(elapsed);
        if (status >= 500) {
            Counter.builder("autoreliance.http.server.errors").tags(tags).register(registry).increment();
        }
    }

    public void deadLettered(String consumerGroup, String failureKind) {
        Counter.builder("autoreliance.dlt.records").tags("context", context, "consumer_group", consumerGroup, "failure_kind", failureKind)
                .register(registry).increment();
    }

    public void cacheError(String cache, String operation) {
        Counter.builder("autoreliance.cache.errors").tags("context", context, "cache", cache, "operation", operation)
                .register(registry).increment();
    }

    /** Sets the lag gauge of one partition (end offset minus committed offset, never negative). */
    public void consumerLag(String consumerGroup, String topic, int partition, long value) {
        String key = consumerGroup + "\u0000" + topic + "\u0000" + partition;
        AtomicLong holder = lag.computeIfAbsent(key, k -> {
            AtomicLong a = new AtomicLong();
            Gauge.builder("autoreliance.kafka.consumer.lag", a, AtomicLong::get)
                    .tags("context", context, "consumer_group", consumerGroup, "topic", topic, "partition", Integer.toString(partition))
                    .register(registry);
            return a;
        });
        holder.set(Math.max(0, value));
    }

    /** The Prometheus text exposition of every series. */
    public String scrape() {
        return registry.scrape();
    }
}
