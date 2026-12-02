package com.autoreliance.observability;

import com.autoreliance.events.TraceHeaders;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.DeadLetterRecords.FailureKind;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.inbox.InboxConsumer.Kind;
import com.autoreliance.inbox.InboxConsumer.Outcome;
import com.autoreliance.inbox.InboxObserver;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.util.Optional;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;

/**
 * Kafka tracing (task 4.5). Trace context travels in the W3C record headers of {@link TraceHeaders}, never in the
 * body. Producers either write through the outbox (pass {@link Telemetry#currentTraceContext()} to
 * {@code OutboxWriter.write}; the relay publishes the stored headers unchanged) or inject directly with
 * {@link #inject}. Consumers use {@link #inboxObserver}: a CONSUMER span per record, child of the record's context, or
 * a new root span with {@code autoreliance.trace.origin=missing-context} and {@code autoreliance.event.id} when the
 * record had none (task 4.3); its context is what the handler and its outbox writes continue.
 */
public final class KafkaTracing {

    private final Telemetry telemetry;
    private final PlatformMetrics metrics;

    public KafkaTracing(Telemetry telemetry, PlatformMetrics metrics) {
        this.telemetry = telemetry;
        this.metrics = metrics;
    }

    /** A PRODUCER span for a direct send, with the trace headers injected into the record; end it after the send. */
    public Span inject(ProducerRecord<?, ?> record) {
        Span span = telemetry.tracer().spanBuilder(record.topic() + " publish").setSpanKind(SpanKind.PRODUCER)
                .setAttribute("messaging.system", "kafka").setAttribute("messaging.destination.name", record.topic()).startSpan();
        try (Scope ignored = span.makeCurrent()) {
            TraceContext tc = Telemetry.currentTraceContext();
            if (tc != null) {
                TraceHeaders.inject(record.headers(), tc);
            }
        }
        return span;
    }

    /** The parent context of a received record (root when it carries no valid traceparent). */
    public Context extract(Headers headers) {
        Optional<TraceContext> tc = TraceHeaders.extract(headers);
        return tc.map(telemetry::contextOf).orElse(Context.root());
    }

    /** Starts a CONSUMER span for a record received outside the inbox; make it current and end it after handling. */
    public Span consumerSpan(String topic, String consumerGroup, Headers headers) {
        return telemetry.tracer().spanBuilder(topic + " process").setParent(extract(headers)).setSpanKind(SpanKind.CONSUMER)
                .setAttribute("messaging.system", "kafka").setAttribute("messaging.destination.name", topic)
                .setAttribute("messaging.consumer.group.name", consumerGroup).startSpan();
    }

    /** The inbox hook: consumer spans and the dead-letter counter. */
    public InboxObserver inboxObserver() {
        return new InboxObserver() {
            @Override
            public Processing start(InboundEvent event, String consumerGroup) {
                Context parent = event.traceGenerated() ? Context.root() : telemetry.contextOf(event.trace());
                var builder = telemetry.tracer().spanBuilder(event.topic() + " process").setParent(parent).setSpanKind(SpanKind.CONSUMER)
                        .setAttribute("messaging.system", "kafka").setAttribute("messaging.destination.name", event.topic())
                        .setAttribute("messaging.consumer.group.name", consumerGroup)
                        .setAttribute("messaging.message.id", event.eventId().toString())
                        .setAttribute("autoreliance.event.type", event.eventType());
                event.traceAttributes().forEach(builder::setAttribute);
                Span span = builder.startSpan();
                Scope scope = span.makeCurrent();
                TraceContext own = Telemetry.currentTraceContext();
                return new Processing() {
                    @Override
                    public TraceContext trace() {
                        return own;
                    }

                    @Override
                    public void outcome(Outcome outcome) {
                        span.setAttribute("autoreliance.inbox.outcome", outcome.kind().name());
                        if (outcome.kind() == Kind.DEAD_LETTERED) {
                            span.setStatus(StatusCode.ERROR, outcome.failureKind().wire());
                        }
                    }

                    @Override
                    public void close() {
                        scope.close();
                        span.end();
                    }
                };
            }

            @Override
            public void deadLettered(String consumerGroup, String topic, FailureKind kind) {
                metrics.deadLettered(consumerGroup, kind.wire());
            }
        };
    }
}
