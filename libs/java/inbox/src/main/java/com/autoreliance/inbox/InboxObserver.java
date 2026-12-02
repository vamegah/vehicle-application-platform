package com.autoreliance.inbox;

import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.DeadLetterRecords.FailureKind;
import com.autoreliance.inbox.InboxConsumer.Outcome;

/**
 * Optional hook of the inbox consumer for tracing and metrics (task 4.5). The consumer calls {@link #start} for every
 * valid record before its tenant check and processing, runs the handler with {@link Processing#trace()} as the event's
 * trace context (so events the handler writes to the outbox continue the consumer span), reports the outcome, and
 * closes it. Every dead-lettered record is also reported through {@link #deadLettered}. The default does nothing.
 */
public interface InboxObserver {

    /** One record being processed; closed exactly once. */
    interface Processing extends AutoCloseable {
        /** The trace context the handler and its outbox writes use (the consumer span's, when tracing is on). */
        TraceContext trace();

        void outcome(Outcome outcome);

        @Override
        void close();
    }

    Processing start(InboundEvent event, String consumerGroup);

    void deadLettered(String consumerGroup, String topic, FailureKind kind);

    InboxObserver NONE = new InboxObserver() {
        @Override
        public Processing start(InboundEvent event, String consumerGroup) {
            return new Processing() {
                @Override
                public TraceContext trace() {
                    return event.trace();
                }

                @Override
                public void outcome(Outcome outcome) {
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public void deadLettered(String consumerGroup, String topic, FailureKind kind) {
        }
    };
}
