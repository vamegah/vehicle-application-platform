package com.autoreliance.legacyintegration.connector;
import com.autoreliance.outbox.OutboxRelay;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
/**
 * The second scheduled job of legacy-integration (the third is document discovery, task 7.5a) (task 7.2b, ADR-009): publishes the pending outbox rows (the ERP and MES source
 * events and the audit events) to Kafka with the shared OutboxRelay, as the legacy_integration_relay role, with an idempotent producer.
 * A failed pass is logged and retried on the next tick; it never fails the health check. Events leave the context only this way: there is
 * no data-path HTTP call to data-readiness (ADR-008, ADR-024).
 */
public class OutboxRelayJob {
    private static final Logger LOG = LoggerFactory.getLogger(OutboxRelayJob.class);
    private final OutboxRelay relay;
    public OutboxRelayJob(OutboxRelay relay) {
        this.relay = relay;
    }
    @Scheduled(fixedDelayString = "${autoreliance.outbox.relay.fixed-delay:PT2S}")
    public void publish() {
        try {
            OutboxRelay.Result result = relay.publishPending();
            if (result.failed() > 0) {
                LOG.warn("outbox relay: {} published, {} failed (retried next pass)", result.published(), result.failed());
            }
        } catch (Exception e) {
            LOG.warn("outbox relay pass failed ({}); retried next pass", e.getClass().getSimpleName());
        }
    }
}
