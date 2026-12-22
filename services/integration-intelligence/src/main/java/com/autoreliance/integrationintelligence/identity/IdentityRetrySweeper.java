package com.autoreliance.integrationintelligence.identity;

import com.autoreliance.inbox.DeadLetterRecords;
import com.autoreliance.inbox.DeadLetterRecords.FailureKind;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Retries the held identity events and ends them (task 9.2, Req 4.5). One {@link #sweep()} visits every authorized tenant in its own
 * transaction bound to that tenant. For each held event it tries again: when every referenced artifact is now in the graph the snapshot is
 * applied and the event leaves the buffer; otherwise the attempt is counted, and at {@code maxAttempts} the event is published to
 * {@value #DEAD_LETTER_TOPIC} as an {@code unknown-reference} dead-letter record (kept key, so it lands in the original partition) and removed.
 * The dead letter is acknowledged before the row is deleted; a crash between the two publishes it again on the next sweep (at least once).
 */
public final class IdentityRetrySweeper {

    public static final String DEAD_LETTER_TOPIC = "dlt.integration-intelligence-identity";
    private static final Logger LOG = LoggerFactory.getLogger(IdentityRetrySweeper.class);
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final DataSource dataSource;
    private final IdentityGraphProjection projection;
    private final Supplier<Set<UUID>> tenants;
    private final Producer<String, byte[]> deadLetters;
    private final int maxAttempts;
    private final Duration deadLetterTimeout;

    public IdentityRetrySweeper(DataSource dataSource, IdentityGraphProjection projection, Supplier<Set<UUID>> tenants,
            Producer<String, byte[]> deadLetters, int maxAttempts, Duration deadLetterTimeout) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        }
        this.dataSource = dataSource;
        this.projection = projection;
        this.tenants = tenants;
        this.deadLetters = deadLetters;
        this.maxAttempts = maxAttempts;
        this.deadLetterTimeout = deadLetterTimeout;
    }

    /** One pass over every authorized tenant. A tenant whose pass fails is logged and retried at the next pass; the others still run. */
    public void sweep() {
        for (UUID tenant : tenants.get()) {
            try {
                sweep(tenant);
            } catch (Exception e) {
                LOG.warn("identity retry sweep failed for one tenant ({}); it is retried at the next sweep", e.getClass().getSimpleName());
            }
        }
    }

    void sweep(UUID tenant) throws Exception {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
                    ps.setString(1, tenant.toString());
                    ps.executeQuery().close();
                }
                for (HeldIdentityEvents.Held h : projection.held().lockAll(c, tenant)) {
                    if (projection.retry(c, tenant, h)) {
                        continue;
                    }
                    if (projection.held().countAttempt(c, tenant, h.id()) >= maxAttempts) {
                        deadLetter(tenant, h);
                        projection.held().delete(c, tenant, h.id());
                    }
                }
                c.commit();
            } catch (Exception e) {
                c.rollback();
                throw e;
            }
        }
    }

    private void deadLetter(UUID tenant, HeldIdentityEvents.Held h) throws Exception {
        Instant now = Instant.now();
        ObjectNode record = MAPPER.createObjectNode();
        record.put("deadLetterId", UUID.nameUUIDFromBytes(("identity-held:" + tenant + ":" + h.eventId()).getBytes(StandardCharsets.UTF_8)).toString());
        record.put("tenantId", tenant.toString());
        record.put("consumerGroup", IdentityGraphProjection.GROUP);
        record.put("originalTopic", h.topic());
        record.put("originalPartition", h.partition());
        record.put("originalOffset", h.offset());
        if (h.key() == null) {
            record.putNull("originalKey");
        } else {
            record.put("originalKey", h.key());
        }
        record.put("originalEventId", h.eventId().toString());
        record.put("originalVersion", 1);
        record.put("failureKind", FailureKind.UNKNOWN_REFERENCE.wire());
        record.put("failureReason", "the configuration snapshot " + h.canonicalId() + " references software artifacts that did not arrive: "
                + String.join(", ", h.missing().stream().map(UUID::toString).toList()));
        record.putArray("validationErrors");
        record.put("attempts", Math.max(1, h.attempts() + 1));
        record.put("firstFailedAt", h.firstHeldAt().toString());
        record.put("lastFailedAt", now.toString());
        record.putObject("originalHeaders");
        record.put("originalValue", h.envelopeJson());
        record.put("originalValueEncoding", "utf-8");
        DeadLetterRecords.validate(record);
        deadLetters.send(new ProducerRecord<>(DEAD_LETTER_TOPIC, h.key(), MAPPER.writeValueAsBytes(record)))
                .get(deadLetterTimeout.toNanos(), TimeUnit.NANOSECONDS);
        LOG.warn("a held identity event went to {} after {} attempts (unknown reference)", DEAD_LETTER_TOPIC, h.attempts() + 1);
    }
}
