package com.autoreliance.inbox;

import com.autoreliance.inbox.InboxConsumer.Kind;
import com.autoreliance.inbox.InboxConsumer.Outcome;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reusable check of Property 24 (design "Correctness Properties", Req 17.2): for any event already processed by a
 * consumer (same eventId and tenantId), redelivering it produces no additional state change and no additional
 * published event. Each context runs it over its own consumer and handler with a {@link StateReader} that reads the
 * state the handler changes plus its outbox and inbox rows.
 *
 * <p>{@link #check} hands the deliveries to {@link InboxConsumer#process} in order. The first delivery of an
 * (eventId, tenantId) must be PROCESSED. Every later delivery must be DUPLICATE and leave the snapshot unchanged
 * (read before and after it). A violation throws {@link AssertionError} naming the delivery. Deliveries must be valid
 * events of authorized tenants, so the consumer never dead-letters them.
 */
public final class IdempotencyHarness {

    /** The observable state of the consumer: handler state, outbox rows, inbox rows. Must be comparable with equals. */
    @FunctionalInterface
    public interface StateReader {
        Object snapshot() throws SQLException;
    }

    /** What happened: the outcome of every delivery and how many were redeliveries. */
    public record Report(List<Outcome> outcomes, int firstDeliveries, int redeliveries) {
    }

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private IdempotencyHarness() {
    }

    public static Report check(InboxConsumer consumer, List<ConsumerRecord<String, byte[]>> deliveries, StateReader state) throws SQLException {
        Map<String, Integer> seen = new HashMap<>();
        List<Outcome> outcomes = new ArrayList<>();
        int redeliveries = 0;
        for (int i = 0; i < deliveries.size(); i++) {
            ConsumerRecord<String, byte[]> r = deliveries.get(i);
            String key = identity(r);
            if (!seen.containsKey(key)) {
                Outcome o = consumer.process(r);
                if (o.kind() != Kind.PROCESSED) {
                    throw new AssertionError("delivery " + i + " is the first of " + key + " and was " + o.kind() + ", not PROCESSED");
                }
                seen.put(key, i);
                outcomes.add(o);
                continue;
            }
            redeliveries++;
            Object before = state.snapshot();
            Outcome o = consumer.process(r);
            Object after = state.snapshot();
            if (o.kind() != Kind.DUPLICATE) {
                throw new AssertionError("delivery " + i + " redelivers " + key + " (first at " + seen.get(key) + ") and was " + o.kind()
                        + ", not DUPLICATE");
            }
            if (!Objects.equals(before, after)) {
                throw new AssertionError("delivery " + i + " redelivers " + key + " and changed the state:\n  before: " + before
                        + "\n  after:  " + after);
            }
            outcomes.add(o);
        }
        return new Report(List.copyOf(outcomes), seen.size(), redeliveries);
    }

    /** {@code tenantId|eventId} of a delivery, from its envelope. */
    static String identity(ConsumerRecord<String, byte[]> r) {
        try {
            JsonNode e = MAPPER.readTree(r.value());
            return e.path("tenantId").asString("") + "|" + e.path("eventId").asString("");
        } catch (JacksonException ex) {
            throw new IllegalArgumentException("a delivery of the harness must be a JSON envelope", ex);
        }
    }
}
