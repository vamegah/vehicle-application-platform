package com.autoreliance.inbox;

import com.autoreliance.inbox.InboxConsumer.Kind;
import com.autoreliance.inbox.InboxConsumer.Outcome;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Reusable check of Property 25 (design "Correctness Properties", Req 17.3, 17.6): for any stream of events replayed in
 * any permutation with any duplicates, the consumer's final state equals the state produced by delivering the events
 * exactly once in occurrence order. Each context runs it over its own handler.
 *
 * <p>{@link #check} replays the occurrence-ordered event set once on a fresh consumer group, then each stream on its
 * own fresh group ({@code <groupPrefix>-0}, {@code -1}, ...), so the runs do not share inbox or handler state and
 * nothing is reset in between. Every record must come back PROCESSED or DUPLICATE (a stream must not dead-letter).
 * The final snapshot of every stream run must equal the in-order one; a difference throws {@link AssertionError}
 * naming the stream. The snapshot reads one group's state and must not contain the group name itself.
 */
public final class ConvergenceHarness {

    /** The final state of one consumer group's run, comparable with equals. */
    @FunctionalInterface
    public interface StateReader {
        Object snapshot(String consumerGroup) throws SQLException;
    }

    /** The in-order state and how many streams converged to it. */
    public record Report(Object inOrderState, int streams, int records) {
    }

    private static final Pattern GROUP = Pattern.compile("^[a-z0-9][a-z0-9.-]*$");

    private ConvergenceHarness() {
    }

    public static Report check(String groupPrefix, Function<String, InboxConsumer> consumerForGroup,
            List<ConsumerRecord<String, byte[]>> inOrder, List<List<ConsumerRecord<String, byte[]>>> streams, StateReader state)
            throws SQLException {
        if (groupPrefix == null || !GROUP.matcher(groupPrefix).matches()) {
            throw new IllegalArgumentException("not a consumer group prefix: " + groupPrefix);
        }
        Set<String> identities = new HashSet<>();
        for (ConsumerRecord<String, byte[]> r : inOrder) {
            if (!identities.add(IdempotencyHarness.identity(r))) {
                throw new IllegalArgumentException("the occurrence-ordered set holds " + IdempotencyHarness.identity(r) + " twice");
            }
        }
        String inOrderGroup = groupPrefix + "-in-order";
        replay(consumerForGroup.apply(inOrderGroup), inOrder, "the in-order replay");
        Object expected = state.snapshot(inOrderGroup);
        int records = inOrder.size();
        for (int i = 0; i < streams.size(); i++) {
            List<ConsumerRecord<String, byte[]>> stream = streams.get(i);
            Set<String> covered = new HashSet<>();
            stream.forEach(r -> covered.add(IdempotencyHarness.identity(r)));
            if (!covered.equals(identities)) {
                throw new IllegalArgumentException("stream " + i + " does not deliver exactly the event set");
            }
            String group = groupPrefix + "-" + i;
            replay(consumerForGroup.apply(group), stream, "stream " + i);
            Object actual = state.snapshot(group);
            if (!Objects.equals(expected, actual)) {
                throw new AssertionError("stream " + i + " (" + describe(stream) + ") did not converge:\n  in order: " + expected
                        + "\n  stream:   " + actual);
            }
            records += stream.size();
        }
        return new Report(expected, streams.size(), records);
    }

    private static void replay(InboxConsumer consumer, List<ConsumerRecord<String, byte[]>> records, String what) throws SQLException {
        for (int i = 0; i < records.size(); i++) {
            Outcome o = consumer.process(records.get(i));
            if (o.kind() != Kind.PROCESSED && o.kind() != Kind.DUPLICATE) {
                throw new AssertionError(what + ": record " + i + " was " + o.kind() + (o.failureKind() == null ? "" : " " + o.failureKind()));
            }
        }
    }

    private static String describe(List<ConsumerRecord<String, byte[]>> stream) {
        List<String> ids = new ArrayList<>();
        stream.forEach(r -> ids.add(IdempotencyHarness.identity(r)));
        return String.join(", ", ids);
    }
}
