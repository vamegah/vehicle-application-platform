package com.autoreliance.inbox;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;

/**
 * Subscription introspection (task 4.3): the topics a consumer group actually consumes, read from the broker through
 * the admin client (the partitions assigned to the group's live members), not from configuration. The no-self-loop
 * test compares this set with the topics the context produces.
 */
public final class ConsumerGroupSubscriptions {

    private ConsumerGroupSubscriptions() {
    }

    /**
     * Waits until the group is stable with at least one member, then returns the sorted set of topics assigned to its
     * members. Throws {@link TimeoutException} when the group is not stable within {@code timeout}.
     */
    public static Set<String> subscribedTopics(Admin admin, String groupId, Duration timeout)
            throws InterruptedException, ExecutionException, TimeoutException {
        long deadline = System.nanoTime() + timeout.toNanos();
        GroupState last = null;
        while (true) {
            long remaining = Math.max(1, deadline - System.nanoTime());
            ConsumerGroupDescription d = admin.describeConsumerGroups(List.of(groupId)).describedGroups().get(groupId)
                    .get(remaining, TimeUnit.NANOSECONDS);
            last = d.groupState();
            if (last == GroupState.STABLE && !d.members().isEmpty()) {
                Set<String> topics = new TreeSet<>();
                for (MemberDescription m : d.members()) {
                    for (TopicPartition tp : m.assignment().topicPartitions()) {
                        topics.add(tp.topic());
                    }
                }
                return topics;
            }
            if (System.nanoTime() >= deadline) {
                throw new TimeoutException("consumer group " + groupId + " is not stable (state " + last + ")");
            }
            Thread.sleep(200);
        }
    }
}
