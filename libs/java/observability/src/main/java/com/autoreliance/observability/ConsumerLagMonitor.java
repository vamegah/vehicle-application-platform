package com.autoreliance.observability;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Consumer lag from the broker (task 4.5): for each partition with a committed offset of the group, the latest offset
 * minus the committed offset, written to {@link PlatformMetrics#LAG}. Call {@link #sample} on a schedule or before a
 * scrape ({@link MetricsEndpoint} takes it as a pre-scrape hook).
 */
public final class ConsumerLagMonitor {

    private final Admin admin;
    private final String consumerGroup;
    private final PlatformMetrics metrics;
    private final Duration timeout;

    public ConsumerLagMonitor(Admin admin, String consumerGroup, PlatformMetrics metrics, Duration timeout) {
        this.admin = admin;
        this.consumerGroup = consumerGroup;
        this.metrics = metrics;
        this.timeout = timeout;
    }

    /** Reads committed and end offsets and updates the lag gauges; returns the lag per partition. */
    public Map<TopicPartition, Long> sample() throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(consumerGroup).partitionsToOffsetAndMetadata()
                .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        committed.keySet().forEach(tp -> latest.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends = latest.isEmpty() ? Map.of()
                : admin.listOffsets(latest).all().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        Map<TopicPartition, Long> out = new HashMap<>();
        for (var e : committed.entrySet()) {
            if (e.getValue() == null || !ends.containsKey(e.getKey())) {
                continue;
            }
            long lag = Math.max(0, ends.get(e.getKey()).offset() - e.getValue().offset());
            metrics.consumerLag(consumerGroup, e.getKey().topic(), e.getKey().partition(), lag);
            out.put(e.getKey(), lag);
        }
        return out;
    }
}
