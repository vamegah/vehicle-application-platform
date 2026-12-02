"""Consumer lag from the broker (task 4.5b; the Java ConsumerLagMonitor): for each partition with a committed offset of
the group, the latest offset minus the committed offset, written to the lag gauge. Install the `kafka` extra. Call
sample() on a schedule or as a pre-scrape hook of MetricsEndpoint."""
from __future__ import annotations

from .metrics import PlatformMetrics


class ConsumerLagMonitor:
    def __init__(self, admin, consumer_group: str, metrics: PlatformMetrics, timeout: float = 30.0):
        """admin is a confluent_kafka.admin.AdminClient."""
        self._admin, self._group, self._metrics, self._timeout = admin, consumer_group, metrics, timeout

    def sample(self) -> dict[tuple[str, int], int]:
        from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
        from confluent_kafka.admin import OffsetSpec

        futures = self._admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(self._group)], request_timeout=self._timeout)
        committed = {(tp.topic, tp.partition): tp.offset for tp in futures[self._group].result(self._timeout).topic_partitions
                     if tp.offset is not None and tp.offset >= 0}
        if not committed:
            return {}
        ends = self._admin.list_offsets({TopicPartition(t, p): OffsetSpec.latest() for t, p in committed},
                                        request_timeout=self._timeout)
        out = {}
        for tp, future in ends.items():
            key = (tp.topic, tp.partition)
            lag = max(0, future.result(self._timeout).offset - committed[key])
            self._metrics.consumer_lag(self._group, tp.topic, tp.partition, lag)
            out[key] = lag
        return out
