"""Consumer lag: how far behind each group is (CRYPTO-28, 58).

lag = newest offset in the partition (high watermark) - the group's committed offset.
A group that has never committed is reported with committed=None and lag measured from the
oldest retained offset.
"""
from confluent_kafka import Consumer, TopicPartition

from cryptopulse.settings import bootstrap_servers

GROUP_TOPICS = {
    "cryptopulse-metrics": ["crypto.raw.trades"],
    "cryptopulse-alerts": ["crypto.raw.trades", "crypto.metrics"],
    "cryptopulse-sink-trades": ["crypto.raw.trades"],
    "cryptopulse-sink-metrics": ["crypto.metrics"],
    "cryptopulse-sink-alerts": ["crypto.alerts"],
}


def partition_lag(group: str, topics, timeout: float = 5.0) -> list:
    """Return [{group, topic, partition, committed, low, high, lag}] for every partition."""
    c = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": group,
                  "enable.auto.commit": False, "log.connection.close": False})
    try:
        md = c.list_topics(timeout=timeout)
        rows = []
        for topic in topics:
            if topic not in md.topics:
                continue
            tps = [TopicPartition(topic, p) for p in sorted(md.topics[topic].partitions)]
            for tp in c.committed(tps, timeout=timeout):
                low, high = c.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=timeout)
                committed = tp.offset if tp.offset >= 0 else None
                rows.append({"group": group, "topic": topic, "partition": tp.partition,
                             "committed": committed, "low": low, "high": high,
                             "lag": max(0, high - (committed if committed is not None else low))})
        return rows
    finally:
        c.close()
