"""Shared topic definitions for CryptoPulse Stream (CRYPTO-14)."""
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096"  # the three brokers in the local Docker Compose cluster
)


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    replication_factor: int


# Applied to every topic.
TOPIC_CONFIG = {
    "min.insync.replicas": "2",
    "cleanup.policy": "delete",
    "retention.ms": "604800000",  # 7 days
}

TOPICS = [
    TopicSpec("crypto.raw.trades", 3, 3),
    TopicSpec("crypto.raw.tickers", 3, 3),
    TopicSpec("crypto.metrics", 3, 3),
    TopicSpec("crypto.alerts", 3, 3),
    TopicSpec("crypto.dlq", 1, 3),
]