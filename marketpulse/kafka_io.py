"""Thin wrappers around confluent-kafka.

Ticks are keyed by symbol, so every tick for a symbol lands on the same
partition and arrives in order. That's what lets each detector replica keep
per-symbol state in memory without any coordination.
"""
from __future__ import annotations

import logging
from collections.abc import Iterator

from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.admin import AdminClient, NewTopic

log = logging.getLogger(__name__)


def ensure_topics(bootstrap: str, topics: dict[str, int]) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=10).topics)
    new = [NewTopic(t, num_partitions=p, replication_factor=1)
           for t, p in topics.items() if t not in existing]
    if not new:
        return
    for topic, fut in admin.create_topics(new).items():
        try:
            fut.result()
            log.info("created topic %s", topic)
        except Exception as e:  # already exists (race with another service) is fine
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise


def producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "linger.ms": 20,            # small batches: big throughput win, ~20ms latency cost
        "compression.type": "lz4",
        "enable.idempotence": True,
    })


def consumer(bootstrap: str, group: str, topics: list[str],
             from_beginning: bool = False) -> Consumer:
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.auto.commit": False,  # commit after the batch is handled, not before
    })
    c.subscribe(topics)
    return c


def batches(c: Consumer, max_messages: int = 500, timeout: float = 0.5) -> Iterator[list]:
    """Yields lists of good messages; empty lists on idle so callers can do housekeeping."""
    while True:
        msgs = c.consume(num_messages=max_messages, timeout=timeout)
        good = []
        for m in msgs:
            err = m.error()
            if err is None:
                good.append(m)
            elif err.code() != KafkaError._PARTITION_EOF:
                log.warning("kafka error: %s", err)
        yield good
