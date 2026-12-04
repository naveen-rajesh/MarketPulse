"""Copy every raw tick into the S3 event store.

Its own consumer group, so it reads the full stream independently of the
detector. If it falls over, it resumes from its last committed offset and the
day's archive stays complete (at-least-once; replay dedupes on (symbol, ts)).
"""
from __future__ import annotations

import logging

from marketpulse.config import settings
from marketpulse.events import Tick
from marketpulse.eventstore import EventStore, s3_client
from marketpulse.kafka_io import batches, consumer, ensure_topics

log = logging.getLogger("archiver")


def ensure_bucket(s3, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except Exception:
        s3.create_bucket(Bucket=bucket)
        log.info("created bucket %s", bucket)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    s3 = s3_client()
    ensure_bucket(s3, settings.s3_bucket)
    store = EventStore(s3, settings.s3_bucket, settings.s3_prefix)
    ensure_topics(settings.kafka_bootstrap, {settings.topic_ticks: 6})
    c = consumer(settings.kafka_bootstrap, "archiver", [settings.topic_ticks], from_beginning=True)
    try:
        for msgs in batches(c):
            for m in msgs:
                store.add(Tick.from_bytes(m.value()))
            # flush on batch boundaries only, then commit: offsets never get
            # ahead of what's actually in S3
            if store.due():
                n = store.buffered
                store.flush()
                c.commit(asynchronous=False)
                log.info("archived %d ticks; %d objects so far", n, store.objects_written)
    finally:
        if store.buffered:
            store.flush()
            try:
                c.commit(asynchronous=False)
            except Exception as e:  # nothing new to commit
                log.debug("final commit skipped: %s", e)
        c.close()


if __name__ == "__main__":
    main()
