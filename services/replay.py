"""Replay an archived day from S3 back into Kafka.

    python -m services.replay 2026-12-04 --speed 60          # 1 hour in 1 minute
    python -m services.replay 2026-12-04 --symbols NVDA,TSLA --speed 0   # as fast as possible

Useful for re-running a new detector version against a day that already
happened, and for reproducing an alert someone asks about the next morning.
"""
from __future__ import annotations

import argparse
import time

from marketpulse.config import settings
from marketpulse.eventstore import EventStore, s3_client
from marketpulse.kafka_io import ensure_topics, producer


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("day", help="YYYY-MM-DD (UTC)")
    p.add_argument("--symbols", help="comma separated, default all")
    p.add_argument("--speed", type=float, default=60.0, help="x real time, 0 = no waiting")
    p.add_argument("--topic", default=settings.topic_ticks)
    args = p.parse_args()

    store = EventStore(s3_client(), settings.s3_bucket, settings.s3_prefix)
    symbols = args.symbols.split(",") if args.symbols else None
    ensure_topics(settings.kafka_bootstrap, {args.topic: 6})
    prod = producer(settings.kafka_bootstrap)

    seen: set[tuple[str, float]] = set()  # archiver is at-least-once
    first_ts = wall0 = None
    n = 0
    for tick in store.read_day(args.day, symbols):
        if (tick.symbol, tick.ts) in seen:
            continue
        seen.add((tick.symbol, tick.ts))
        if args.speed > 0:
            if first_ts is None:
                first_ts, wall0 = tick.ts, time.monotonic()
            wait = (tick.ts - first_ts) / args.speed - (time.monotonic() - wall0)
            if wait > 0:
                time.sleep(wait)
        prod.produce(args.topic, key=tick.symbol, value=tick.to_bytes())
        n += 1
        if n % 1000 == 0:
            prod.poll(0)
    prod.flush(10)
    print(f"replayed {n:,} ticks from {args.day}")


if __name__ == "__main__":
    main()
