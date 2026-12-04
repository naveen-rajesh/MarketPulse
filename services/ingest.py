"""Push ticks into Kafka, keyed by symbol.

    python -m services.ingest                                   # synthetic, real time
    python -m services.ingest --drill flash_crash:NVDA:120      # crash NVDA in 2 min
    python -m services.ingest --source yahoo                    # real 1-min bars
"""
from __future__ import annotations

import argparse
import logging
import time

from marketpulse.config import settings
from marketpulse.kafka_io import ensure_topics, producer
from marketpulse.sources import SyntheticMarket, YahooPoller

log = logging.getLogger("ingest")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["synthetic", "yahoo"], default="synthetic")
    p.add_argument("--tick-seconds", type=float, default=1.0)
    p.add_argument("--drill", action="append", default=[],
                   help="kind:SYMBOL:after_seconds, can repeat")
    p.add_argument("--seed", type=int, default=int(time.time()) % 10_000)
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    ensure_topics(settings.kafka_bootstrap, {settings.topic_ticks: 6, settings.topic_anomalies: 3})
    prod = producer(settings.kafka_bootstrap)

    if args.source == "yahoo":
        stream = YahooPoller(settings.symbols).stream()
    else:
        market = SyntheticMarket(settings.symbols, seed=args.seed, tick_seconds=args.tick_seconds)
        for spec in args.drill:
            kind, sym, after = spec.split(":")
            market.schedule(sym, kind, after_ticks=int(float(after) / args.tick_seconds))
            log.info("drill scheduled: %s on %s in %ss", kind, sym, after)
        stream = market.stream(realtime=True)

    sent = 0
    t0 = time.monotonic()
    for tick in stream:
        prod.produce(settings.topic_ticks, key=tick.symbol, value=tick.to_bytes())
        sent += 1
        if sent % 500 == 0:
            prod.poll(0)
        if time.monotonic() - t0 >= 30:
            log.info("sent %d ticks (%.0f/s)", sent, sent / (time.monotonic() - t0))
            sent, t0 = 0, time.monotonic()


if __name__ == "__main__":
    main()
