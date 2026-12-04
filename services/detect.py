"""Consume ticks, run the detector, publish anomalies.

Scale out by running more replicas in the same consumer group. Kafka gives each
replica whole partitions, and since ticks are keyed by symbol, each symbol's
state lives in exactly one replica.
"""
from __future__ import annotations

import logging
import os
import time

from marketpulse.autoencoder import SequenceScorer
from marketpulse.config import settings
from marketpulse.detector import Detector
from marketpulse.events import Tick
from marketpulse.kafka_io import batches, consumer, ensure_topics, producer

log = logging.getLogger("detect")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    scorer = None
    if os.path.exists(settings.model_path):
        scorer = SequenceScorer.from_path(settings.model_path)
        log.info("loaded autoencoder from %s (threshold %.4f)", settings.model_path, scorer.threshold)
    else:
        log.warning("no model at %s, running rules only", settings.model_path)

    det = Detector(scorer, window=settings.baseline_window, z_threshold=settings.z_threshold,
                   stale_after=settings.stale_after, cooldown=settings.cooldown_ticks)
    ensure_topics(settings.kafka_bootstrap, {settings.topic_ticks: 6, settings.topic_anomalies: 3})
    c = consumer(settings.kafka_bootstrap, "detector", [settings.topic_ticks])
    prod = producer(settings.kafka_bootstrap)
    last_report = time.monotonic()

    try:
        for msgs in batches(c):
            if msgs:
                with det.timer.stage("decode", len(msgs)):
                    ticks = [Tick.from_bytes(m.value()) for m in msgs]
                for a in det.process(ticks):
                    prod.produce(settings.topic_anomalies, key=a.symbol, value=a.to_bytes())
                    log.info("ANOMALY %s %s sev=%.1f | %s", a.symbol, a.kind, a.severity,
                             "; ".join(a.reasons))
                prod.poll(0)
                c.commit(asynchronous=True)
            if time.monotonic() - last_report > 60:
                log.info("stage latency\n%s", det.timer.table())
                last_report = time.monotonic()
    finally:
        prod.flush(5)
        c.close()


if __name__ == "__main__":
    main()
