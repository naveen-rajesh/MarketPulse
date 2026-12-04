"""Runs only when a broker is reachable (CI starts one as a service container).

    KAFKA_BOOTSTRAP_IT=localhost:9092 pytest -m integration
"""
import os
import time
import uuid

import pytest

pytestmark = pytest.mark.integration
BOOT = os.environ.get("KAFKA_BOOTSTRAP_IT")


@pytest.mark.skipif(not BOOT, reason="set KAFKA_BOOTSTRAP_IT to run against a real broker")
def test_symbol_keyed_ticks_keep_order_per_partition():
    from marketpulse.events import Tick
    from marketpulse.kafka_io import batches, consumer, ensure_topics, producer

    topic = f"it-{uuid.uuid4().hex[:6]}"
    ensure_topics(BOOT, {topic: 3})
    prod = producer(BOOT)
    sent = [Tick(sym, float(i), 100 + i, 1) for i in range(50) for sym in ("A", "B", "C")]
    for t in sent:
        prod.produce(topic, key=t.symbol, value=t.to_bytes())
    prod.flush(10)

    c = consumer(BOOT, f"g-{topic}", [topic], from_beginning=True)
    got, deadline = [], time.time() + 30
    for msgs in batches(c):
        got += [Tick.from_bytes(m.value()) for m in msgs]
        if len(got) >= len(sent) or time.time() > deadline:
            break
    c.close()
    assert len(got) == len(sent)
    for sym in "ABC":
        ts = [t.ts for t in got if t.symbol == sym]
        assert ts == sorted(ts)
