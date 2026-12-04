from conftest import FakeS3

from marketpulse.events import Tick
from marketpulse.eventstore import EventStore
from marketpulse.sources import SyntheticMarket


def test_roundtrip_is_time_ordered_across_flushes_and_symbols():
    s3 = FakeS3()
    store = EventStore(s3, "b", "raw", flush_every=10**9)
    market = SyntheticMarket(["X", "Y"], seed=1, start_ts=1_765_000_000)
    ticks = list(market.stream(limit=1000))
    for i, t in enumerate(ticks):
        store.add(t)
        if i % 137 == 0:
            store.flush()
    store.flush()
    assert store.objects_written > 4  # many objects, so pagination is exercised

    day = "2025-12-06"
    back = list(store.read_day(day))
    assert back == sorted(ticks, key=lambda t: t.ts)
    assert store.symbols_for(day) == ["X", "Y"]
    assert all(t.symbol == "Y" for t in store.read_symbol(day, "Y"))


def test_keys_are_partitioned_by_day_and_symbol():
    s3 = FakeS3()
    store = EventStore(s3, "b", "raw")
    store.add(Tick("NVDA", 1_765_000_000.5, 141.2, 900))
    store.flush()
    (bucket, key), = s3.objects
    assert key.startswith("raw/date=2025-12-06/symbol=NVDA/1765000000.500000-1-")
    assert key.endswith(".ndjson.gz")


def test_due_by_count():
    store = EventStore(FakeS3(), "b", flush_every=3, flush_seconds=10**6)
    for i in range(2):
        store.add(Tick("A", float(i), 1.0, 1.0))
    assert not store.due()
    store.add(Tick("A", 3.0, 1.0, 1.0))
    assert store.due()
