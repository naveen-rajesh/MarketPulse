"""Where ticks come from.

SyntheticMarket is the default because markets are closed most of the time I'm
working on this, and because it lets me inject known faults ("drills") and check
that the detector actually catches them. YahooPoller is for when markets are open.
"""
from __future__ import annotations

import math
import random
import time
from collections.abc import Iterator
from dataclasses import dataclass

from .events import Tick

DRILLS = ("flash_crash", "volume_burst", "stale_feed", "slow_bleed")

_START_PRICES = {"AAPL": 228.0, "MSFT": 431.0, "NVDA": 141.0, "TSLA": 352.0,
                 "AMZN": 207.0, "JPM": 246.0}


@dataclass
class _Drill:
    kind: str
    start: int      # tick index for that symbol
    length: int


class SyntheticMarket:
    """Geometric random walk per symbol with lognormal volume.

    Calm by design: every real anomaly in the output is one we injected, which makes
    precision/recall measurable without labelled market data.
    """

    def __init__(self, symbols: list[str] | tuple[str, ...], seed: int = 7,
                 tick_seconds: float = 1.0, start_ts: float | None = None):
        self.rng = random.Random(seed)
        self.symbols = list(symbols)
        self.tick_seconds = tick_seconds
        self.ts = start_ts if start_ts is not None else time.time()
        self.price = {s: _START_PRICES.get(s, 100.0) for s in self.symbols}
        self.base_volume = {s: self.rng.uniform(800, 3000) for s in self.symbols}
        self.vol = {s: self.rng.uniform(0.0004, 0.0009) for s in self.symbols}  # per-tick sigma
        self.vol_state = {s: 0.0 for s in self.symbols}
        self.step_no = {s: 0 for s in self.symbols}
        self.drills: dict[str, list[_Drill]] = {s: [] for s in self.symbols}
        self.injected: list[tuple[str, str, int]] = []  # (symbol, kind, start) for scoring

    def schedule(self, symbol: str, kind: str, after_ticks: int) -> None:
        if kind not in DRILLS:
            raise ValueError(f"unknown drill {kind!r}, pick one of {DRILLS}")
        length = {"flash_crash": 12, "volume_burst": 4, "stale_feed": 60, "slow_bleed": 90}[kind]
        start = self.step_no[symbol] + after_ticks
        self.drills[symbol].append(_Drill(kind, start, length))
        self.injected.append((symbol, kind, start))

    def _active(self, symbol: str) -> _Drill | None:
        n = self.step_no[symbol]
        for d in self.drills[symbol]:
            if d.start <= n < d.start + d.length:
                return d
        return None

    def _next(self, symbol: str) -> Tick:
        rng = self.rng
        n = self.step_no[symbol]
        ret = rng.gauss(0.0, self.vol[symbol])
        # volume clusters (AR(1) in log space): busy seconds follow busy seconds.
        # This is the structure the autoencoder learns; anomalies break it.
        self.vol_state[symbol] = 0.85 * self.vol_state[symbol] + rng.gauss(0.0, 0.35 * 0.527)
        volume = self.base_volume[symbol] * math.exp(self.vol_state[symbol])
        drill = self._active(symbol)
        freeze = False
        if drill:
            k = n - drill.start
            if drill.kind == "flash_crash":
                # sharp drop over 4 ticks, then a messy partial recovery
                ret += -0.018 if k < 4 else 0.009 if k < 9 else 0.0
                volume *= 8.0
            elif drill.kind == "volume_burst":
                volume *= 25.0
            elif drill.kind == "stale_feed":
                freeze = True
            elif drill.kind == "slow_bleed":
                # each step is small; only the sequence looks wrong
                ret -= 0.0011
                volume *= 1.6
        if not freeze:
            self.price[symbol] = round(self.price[symbol] * math.exp(ret), 2)
        self.step_no[symbol] = n + 1
        return Tick(symbol, self.ts, self.price[symbol], round(volume, 0))

    def stream(self, limit: int | None = None, realtime: bool = False) -> Iterator[Tick]:
        emitted = 0
        while limit is None or emitted < limit:
            for s in self.symbols:
                yield self._next(s)
                emitted += 1
                if limit is not None and emitted >= limit:
                    return
            self.ts += self.tick_seconds
            if realtime:
                time.sleep(self.tick_seconds)


class YahooPoller:
    """Polls 1-minute bars from Yahoo via yfinance and emits only new bars.

    Not truly tick-level, but it's free and real. Needs `pip install yfinance`.
    """

    def __init__(self, symbols: list[str] | tuple[str, ...], every_seconds: float = 60.0):
        import yfinance  # noqa: F401  (fail early with a clear error)
        self.symbols = list(symbols)
        self.every = every_seconds
        self.seen: dict[str, float] = {}

    def stream(self) -> Iterator[Tick]:
        import yfinance as yf
        while True:
            data = yf.download(self.symbols, period="1d", interval="1m",
                               group_by="ticker", progress=False, auto_adjust=False)
            for s in self.symbols:
                frame = data[s].dropna() if len(self.symbols) > 1 else data.dropna()
                for idx, row in frame.iterrows():
                    ts = idx.timestamp()
                    if ts <= self.seen.get(s, 0):
                        continue
                    self.seen[s] = ts
                    yield Tick(s, ts, float(row["Close"]), float(row["Volume"]))
            time.sleep(self.every)
