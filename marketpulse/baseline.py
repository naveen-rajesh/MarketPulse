"""Rolling statistical baseline, one per symbol.

Each tick is scored against the window *before* it is added, otherwise a big move
partly explains itself and the z-score comes out smaller than it should.
"""
from __future__ import annotations

import math
from collections import deque


class RollingStat:
    """Mean/std over the last `window` values in O(1) per update."""

    def __init__(self, window: int):
        self.window = window
        self.values: deque[float] = deque()
        self.total = 0.0
        self.total_sq = 0.0
        self._since_resync = 0

    def __len__(self) -> int:
        return len(self.values)

    def push(self, x: float) -> None:
        self.values.append(x)
        self.total += x
        self.total_sq += x * x
        if len(self.values) > self.window:
            old = self.values.popleft()
            self.total -= old
            self.total_sq -= old * old
        # running sums drift after millions of updates; resync now and then
        self._since_resync += 1
        if self._since_resync >= 50_000:
            self.total = sum(self.values)
            self.total_sq = sum(v * v for v in self.values)
            self._since_resync = 0

    @property
    def mean(self) -> float:
        return self.total / len(self.values) if self.values else 0.0

    @property
    def std(self) -> float:
        n = len(self.values)
        if n < 2:
            return 0.0
        var = (self.total_sq - self.total * self.total / n) / (n - 1)
        return math.sqrt(max(var, 0.0))

    def z(self, x: float, floor: float = 1e-9) -> float:
        return (x - self.mean) / max(self.std, floor)


def _clip(x: float, mean: float, std: float, k: float) -> float:
    if std <= 0:
        return x
    return min(max(x, mean - k * std), mean + k * std)


class SymbolBaseline:
    """Turns raw ticks into two scale-free features: return z and volume z."""

    def __init__(self, window: int = 300, warmup: int = 60, clip_sigma: float = 4.0):
        self.ret = RollingStat(window)
        self.vol = RollingStat(window)
        self.warmup = warmup
        self.clip_sigma = clip_sigma
        self.last_price: float | None = None

    @property
    def ready(self) -> bool:
        return len(self.ret) >= self.warmup

    def score_then_update(self, price: float, volume: float) -> tuple[float, float] | None:
        """Returns (return_z, volume_z) or None while warming up."""
        if self.last_price is None or self.last_price <= 0 or price <= 0:
            self.last_price = price
            return None
        r = math.log(price / self.last_price)
        v = math.log1p(max(volume, 0.0))
        out = None
        if self.ready:
            out = (self.ret.z(r), self.vol.z(v))
            # winsorise before pushing so one crash doesn't inflate the std for
            # the next five minutes and hide the aftershocks
            r = _clip(r, self.ret.mean, self.ret.std, self.clip_sigma)
            v = _clip(v, self.vol.mean, self.vol.std, self.clip_sigma)
        self.ret.push(r)
        self.vol.push(v)
        self.last_price = price
        return out
