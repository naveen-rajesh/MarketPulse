"""Tiny per-stage latency profiler.

I used this to find out where time actually went (spoiler: it was the
autoencoder, called once per tick; batching across symbols fixed most of it).
"""
from __future__ import annotations

import time
from collections import defaultdict, deque
from contextlib import contextmanager


class StageTimer:
    def __init__(self, keep: int = 5000):
        self.samples: dict[str, deque[float]] = defaultdict(lambda: deque(maxlen=keep))
        self.counts: dict[str, int] = defaultdict(int)
        self.started = time.perf_counter()

    @contextmanager
    def stage(self, name: str, n: int = 1):
        t0 = time.perf_counter()
        try:
            yield
        finally:
            self.samples[name].append((time.perf_counter() - t0) * 1000.0)
            self.counts[name] += n

    def report(self) -> dict[str, dict[str, float]]:
        elapsed = max(time.perf_counter() - self.started, 1e-9)
        out = {}
        for name, s in self.samples.items():
            ordered = sorted(s)
            if not ordered:
                continue
            out[name] = {
                "p50_ms": round(ordered[len(ordered) // 2], 4),
                "p95_ms": round(ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))], 4),
                "per_sec": round(self.counts[name] / elapsed, 1),
            }
        return out

    def table(self) -> str:
        rows = [f"{'stage':<14}{'p50 ms':>10}{'p95 ms':>10}{'items/s':>12}"]
        for name, r in self.report().items():
            rows.append(f"{name:<14}{r['p50_ms']:>10.3f}{r['p95_ms']:>10.3f}{r['per_sec']:>12.1f}")
        return "\n".join(rows)
