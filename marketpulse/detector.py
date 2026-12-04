"""Combines the three signals into one verdict per tick.

  1. baseline   - single tick far from the rolling norm (return or volume)
  2. stale feed - price hasn't changed in N ticks (a real problem with real feeds)
  3. drift      - CUSUM on return z-scores; catches slow bleeds where no single
                  tick is extreme and the rolling baseline quietly follows along
  4. sequence   - LSTM autoencoder says the recent window looks unfamiliar

If several fire on the same tick they become one alert with all the reasons,
because three alerts for one flash crash is how people learn to mute alerts.

Every alert also gets a level, which is what notifications key off:
  info     statistically odd, worth a line in the log, not worth a ping
  major    big enough that someone watching this symbol would want to know
  extreme  the kind of move you'd want to hear about even if you weren't watching
Levels need both a large z-score *and* a large real move, so a 6σ wiggle on a
sleepy symbol (where σ is tiny) stays at info.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

import numpy as np

from .autoencoder import FEATURES, SequenceScorer
from .baseline import SymbolBaseline
from .events import Anomaly, Tick
from .stagetimer import StageTimer

LEVELS = ("info", "major", "extreme")


def level_of(kind: str, severity: float, move_pct: float) -> str:
    """How loudly to say it. `severity` is multiples of the kind's own threshold."""
    m = abs(move_pct)
    if kind == "price_shock":
        if m >= 1.5 or (severity >= 4 and m >= 0.5):
            return "extreme"
        if severity >= 2 and m >= 0.2:
            return "major"
    elif kind == "drift":
        if m >= 3:
            return "extreme"
        if m >= 1:
            return "major"
    elif kind == "volume_burst":
        if severity >= 1.6:        # ~8σ on log volume; volume alone is never extreme
            return "major"
    elif kind == "stale_feed":
        return "major"             # bad data is always worth knowing about
    return "info"                  # sequence-only alerts stay in the log


@dataclass
class _State:
    baseline: SymbolBaseline
    feats: deque
    stale_count: int = 0
    last_price: float | None = None
    seen: int = 0
    cusum_up: float = 0.0
    cusum_down: float = 0.0
    cusum_anchor: float | None = None   # price when the current CUSUM run started
    quiet_until: dict[str, int] = field(default_factory=dict)


class Detector:
    def __init__(self, scorer: SequenceScorer | None = None, *, window: int = 300,
                 z_threshold: float = 5.0, stale_after: int = 30, cooldown: int = 15,
                 ae_stride: int = 4, cusum_k: float = 0.5, cusum_h: float = 14.0,
                 timer: StageTimer | None = None):
        self.scorer = scorer
        self.window = window
        self.z = z_threshold
        self.stale_after = stale_after
        self.cooldown = cooldown
        self.ae_stride = ae_stride
        self.cusum_k = cusum_k
        self.cusum_h = cusum_h
        self.timer = timer or StageTimer()
        self.state: dict[str, _State] = {}
        self.seq_len = scorer.window if scorer else 32

    def _get(self, symbol: str) -> _State:
        st = self.state.get(symbol)
        if st is None:
            st = _State(SymbolBaseline(self.window), deque(maxlen=self.seq_len))
            self.state[symbol] = st
        return st

    def _quiet_for(self, kind: str) -> int:
        # a drift lasts minutes; one alert per episode is enough
        return {"sequence": self.seq_len, "drift": self.cooldown * 8}.get(kind, self.cooldown)

    def _allowed(self, st: _State, kind: str, length: int) -> bool:
        if st.seen < st.quiet_until.get(kind, 0):
            return False
        st.quiet_until[kind] = st.seen + length
        return True

    def process(self, ticks: list[Tick]) -> list[Anomaly]:
        findings: dict[int, list[tuple[str, float, str, float]]] = {}
        due: list[int] = []

        with self.timer.stage("features", len(ticks)):
            for i, t in enumerate(ticks):
                st = self._get(t.symbol)
                st.seen += 1
                hits = []

                prev = st.last_price
                # stale feed
                if st.last_price is not None and t.price == st.last_price:
                    st.stale_count += 1
                    if st.stale_count == self.stale_after:
                        hits.append(("stale_feed", st.stale_count / self.stale_after,
                                     f"price stuck at {t.price:.2f} for {st.stale_count} ticks", 0.0))
                else:
                    st.stale_count = 0
                st.last_price = t.price

                z = st.baseline.score_then_update(t.price, t.volume)
                if z is None:
                    continue
                rz, vz = z
                if abs(rz) >= self.z:
                    move = (t.price / prev - 1) * 100 if prev else 0.0
                    sign = "+" if rz > 0 else "-"
                    hits.append(("price_shock", abs(rz) / self.z,
                                 f"one-tick move of {move:+.2f}% ({sign}{abs(rz):.1f}σ vs the last "
                                 f"{len(st.baseline.ret)} ticks)", move))
                if vz >= self.z:
                    hits.append(("volume_burst", vz / self.z,
                                 f"volume {vz:.1f}σ above its recent norm", 0.0))
                # CUSUM: accumulate evidence of a sustained shift, forget slowly
                rzc = max(min(rz, 4.0), -4.0)
                if st.cusum_up == 0.0 and st.cusum_down == 0.0:
                    st.cusum_anchor = prev
                st.cusum_up = max(0.0, st.cusum_up + rzc - self.cusum_k)
                st.cusum_down = max(0.0, st.cusum_down - rzc - self.cusum_k)
                drift = max(st.cusum_up, st.cusum_down)
                if drift >= self.cusum_h:
                    way = "up" if st.cusum_up >= st.cusum_down else "down"
                    move = (t.price / st.cusum_anchor - 1) * 100 if st.cusum_anchor else 0.0
                    hits.append(("drift", drift / self.cusum_h,
                                 f"sustained drift {way}: {move:+.2f}% in small steps "
                                 f"(CUSUM {drift:.0f} vs limit {self.cusum_h:.0f})", move))
                    st.cusum_up = st.cusum_down = 0.0
                if hits:
                    findings[i] = hits
                st.feats.append((rz, vz))
                if (self.scorer is not None and len(st.feats) == self.seq_len
                        and st.seen % self.ae_stride == 0):
                    due.append(i)

        if due:
            with self.timer.stage("autoencoder", len(due)):
                windows = np.array([list(self.state[ticks[i].symbol].feats) for i in due],
                                   dtype=np.float32)
                totals, per_feat = self.scorer.score_batch(windows)
            for i, total, pf in zip(due, totals, per_feat, strict=True):
                ratio = float(total) / self.scorer.threshold
                if ratio >= 1.0:
                    main = FEATURES[int(np.argmax(pf))]
                    findings.setdefault(i, []).append((
                        "sequence", ratio,
                        f"last {self.seq_len} ticks look unlike this symbol "
                        f"({ratio:.1f}× usual reconstruction error, mostly {main})", 0.0))

        out: list[Anomaly] = []
        with self.timer.stage("verdict", len(findings)):
            for i in sorted(findings):
                t = ticks[i]
                st = self.state[t.symbol]
                kept = [h for h in findings[i] if self._allowed(st, h[0], self._quiet_for(h[0]))]
                if not kept:
                    continue
                kind, severity, _, _ = max(kept, key=lambda h: h[1])
                level = max((level_of(h[0], h[1], h[3]) for h in kept), key=LEVELS.index)
                out.append(Anomaly(t.symbol, t.ts, t.price, kind, round(severity, 2),
                                   [h[2] for h in kept], level))
        return out
