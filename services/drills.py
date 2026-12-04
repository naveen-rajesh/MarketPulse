"""Fire drills: inject known faults into a synthetic session and grade the detector.

    python -m services.drills
    python -m services.drills --no-model   # baseline + stale rules only

Prints which drills were caught, how many ticks it took, false alarms per hour,
and the per-stage latency table. This is the number I look at after any change
to the detector, instead of eyeballing a chart and hoping.
"""
from __future__ import annotations

import argparse
import os
import random

from marketpulse.autoencoder import SequenceScorer
from marketpulse.config import settings
from marketpulse.detector import Detector
from marketpulse.sources import DRILLS, SyntheticMarket


def run(scorer, *, ticks_per_symbol: int = 7200, seed: int = 3, batch: int = 6):
    symbols = list(settings.symbols)
    market = SyntheticMarket(symbols, seed=seed, start_ts=1_760_000_000)
    rng = random.Random(seed)
    # one of each drill on random symbols, spaced out, after a warm-up
    at = 900
    for kind in DRILLS * 2:
        market.schedule(rng.choice(symbols), kind, after_ticks=at)
        at += rng.randint(500, 800)

    det = Detector(scorer, window=settings.baseline_window, z_threshold=settings.z_threshold,
                   stale_after=settings.stale_after, cooldown=settings.cooldown_ticks)
    alerts = []
    buf = []
    for tick in market.stream(limit=ticks_per_symbol * len(symbols)):
        buf.append(tick)
        if len(buf) == batch:
            step = market.step_no[tick.symbol]
            for a in det.process(buf):
                alerts.append((a, step))
            buf.clear()

    # grade
    grace = 100  # alert must land within this many ticks of the drill starting
    used = set()
    rows = []
    for sym, kind, start in market.injected:
        hit = None
        for j, (a, step) in enumerate(alerts):
            if a.symbol == sym and start <= step <= start + grace and j not in used:
                hit = (j, step - start, a)
                break
        if hit:
            # everything for that symbol inside the drill window counts as the same event
            for j, (a, step) in enumerate(alerts):
                if a.symbol == sym and start <= step <= start + grace:
                    used.add(j)
            rows.append((kind, sym, f"caught after {hit[1]:>3} ticks as {hit[2].kind} ({hit[2].level})"))
        else:
            rows.append((kind, sym, "MISSED"))
    false_alarms = [a for j, (a, _) in enumerate(alerts) if j not in used]
    hours = ticks_per_symbol * market.tick_seconds / 3600
    return rows, false_alarms, hours, det.timer


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--no-model", action="store_true")
    p.add_argument("--seed", type=int, default=3)
    args = p.parse_args()

    scorer = None
    if not args.no_model:
        if not os.path.exists(settings.model_path):
            raise SystemExit(f"no model at {settings.model_path}; run `make train` first "
                             "or pass --no-model")
        scorer = SequenceScorer.from_path(settings.model_path)

    rows, false_alarms, hours, timer = run(scorer, seed=args.seed)
    caught = sum(1 for r in rows if r[2] != "MISSED")
    print(f"\ndrills caught: {caught}/{len(rows)}")
    for kind, sym, verdict in rows:
        print(f"  {kind:<13}{sym:<6}{verdict}")
    print(f"\nfalse alarms: {len(false_alarms)} over {hours:.1f} simulated hours per symbol")
    for a in false_alarms[:5]:
        print(f"  {a.symbol:<6}{a.kind:<13}{a.reasons[0]}")
    print("\n" + timer.table())


if __name__ == "__main__":
    main()
