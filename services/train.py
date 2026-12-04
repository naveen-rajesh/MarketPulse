"""Train the sequence autoencoder.

    python -m services.train                       # on synthetic calm data
    python -m services.train --from-s3 2026-12-04  # on a real archived day

Windows are built from the same z-score features the detector uses, so the
model never sees raw prices and works across symbols.
"""
from __future__ import annotations

import argparse
import os
from collections import defaultdict

import numpy as np

from marketpulse.autoencoder import train
from marketpulse.baseline import SymbolBaseline
from marketpulse.config import settings
from marketpulse.events import Tick
from marketpulse.sources import SyntheticMarket


def windows_from_ticks(ticks, seq_len: int, window: int, stride: int = 2) -> np.ndarray:
    baselines: dict[str, SymbolBaseline] = defaultdict(lambda: SymbolBaseline(window))
    feats: dict[str, list] = defaultdict(list)
    for t in ticks:
        z = baselines[t.symbol].score_then_update(t.price, t.volume)
        if z is not None:
            feats[t.symbol].append(z)
    out = []
    for series in feats.values():
        arr = np.asarray(series, dtype=np.float32)
        for start in range(0, len(arr) - seq_len + 1, stride):
            out.append(arr[start:start + seq_len])
    return np.stack(out)


def load_ticks(args) -> list[Tick]:
    if args.from_s3:
        from marketpulse.eventstore import EventStore, s3_client
        store = EventStore(s3_client(), settings.s3_bucket, settings.s3_prefix)
        return list(store.read_day(args.from_s3))
    market = SyntheticMarket(settings.symbols, seed=args.seed, start_ts=1_760_000_000)
    return list(market.stream(limit=args.ticks))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--ticks", type=int, default=60_000)
    p.add_argument("--seq-len", type=int, default=32)
    p.add_argument("--epochs", type=int, default=12)
    p.add_argument("--seed", type=int, default=11)
    p.add_argument("--from-s3", metavar="YYYY-MM-DD")
    p.add_argument("--out", default=settings.model_path)
    args = p.parse_args()

    ticks = load_ticks(args)
    windows = windows_from_ticks(ticks, args.seq_len, settings.baseline_window)
    print(f"{len(ticks):,} ticks -> {len(windows):,} windows of {args.seq_len}")
    ckpt = train(windows, epochs=args.epochs, seed=args.seed)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    ckpt.save(args.out)
    print(f"saved {args.out}")


if __name__ == "__main__":
    main()
