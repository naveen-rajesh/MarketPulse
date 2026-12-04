"""Real market data.

Raw trades arrive whenever they happen, sometimes dozens in a second, sometimes
none for a while. The detector wants one regular series per symbol, so trades
are rolled up into 1-second ticks: last price in the second, total volume.
Seconds with no trades emit nothing (an illiquid minute is not a stale feed).

Coinbase needs no key and trades 24/7, which is why it's the default.
Finnhub covers US stocks (IEX) with a free key, but only during US market hours.
"""
from __future__ import annotations

import json
import logging
import math
import os
import queue
import time
from collections.abc import Callable, Iterable, Iterator
from datetime import datetime

from .events import Tick

log = logging.getLogger(__name__)


class SecondBars:
    """Rolls trades into 1-second ticks, emitting each second once it's over."""

    def __init__(self, lateness: float = 0.25):
        self.lateness = lateness  # trades can arrive a bit after their second ends
        self.open: dict[tuple[str, int], list[float]] = {}  # (sym, sec) -> [last_ts, price, vol]

    def add(self, symbol: str, ts: float, price: float, volume: float) -> None:
        if price <= 0 or not math.isfinite(price):
            return
        key = (symbol, int(ts))
        bar = self.open.get(key)
        if bar is None:
            self.open[key] = [ts, price, volume]
        else:
            if ts >= bar[0]:
                bar[0], bar[1] = ts, price
            bar[2] += volume

    def due(self, now: float) -> list[Tick]:
        cutoff = now - 1.0 - self.lateness
        done = sorted((k for k in self.open if k[1] <= cutoff), key=lambda k: k[1])
        out = []
        for k in done:
            _, price, vol = self.open.pop(k)
            out.append(Tick(k[0], float(k[1]), round(price, 6), round(vol, 6)))
        return out


def _iso_to_epoch(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def parse_coinbase(msg: dict) -> Iterable[tuple[str, float, float, float]]:
    """`match` / `last_match` from the Exchange `matches` channel.

    Volume is dollar volume (size × price) so BTC and SOL are comparable and
    log-volume doesn't get squashed near zero for tiny fractional sizes.
    """
    if msg.get("type") != "match":   # skip last_match: it's a stale replay of history
        return ()
    price = float(msg["price"])
    return ((msg["product_id"], _iso_to_epoch(msg["time"]), price, float(msg["size"]) * price),)


def parse_finnhub(msg: dict) -> Iterable[tuple[str, float, float, float]]:
    if msg.get("type") != "trade":
        return ()
    return ((t["s"], t["t"] / 1000.0, float(t["p"]), float(t["v"])) for t in msg.get("data", []))


class WebSocketFeed:
    """Reconnecting websocket -> 1-second ticks. Blocking; run it in a thread.

    Symbols can be added while it runs (`watch`), which is how per-user
    watchlists work: the first person to ask for a symbol subscribes it for
    everyone, and the detector state for it is shared.
    """

    def __init__(self, name: str, url: str, symbols: Iterable[str],
                 sub_msgs: Callable[[list[str]], list[dict]],
                 parse: Callable[[dict], Iterable[tuple[str, float, float, float]]],
                 on_status: Callable[[str], None] = lambda s: None, max_symbols: int = 50):
        self.name = name
        self.url = url
        self.symbols: list[str] = []
        self.sub_msgs = sub_msgs
        self.parse = parse
        self.on_status = on_status
        self.max_symbols = max_symbols
        self._pending: queue.Queue[str] = queue.Queue()
        self.last_trade = time.monotonic()
        self.watch(symbols)

    def watch(self, symbols: Iterable[str]) -> list[str]:
        """Thread-safe. Returns the symbols that were newly added."""
        added = []
        for sym in symbols:
            if sym in self.symbols or len(self.symbols) >= self.max_symbols:
                continue
            self.symbols.append(sym)
            self._pending.put(sym)
            added.append(sym)
        return added

    def stream(self, stop: Callable[[], bool] = lambda: False) -> Iterator[Tick]:
        import websocket  # websocket-client

        backoff = 1.0
        while not stop():
            bars = SecondBars()
            try:
                self.on_status("connecting")
                ws = websocket.create_connection(self.url, timeout=10)
                while not self._pending.empty():   # a fresh connection subscribes everything
                    self._pending.get_nowait()
                for sub in self.sub_msgs(list(self.symbols)):
                    ws.send(json.dumps(sub))
                ws.settimeout(0.5)
                self.on_status("streaming")
                backoff = 1.0
                last_msg = time.monotonic()
                while not stop():
                    new = []
                    while not self._pending.empty():
                        new.append(self._pending.get_nowait())
                    if new:
                        for sub in self.sub_msgs(new):
                            ws.send(json.dumps(sub))
                    try:
                        raw = ws.recv()
                        last_msg = time.monotonic()
                        msg = json.loads(raw)
                        if msg.get("type") == "error":
                            raise RuntimeError(msg.get("message") or msg.get("msg") or str(msg))
                        for sym, ts, price, vol in self.parse(msg):
                            bars.add(sym, ts, price, vol)
                            self.last_trade = time.monotonic()
                    except websocket.WebSocketTimeoutException:
                        pass
                    if time.monotonic() - last_msg > 60:
                        raise TimeoutError("no messages for 60s")
                    yield from bars.due(time.time())
                ws.close()
            except Exception as e:  # network blips are normal; keep going
                log.warning("%s feed dropped: %s (retry in %.0fs)", self.name, e, backoff)
                self.on_status("offline")
                slept = 0.0
                while slept < backoff and not stop():
                    time.sleep(0.5)
                    slept += 0.5
                backoff = min(backoff * 2, 60)


def coinbase_feed(products: Iterable[str], on_status=lambda s: None) -> WebSocketFeed:
    return WebSocketFeed(
        "coinbase", os.environ.get("COINBASE_WS_URL", "wss://ws-feed.exchange.coinbase.com"),
        products,
        lambda syms: [{"type": "subscribe", "product_ids": syms, "channels": ["matches"]}],
        parse_coinbase, on_status)


def finnhub_feed(symbols: Iterable[str], token: str, on_status=lambda s: None) -> WebSocketFeed:
    # free plan allows 50 symbols per connection
    return WebSocketFeed(
        "finnhub", os.environ.get("FINNHUB_WS_URL", "wss://ws.finnhub.io") + f"?token={token}",
        symbols,
        lambda syms: [{"type": "subscribe", "symbol": s} for s in syms],
        parse_finnhub, on_status, max_symbols=50)
