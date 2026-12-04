"""Price history for the expanded chart.

Short ranges come from what this server has seen itself: every 1-second tick
for the last hour, per symbol. Longer ranges come from free candle APIs:
Coinbase for crypto, Yahoo Finance's public chart data for US stocks (Finnhub's
free plan doesn't include candles). Candle responses are cached for a few
minutes so a busy page doesn't hammer either of them.
"""
from __future__ import annotations

import json
import logging
import threading
import time
import urllib.parse
import urllib.request
from collections import defaultdict, deque

log = logging.getLogger(__name__)

# range -> seconds of live buffer, or None if it comes from candles
BUFFER_RANGES = {"30s": 30, "1m": 60, "5m": 300, "15m": 900}
CANDLE_RANGES = ("1h", "1D", "5D", "1M", "6M")
KEEP_SECONDS = 3600


class TickHistory:
    """What this server has seen: 1-second prices and the alerts raised on them."""

    def __init__(self, keep_seconds: int = KEEP_SECONDS):
        self.keep = keep_seconds
        self.prices: dict[str, deque] = defaultdict(lambda: deque(maxlen=keep_seconds + 60))
        self.alerts: dict[str, deque] = defaultdict(lambda: deque(maxlen=200))
        self.lock = threading.Lock()

    def add_tick(self, symbol: str, ts: float, price: float) -> None:
        with self.lock:
            self.prices[symbol].append((ts, price))

    def add_alert(self, a) -> None:
        with self.lock:
            self.alerts[a.symbol].append((a.ts, a.price, a.kind, a.level))

    def window(self, symbol: str, seconds: int) -> tuple[list, float | None]:
        with self.lock:
            pts = list(self.prices.get(symbol, ()))
        if not pts:
            return [], None
        cutoff = pts[-1][0] - seconds
        return [p for p in pts if p[0] >= cutoff], pts[0][0]

    def alerts_between(self, symbol: str, start: float, end: float) -> list:
        with self.lock:
            return [a for a in self.alerts.get(symbol, ()) if start <= a[0] <= end + 1]


# ---------------------------------------------------------------- candles
_cache: dict[tuple[str, str], tuple[float, list]] = {}
_cache_lock = threading.Lock()
CACHE_SECONDS = 180


def _get_json(url: str, timeout: float = 8.0):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 MarketPulse",
                                               "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


# Coinbase: granularity must be one of 60, 300, 900, 3600, 21600, 86400; max 300 candles
_CB = {"1h": (3600, 60), "1D": (86400, 300), "5D": (5 * 86400, 3600),
       "1M": (30 * 86400, 21600), "6M": (182 * 86400, 86400)}


def coinbase_candles(product: str, rng: str) -> list[tuple[float, float]]:
    span, gran = _CB[rng]
    end = int(time.time())
    out: list[tuple[float, float]] = []
    start = end - span
    while start < end:   # 6M of daily candles needs one request; keep the loop for safety
        chunk_end = min(end, start + gran * 300)
        q = urllib.parse.urlencode({"granularity": gran, "start": start, "end": chunk_end})
        rows = _get_json(f"https://api.exchange.coinbase.com/products/{product}/candles?{q}")
        # rows: [time, low, high, open, close, volume], newest first
        out += [(float(r[0]), float(r[4])) for r in rows]
        start = chunk_end
    return sorted(set(out))


# Yahoo: (range, interval)
_YF = {"1h": ("1d", "1m"), "1D": ("1d", "5m"), "5D": ("5d", "30m"),
       "1M": ("1mo", "1d"), "6M": ("6mo", "1d")}


def yahoo_candles(ticker: str, rng: str) -> list[tuple[float, float]]:
    yr, interval = _YF[rng]
    q = urllib.parse.urlencode({"range": yr, "interval": interval, "includePrePost": "false"})
    data = _get_json(f"https://query1.finance.yahoo.com/v8/finance/chart/"
                     f"{urllib.parse.quote(ticker)}?{q}")
    res = data["chart"]["result"][0]
    ts = res.get("timestamp") or []
    closes = res["indicators"]["quote"][0].get("close") or []
    pts = [(float(t), float(c)) for t, c in zip(ts, closes, strict=False) if c is not None]
    if rng == "1h":
        pts = [p for p in pts if p[0] >= pts[-1][0] - 3600] if pts else pts
    return pts


def candles(symbol: str, rng: str, fetchers=None) -> tuple[list, str]:
    """(points, source name). Raises on failure; the caller turns that into a message."""
    is_crypto = symbol.endswith("-USD")
    key = (symbol, rng)
    now = time.monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < CACHE_SECONDS:
            return hit[1], ("Coinbase" if is_crypto else "Yahoo Finance")
    f = fetchers or {"crypto": coinbase_candles, "stocks": yahoo_candles}
    pts = f["crypto"](symbol, rng) if is_crypto else f["stocks"](symbol, rng)
    with _cache_lock:
        _cache[key] = (now, pts)
        if len(_cache) > 500:
            for k in sorted(_cache, key=lambda k: _cache[k][0])[:100]:
                _cache.pop(k, None)
    return pts, ("Coinbase" if is_crypto else "Yahoo Finance")
