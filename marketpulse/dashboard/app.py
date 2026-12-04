"""The desk: two rooms over Server-Sent Events.

  live   real trades: US stocks while the market is open (Finnhub), crypto otherwise
         (Coinbase); or the Kafka pipeline
  drill  synthetic market where you can break things on purpose

    python -m marketpulse.dashboard                       # live room + drill room
    python -m marketpulse.dashboard --live-source none    # offline, drill room only
    python -m marketpulse.dashboard --live-source kafka   # read the docker-compose pipeline

SSE instead of websockets: one direction, survives proxies, reconnects on its own.
"""
from __future__ import annotations

import argparse
import asyncio
import functools
import json
import logging
import os
import random
import re
import threading
import time
from collections.abc import Iterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse

from .. import markethours
from ..config import settings
from ..detector import Detector
from ..events import Anomaly, Tick
from ..sources import DRILLS, SyntheticMarket

STATIC = Path(__file__).parent / "static"
log = logging.getLogger("desk")

CRYPTO_DEFAULT = "BTC-USD,ETH-USD,SOL-USD,XRP-USD,DOGE-USD,LINK-USD"
STOCKS_DEFAULT = "AAPL,MSFT,NVDA,TSLA,AMZN,JPM"


class Room:
    """Fan-out from one feed thread to every browser watching this room."""

    def __init__(self, name: str):
        self.name = name
        self.loop: asyncio.AbstractEventLoop | None = None
        self.clients: set[asyncio.Queue] = set()
        self.recent: list[str] = []     # last anomalies, replayed to new tabs
        self.last_tick: dict[str, str] = {}
        self.hello: dict = {}
        self.status = "starting"

    def publish(self, kind: str, payload: dict) -> None:
        msg = f"event: {kind}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"
        if kind == "anomaly":
            self.recent = (self.recent + [msg])[-40:]
        elif kind == "tick":
            self.last_tick[payload["s"]] = msg
        elif kind == "status":
            self.status = payload["state"]
        if self.loop is None:
            return
        for q in list(self.clients):
            self.loop.call_soon_threadsafe(_offer, q, msg)

    def snapshot(self) -> list[str]:
        return [f"event: hello\ndata: {json.dumps(self.hello)}\n\n",
                f"event: status\ndata: {json.dumps({'state': self.status})}\n\n",
                *self.last_tick.values(), *self.recent]


def _offer(q: asyncio.Queue, msg: str) -> None:
    if q.qsize() < 2000:   # a stalled tab shouldn't eat memory forever
        q.put_nowait(msg)


class Throttle:
    """At most one tick per symbol per interval goes to the browser."""

    def __init__(self, every: float):
        self.every = every
        self.last: dict[str, float] = {}

    def ok(self, symbol: str) -> bool:
        now = time.monotonic()
        if now - self.last.get(symbol, 0) >= self.every:
            self.last[symbol] = now
            return True
        return False


def _tick(t: Tick) -> dict:
    return {"s": t.symbol, "t": t.ts, "p": t.price, "v": t.volume}


def _scorer(margin: float = 1.0):
    if not os.path.exists(settings.model_path):
        return None
    from ..autoencoder import SequenceScorer
    s = SequenceScorer.from_path(settings.model_path)
    s.threshold *= margin
    return s


def _pump(room: Room, ticks: Iterator[Tick], det: Detector, batch_every: float = 0.25,
          batch_size: int = 64) -> None:
    """Shared loop: batch ticks, detect, publish."""
    throttle = Throttle(0.25)
    buf: list[Tick] = []
    last_flush = last_stage = time.monotonic()
    for t in ticks:
        buf.append(t)
        if throttle.ok(t.symbol):
            room.publish("tick", _tick(t))
        now = time.monotonic()
        if now - last_flush >= batch_every or len(buf) >= batch_size:
            for a in det.process(buf):
                room.publish("anomaly", a.to_dict())
            buf.clear()
            last_flush = now
        if now - last_stage > 2:
            room.publish("stages", det.timer.report())
            last_stage = now


# ---------------------------------------------------------------- drill room
def run_drill(room: Room, market: SyntheticMarket) -> None:
    det = Detector(_scorer(), window=settings.baseline_window, z_threshold=settings.z_threshold,
                   stale_after=settings.stale_after, cooldown=settings.cooldown_ticks)
    # fast-forward the baseline warm-up so the page is useful immediately
    market.ts -= 400 * market.tick_seconds
    warm = list(market.stream(limit=len(market.symbols) * 400))
    n = len(market.symbols)
    for i in range(0, len(warm), n):
        det.process(warm[i:i + n])
    room.publish("status", {"state": "streaming"})
    rng = random.Random()

    def ticks() -> Iterator[Tick]:
        next_auto = time.monotonic() + 45
        while True:
            for s in market.symbols:
                yield market._next(s)
            market.ts += market.tick_seconds
            if time.monotonic() > next_auto:   # keep an idle room interesting
                market.schedule(rng.choice(market.symbols), rng.choice(DRILLS), after_ticks=5)
                next_auto = time.monotonic() + rng.uniform(40, 90)
            time.sleep(market.tick_seconds)

    # one batch per round of symbols, so the autoencoder scores them together
    _pump(room, ticks(), det, batch_every=float("inf"), batch_size=n)


# ---------------------------------------------------------------- live room
STOCK_RE = re.compile(r"^[A-Z]{1,5}(\.[A-Z])?$")
CRYPTO_RE = re.compile(r"^[A-Z0-9]{2,10}-USD$")


def classify(sym: str) -> tuple[str, str] | None:
    """('stocks'|'crypto', normalised symbol) or None if it can't be either."""
    s = sym.strip().upper()
    if CRYPTO_RE.match(s):
        return "crypto", s
    if STOCK_RE.match(s):
        return "stocks", s
    return None


class LiveDesk:
    """Runs the live room: US stocks while the market is open, crypto otherwise.

    Stocks need a Finnhub key. If stock trades stop arriving while the clock
    says the market is open (holiday, half-day, outage), it falls back to
    crypto for half an hour rather than showing a frozen board.
    """

    QUIET_FALLBACK = 300      # seconds without a stock trade before giving up
    FALLBACK_FOR = 1800

    def __init__(self, room: Room, token: str | None, force: str | None = None):
        self.room = room
        self.token = token
        self.force = force           # "stocks" | "crypto" | None for automatic
        self.defaults = {"stocks": os.environ.get("STOCK_SYMBOLS", STOCKS_DEFAULT).split(","),
                         "crypto": os.environ.get("CRYPTO_SYMBOLS", CRYPTO_DEFAULT).split(",")}
        self.requested: dict[str, list[str]] = {"stocks": [], "crypto": []}
        self.mode: str | None = None
        self.feed = None
        self.stocks_paused_until = 0.0
        self.lock = threading.Lock()
        self.det = Detector(_scorer(margin=float(os.environ.get("LIVE_AE_MARGIN", "1.5"))),
                            window=settings.baseline_window, z_threshold=settings.z_threshold,
                            stale_after=120, cooldown=settings.cooldown_ticks)

    # which feed should be running right now, and why
    def plan(self) -> tuple[str, str]:
        if self.force:
            return self.force, f"pinned to {self.force}"
        if not self.token:
            return "crypto", "no Finnhub key configured, so stocks are off"
        if not markethours.is_open():
            return "crypto", "US market is closed"
        if time.monotonic() < self.stocks_paused_until:
            return "crypto", "US market should be open but no trades are coming in (holiday?)"
        return "stocks", "US market is open"

    def market_info(self) -> dict:
        return {"open": markethours.is_open(),
                "next_open": markethours.next_open().timestamp(),
                "closes": markethours.next_close().timestamp(),
                "stocks_enabled": bool(self.token) or self.force == "stocks"}

    def watch(self, symbols: list[str]) -> dict:
        accepted, rejected = [], []
        for raw in symbols[:12]:
            c = classify(raw)
            if c is None:
                rejected.append(raw)
                continue
            kind, sym = c
            with self.lock:
                if sym not in self.requested[kind] and sym not in self.defaults[kind]:
                    self.requested[kind] = (self.requested[kind] + [sym])[-45:]
                if self.mode == kind and self.feed is not None:
                    self.feed.watch([sym])
            accepted.append(sym)
        return {"accepted": accepted, "rejected": rejected}

    def run(self) -> None:
        from ..livefeeds import coinbase_feed, finnhub_feed

        def status(state: str) -> None:
            self.room.publish("status", {"state": state})

        while True:
            mode, why = self.plan()
            with self.lock:
                symbols = list(dict.fromkeys(self.defaults[mode] + self.requested[mode]))
                self.feed = (finnhub_feed(symbols, self.token, status) if mode == "stocks"
                             else coinbase_feed(symbols, status))
                self.mode = mode
            feed = self.feed
            self.room.last_tick.clear()
            label = "US stocks via Finnhub (IEX)" if mode == "stocks" else "crypto via Coinbase"
            self.room.hello = {"room": "live", "mode": mode, "source": label, "why": why,
                               "symbols": self.defaults[mode], "drills": [],
                               "market": self.market_info()}
            self.room.publish("hello", self.room.hello)
            log.info("live room: %s (%s)", label, why)

            checked = [time.monotonic()]
            stop = functools.partial(self._should_switch, mode, feed, checked)
            _pump(self.room, feed.stream(stop=stop), self.det)

    def _should_switch(self, mode: str, feed, checked: list[float]) -> bool:
        now = time.monotonic()
        if now - checked[0] < 5:
            return False
        checked[0] = now
        if mode == "stocks" and now - feed.last_trade > self.QUIET_FALLBACK:
            self.stocks_paused_until = now + self.FALLBACK_FOR
        return self.plan()[0] != mode


def run_kafka(room: Room) -> None:
    from ..kafka_io import batches, consumer
    c = consumer(settings.kafka_bootstrap, f"desk-{os.getpid()}",
                 [settings.topic_ticks, settings.topic_anomalies])
    throttle = Throttle(0.25)
    room.publish("status", {"state": "streaming"})
    for msgs in batches(c, timeout=0.2):
        for m in msgs:
            if m.topic() == settings.topic_anomalies:
                room.publish("anomaly", Anomaly.from_bytes(m.value()).to_dict())
            else:
                t = Tick.from_bytes(m.value())
                if throttle.ok(t.symbol):
                    room.publish("tick", _tick(t))


def _guard(fn, *args) -> None:
    """A crashed feed thread should say so, not leave a silent page."""
    try:
        fn(*args)
    except Exception:
        log.exception("feed thread died")
        args[0].publish("status", {"state": "offline"})


# ---------------------------------------------------------------- app
def create_app(live_source: str = "auto", speed: float = 4.0) -> FastAPI:
    rooms: dict[str, Room] = {"drill": Room("drill")}
    market = SyntheticMarket(settings.symbols, seed=random.randrange(10_000),
                             tick_seconds=1.0 / speed)
    rooms["drill"].hello = {"room": "drill", "source": "synthetic market",
                            "symbols": market.symbols, "drills": list(DRILLS)}

    desk: LiveDesk | None = None
    if live_source in ("auto", "coinbase", "finnhub"):
        force = {"coinbase": "crypto", "finnhub": "stocks"}.get(live_source)
        rooms["live"] = Room("live")
        desk = LiveDesk(rooms["live"], os.environ.get("FINNHUB_TOKEN") or None, force)
        rooms["live"].hello = {"room": "live", "mode": None, "source": "", "symbols": [],
                               "drills": [], "market": desk.market_info()}
    elif live_source == "kafka":
        rooms["live"] = Room("live")
        rooms["live"].hello = {"room": "live", "mode": "kafka", "source": "Kafka pipeline",
                               "symbols": list(settings.symbols), "drills": []}

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        loop = asyncio.get_running_loop()
        for r in rooms.values():
            r.loop = loop
        threading.Thread(target=_guard, args=(run_drill, rooms["drill"], market),
                         daemon=True, name="drill").start()
        if desk is not None:
            threading.Thread(target=_guard, args=(lambda _room: desk.run(), rooms["live"]),
                             daemon=True, name="live").start()
        elif "live" in rooms:
            threading.Thread(target=_guard, args=(run_kafka, rooms["live"]),
                             daemon=True, name="live").start()
        yield

    try:
        # newer FastAPI ships OpenTelemetry hooks; they crash on some setups and the
        # desk doesn't need them
        app = FastAPI(title="Market Pulse", lifespan=lifespan,
                      telemetry={"tracing": False, "metrics": False, "logs": False})
    except TypeError:  # older FastAPI without the telemetry argument
        app = FastAPI(title="Market Pulse", lifespan=lifespan)

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        return (STATIC / "index.html").read_text(encoding="utf-8")

    @app.get("/rooms")
    async def list_rooms() -> dict:
        return {"rooms": sorted(rooms, key=lambda n: n != "live"),
                "default": "live" if "live" in rooms else "drill"}

    @app.get("/stream")
    async def stream(request: Request, room: str = "drill") -> StreamingResponse:
        r = rooms.get(room)
        if r is None:
            raise HTTPException(404, "no such room")
        q: asyncio.Queue = asyncio.Queue()
        r.clients.add(q)

        async def gen():
            try:
                for msg in r.snapshot():
                    yield msg
                while not await request.is_disconnected():
                    try:
                        yield await asyncio.wait_for(q.get(), timeout=15)
                    except TimeoutError:
                        yield ": keep-alive\n\n"
            finally:
                r.clients.discard(q)

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    @app.post("/drill/{kind}/{symbol}")
    async def drill(kind: str, symbol: str) -> dict:
        if symbol not in market.symbols or kind not in DRILLS:
            raise HTTPException(404, "unknown symbol or drill")
        market.schedule(symbol, kind, after_ticks=3)
        return {"scheduled": kind, "symbol": symbol}

    @app.post("/watch")
    async def watch(body: dict) -> dict:
        if desk is None:
            raise HTTPException(400, "no live feed to add symbols to")
        syms = body.get("symbols")
        if not isinstance(syms, list) or not all(isinstance(x, str) for x in syms):
            raise HTTPException(422, "symbols must be a list of strings")
        return desk.watch(syms)

    @app.get("/healthz")
    async def health() -> dict:
        return {"ok": True, "rooms": {n: {"status": r.status, "watching": len(r.clients)}
                                      for n, r in rooms.items()}}

    return app


def main() -> None:
    import uvicorn
    p = argparse.ArgumentParser()
    p.add_argument("--live-source", choices=["auto", "coinbase", "finnhub", "kafka", "none"],
                   default=os.environ.get("LIVE_SOURCE", "auto"),
                   help="auto: US stocks while the market is open (needs FINNHUB_TOKEN), crypto otherwise")
    p.add_argument("--demo", action="store_true", help="same as --live-source none")
    p.add_argument("--speed", type=float, default=4.0, help="drill-room ticks per second per symbol")
    p.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8050")))
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    source = "none" if args.demo else args.live_source
    if source == "finnhub" and not os.environ.get("FINNHUB_TOKEN"):
        raise SystemExit("set FINNHUB_TOKEN (free key from finnhub.io) or use --live-source auto")
    uvicorn.run(create_app(source, args.speed), host="0.0.0.0", port=args.port, log_level="warning")
