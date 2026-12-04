"""The desk: two rooms over Server-Sent Events.

  live   real trades (Coinbase by default, Finnhub with a key, or Kafka)
  drill  synthetic market where you can break things on purpose

    python -m marketpulse.dashboard                       # live crypto + drill room
    python -m marketpulse.dashboard --live-source none    # offline, drill room only
    python -m marketpulse.dashboard --live-source kafka   # read the docker-compose pipeline

SSE instead of websockets: one direction, survives proxies, reconnects on its own.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import threading
import time
from collections.abc import Iterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse

from ..config import settings
from ..detector import Detector
from ..events import Anomaly, Tick
from ..sources import DRILLS, SyntheticMarket

STATIC = Path(__file__).parent / "static"
log = logging.getLogger("desk")

COINBASE_DEFAULT = "BTC-USD,ETH-USD,SOL-USD,XRP-USD,DOGE-USD,LINK-USD"
FINNHUB_DEFAULT = "AAPL,MSFT,NVDA,TSLA,AMZN,JPM"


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
def run_live(room: Room, source: str, symbols: list[str]) -> None:
    from ..livefeeds import coinbase_feed, finnhub_feed

    def status(state: str) -> None:
        room.publish("status", {"state": state})

    if source == "coinbase":
        feed = coinbase_feed(symbols, status)
    elif source == "finnhub":
        feed = finnhub_feed(symbols, os.environ["FINNHUB_TOKEN"], status)
    else:
        raise ValueError(source)
    # Real 1-second bars are noisier than the synthetic market the autoencoder was
    # trained on, so it gets a wider margin here and a stale feed means 2 quiet minutes.
    det = Detector(_scorer(margin=float(os.environ.get("LIVE_AE_MARGIN", "1.5"))),
                   window=settings.baseline_window, z_threshold=settings.z_threshold,
                   stale_after=120, cooldown=settings.cooldown_ticks)
    _pump(room, feed.stream(), det)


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
def create_app(live_source: str = "coinbase", speed: float = 4.0,
               live_symbols: list[str] | None = None) -> FastAPI:
    rooms: dict[str, Room] = {"drill": Room("drill")}
    market = SyntheticMarket(settings.symbols, seed=random.randrange(10_000),
                             tick_seconds=1.0 / speed)
    rooms["drill"].hello = {"room": "drill", "source": "synthetic market",
                            "symbols": market.symbols, "drills": list(DRILLS)}

    if live_source != "none":
        if live_symbols is None:
            default = FINNHUB_DEFAULT if live_source == "finnhub" else COINBASE_DEFAULT
            live_symbols = os.environ.get("LIVE_SYMBOLS", default).split(",")
        if live_source == "kafka":
            live_symbols = list(settings.symbols)
        label = {"coinbase": "Coinbase trades", "finnhub": "Finnhub / IEX trades",
                 "kafka": "Kafka pipeline"}[live_source]
        rooms["live"] = Room("live")
        rooms["live"].hello = {"room": "live", "source": label, "symbols": live_symbols,
                               "drills": []}

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        loop = asyncio.get_running_loop()
        for r in rooms.values():
            r.loop = loop
        threading.Thread(target=_guard, args=(run_drill, rooms["drill"], market),
                         daemon=True, name="drill").start()
        if "live" in rooms:
            target = (run_kafka, rooms["live"]) if live_source == "kafka" else \
                (run_live, rooms["live"], live_source, rooms["live"].hello["symbols"])
            threading.Thread(target=_guard, args=target, daemon=True, name="live").start()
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

    @app.get("/healthz")
    async def health() -> dict:
        return {"ok": True, "rooms": {n: {"status": r.status, "watching": len(r.clients)}
                                      for n, r in rooms.items()}}

    return app


def main() -> None:
    import uvicorn
    p = argparse.ArgumentParser()
    p.add_argument("--live-source", choices=["coinbase", "finnhub", "kafka", "none"],
                   default=os.environ.get("LIVE_SOURCE", "coinbase"))
    p.add_argument("--demo", action="store_true", help="same as --live-source none")
    p.add_argument("--speed", type=float, default=4.0, help="drill-room ticks per second per symbol")
    p.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8050")))
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    source = "none" if args.demo else args.live_source
    if source == "finnhub" and not os.environ.get("FINNHUB_TOKEN"):
        raise SystemExit("set FINNHUB_TOKEN (free key from finnhub.io) or use --live-source coinbase")
    uvicorn.run(create_app(source, args.speed), host="0.0.0.0", port=args.port, log_level="warning")
