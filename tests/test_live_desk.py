import time

from fastapi.testclient import TestClient

from marketpulse.dashboard import app as desk_app
from marketpulse.dashboard.app import LiveDesk, Room, classify, create_app


def test_classify_symbols():
    assert classify("aapl") == ("stocks", "AAPL")
    assert classify("BRK.B") == ("stocks", "BRK.B")
    assert classify("btc-usd") == ("crypto", "BTC-USD")
    assert classify("drop table") is None
    assert classify("TOOLONG") is None


def test_plan_picks_stocks_only_when_open_with_a_key(monkeypatch):
    open_ = [True]
    monkeypatch.setattr(desk_app.markethours, "is_open", lambda: open_[0])
    assert LiveDesk(Room("live"), token=None).plan()[0] == "crypto"
    d = LiveDesk(Room("live"), token="k")
    assert d.plan()[0] == "stocks"
    open_[0] = False
    assert d.plan()[0] == "crypto"
    open_[0] = True
    d.stocks_paused_until = time.monotonic() + 60     # stock trades went quiet
    mode, why = d.plan()
    assert mode == "crypto" and "holiday" in why
    assert LiveDesk(Room("live"), token=None, force="stocks").plan()[0] == "stocks"


def test_watch_endpoint_sorts_and_validates():
    client = TestClient(create_app(live_source="auto"))   # no lifespan: no real sockets
    r = client.post("/watch", json={"symbols": ["amd", "avax-usd", "not a ticker"]}).json()
    assert r == {"accepted": ["AMD", "AVAX-USD"], "rejected": ["not a ticker"]}
    assert client.post("/watch", json={"symbols": "AMD"}).status_code == 422
