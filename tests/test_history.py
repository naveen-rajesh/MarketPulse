from fastapi.testclient import TestClient

from marketpulse import history
from marketpulse.dashboard.app import create_app
from marketpulse.events import Anomaly
from marketpulse.history import TickHistory


def test_window_and_alerts():
    h = TickHistory(keep_seconds=100)
    for i in range(200):
        h.add_tick("X", 1000.0 + i, 10 + i * 0.01)
    pts, since = h.window("X", 30)
    assert len(pts) == 31 and pts[-1][0] == 1199.0
    h.add_alert(Anomaly("X", 1190.0, 11.9, "price_shock", 3, [], "major"))
    assert h.alerts_between("X", 1180, 1199) == [(1190.0, 11.9, "price_shock", "major")]
    assert h.window("nope", 30) == ([], None)


def test_candles_are_cached(monkeypatch):
    calls = []
    fake = {"crypto": lambda s, r: calls.append((s, r)) or [(1.0, 2.0), (2.0, 3.0)],
            "stocks": lambda s, r: [(1.0, 5.0)]}
    history._cache.clear()
    assert history.candles("ETH-USD", "1D", fake) == ([(1.0, 2.0), (2.0, 3.0)], "Coinbase")
    history.candles("ETH-USD", "1D", fake)
    assert calls == [("ETH-USD", "1D")]
    assert history.candles("AAPL", "5D", fake)[1] == "Yahoo Finance"


def test_history_endpoint_rules():
    client = TestClient(create_app(live_source="auto"))
    assert client.get("/history", params={"symbol": "AAPL", "range": "5m"}).json()["points"] == []
    assert client.get("/history", params={"symbol": "AAPL", "range": "1D", "room": "drill"}).status_code == 400
    assert client.get("/history", params={"symbol": "x y", "range": "1D"}).status_code == 400
    assert client.get("/alerts/status").json() == {"enabled": False}
