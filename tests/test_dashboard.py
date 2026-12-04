from fastapi.testclient import TestClient

from marketpulse.dashboard.app import create_app


def test_index_uses_google_sans_and_drill_endpoint_validates():
    app = create_app(live_source="none", speed=50)
    with TestClient(app) as client:
        html = client.get("/").text
        assert "Google+Sans" in html and '"Google Sans"' in html
        assert client.get("/rooms").json() == {"rooms": ["drill"], "default": "drill"}
        assert client.post("/drill/flash_crash/AAPL").status_code == 200
        assert client.post("/drill/meteor/AAPL").status_code == 404
        assert client.get("/healthz").json()["ok"] is True


def test_live_room_listed_first_when_enabled():
    app = create_app(live_source="coinbase", speed=50)
    client = TestClient(app)  # no lifespan: we don't want a real websocket in tests
    assert client.get("/rooms").json() == {"rooms": ["live", "drill"], "default": "live"}
