import re
import time

import pytest
from fake_brevo import FakeBrevo

from marketpulse.alerts import Alerter, Brevo, Signer
from marketpulse.events import Anomaly


@pytest.fixture
def setup():
    fake = FakeBrevo()
    watched = []
    al = Alerter(Brevo("k", fake.url), Signer("s" * 32), "https://desk.example", "me@example.com",
                 on_new_symbols=watched.extend)
    al.list_id = al.brevo.ensure_list()
    al.ready = True
    yield fake, al, watched
    fake.close()


def drain(al, fake, n):
    deadline = time.time() + 5
    while len(fake.sent) < n and time.time() < deadline:
        while not al.outbox.empty():
            item = al.outbox.get()
            al.brevo.send(al.sender, *item)
        time.sleep(0.01)
    return fake.sent


def crash(sym="AMD", level="extreme", ts=None):
    return Anomaly(sym, ts or time.time(), 101.2, "price_shock", 5.2,
                   ["one-tick move of -2.40% (-26.0σ vs the last 300 ticks)"], level)


def test_signer_rejects_tampering_and_expiry():
    s = Signer("x" * 32)
    tok = s.sign({"e": "a@b.co"}, ttl=60)
    assert s.verify(tok)["e"] == "a@b.co"
    body, mac = tok.split(".")
    assert s.verify(body[:-2] + "AA." + mac) is None
    assert Signer("y" * 32).verify(tok) is None
    assert s.verify(s.sign({"e": "a@b.co"}, ttl=-1)) is None


def test_double_opt_in_then_alerts_then_unsubscribe(setup):
    fake, al, watched = setup
    assert al.request("Naveen@Example.com", ["AMD", "BTC-USD"], "major", "1.2.3.4") == "sent"
    mail = drain(al, fake, 1)[0]
    assert mail["to"] == [{"email": "naveen@example.com"}] and "Confirm" in mail["subject"]
    assert al.on_anomaly(crash()) == 0                      # nothing before confirming

    token = re.search(r"/alerts/confirm\?t=([\w.\-]+)", mail["textContent"]).group(1)
    sub = al.confirm(token)
    assert sub.level == "major" and "AMD" in sub.symbols
    assert fake.contacts["naveen@example.com"]["attributes"]["MP_SYMBOLS"] == "AMD,BTC-USD"
    assert {"AMD", "BTC-USD"} <= set(watched)               # live feed told to subscribe them

    assert al.on_anomaly(crash(level="info")) == 0          # info never emails
    assert al.on_anomaly(crash("TSLA")) == 0                # not their symbol
    assert al.on_anomaly(crash()) == 1
    assert al.on_anomaly(crash()) == 0                      # same symbol within the hour
    alert = drain(al, fake, 2)[1]
    assert alert["subject"].startswith("[extreme] AMD")
    assert "List-Unsubscribe" in alert["headers"]

    unsub = re.search(r"/alerts/unsubscribe\?t=([\w.\-]+)", alert["textContent"]).group(1)
    assert al.unsubscribe(unsub) == "naveen@example.com"
    assert al.on_anomaly(crash("BTC-USD")) == 0
    al.reload()                                             # and it stays gone after a restart
    assert al.subs == {}


def test_subscribers_survive_a_restart(setup):
    fake, al, _ = setup
    al.request("a@b.co", ["NVDA"], "extreme", "ip")
    tok = re.search(r"t=([\w.\-]+)", drain(al, fake, 1)[0]["textContent"]).group(1)
    al.confirm(tok)
    fresh = Alerter(Brevo("k", fake.url), Signer("s" * 32), "https://d", "me@example.com")
    fresh.list_id = fresh.brevo.ensure_list()
    fresh.reload()
    assert fresh.subs["a@b.co"].symbols == frozenset({"NVDA"})
    assert fresh.list_id == al.list_id                      # found the same list, didn't make another


def test_limits(setup):
    fake, al, _ = setup
    assert al.request("not-an-email", ["AMD"], "major", "ip") == "invalid_email"
    assert al.request("a@b.co", [], "major", "ip") == "no_symbols"
    for _ in range(3):
        assert al.request("spam@b.co", ["AMD"], "major", "ip2") == "sent"
    assert al.request("spam@b.co", ["AMD"], "major", "ip3") == "slow_down"
    # per-subscriber daily cap
    from marketpulse.alerts import Subscriber
    al.subs["d@b.co"] = Subscriber("d@b.co", frozenset(f"S{i}" for i in range(10)), "major")
    n = sum(al.on_anomaly(crash(f"S{i}")) for i in range(10))
    assert n == al.per_day_cap
