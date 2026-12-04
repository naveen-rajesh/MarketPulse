from marketpulse.detector import Detector
from marketpulse.sources import SyntheticMarket

SYMS = ["AAA", "BBB", "CCC"]


def run(market, det, n):
    out = []
    for _ in range(0, n, len(SYMS)):
        batch = [market._next(s) for s in SYMS]
        market.ts += 1
        out += [(a, market.step_no[a.symbol]) for a in det.process(batch)]
    return out


def make(seed=5):
    return SyntheticMarket(SYMS, seed=seed, start_ts=1_700_000_000), Detector(None, window=300)


def test_calm_market_is_quiet():
    market, det = make()
    alerts = run(market, det, 3 * 3000)
    assert len(alerts) <= 1


def test_flash_crash_caught_within_two_ticks():
    market, det = make()
    market.schedule("BBB", "flash_crash", after_ticks=600)
    alerts = run(market, det, 3 * 900)
    hits = [(a, step) for a, step in alerts if a.symbol == "BBB" and step >= 600]
    assert hits, "flash crash not detected"
    assert hits[0][1] - 600 <= 2
    assert hits[0][0].kind in {"price_shock", "volume_burst"}


def test_stale_feed_caught_exactly_once():
    market, det = make()
    market.schedule("AAA", "stale_feed", after_ticks=500)
    alerts = run(market, det, 3 * 700)
    stale = [a for a, _ in alerts if a.kind == "stale_feed"]
    assert len(stale) == 1 and stale[0].symbol == "AAA"


def test_slow_bleed_caught_by_drift_not_by_single_tick_rule():
    market, det = make(seed=9)
    market.schedule("CCC", "slow_bleed", after_ticks=600)
    alerts = run(market, det, 3 * 800)
    kinds = {a.kind for a, step in alerts if a.symbol == "CCC" and step >= 600}
    assert "drift" in kinds
    assert "price_shock" not in kinds


def test_one_event_one_alert():
    """A crash trips several rules; the desk should get one alert, not three."""
    market, det = make()
    market.schedule("AAA", "flash_crash", after_ticks=600)
    alerts = run(market, det, 3 * 700)
    first = [a for a, step in alerts if a.symbol == "AAA" and 600 <= step <= 602]
    assert len(first) == 1
    assert len(first[0].reasons) >= 2


def test_levels_need_a_real_move_not_just_a_big_z():
    from marketpulse.detector import level_of
    assert level_of("price_shock", 6.0, 0.05) == "info"      # huge σ, tiny move: sleepy symbol
    assert level_of("price_shock", 2.5, 0.4) == "major"
    assert level_of("price_shock", 1.2, 2.0) == "extreme"
    assert level_of("drift", 1.0, -1.4) == "major"
    assert level_of("sequence", 9.0, 0.0) == "info"
    assert level_of("stale_feed", 1.0, 0.0) == "major"


def test_injected_crash_is_extreme_and_calm_market_never_reaches_major():
    market, det = make()
    calm = [a for a, _ in run(market, det, 3 * 3000)]
    assert all(a.level == "info" for a in calm)
    market.schedule("AAA", "flash_crash", after_ticks=200)
    hits = [a for a, _ in run(market, det, 3 * 300) if a.symbol == "AAA"]
    assert hits and hits[0].level == "extreme"
