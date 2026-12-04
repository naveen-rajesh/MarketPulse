import math
import random
import statistics

from marketpulse.baseline import RollingStat, SymbolBaseline


def test_rolling_stat_matches_statistics_module():
    rng = random.Random(1)
    rs = RollingStat(window=50)
    values = [rng.gauss(3, 2) for _ in range(500)]
    for v in values:
        rs.push(v)
    tail = values[-50:]
    assert math.isclose(rs.mean, statistics.mean(tail), rel_tol=1e-9)
    assert math.isclose(rs.std, statistics.stdev(tail), rel_tol=1e-6)


def test_no_scores_during_warmup():
    b = SymbolBaseline(window=100, warmup=20)
    outs = [b.score_then_update(100 + i * 0.01, 1000) for i in range(21)]
    assert all(o is None for o in outs[:20])


def test_big_move_scores_high_and_does_not_poison_window():
    rng = random.Random(2)
    b = SymbolBaseline(window=200, warmup=50)
    price = 100.0
    for _ in range(300):
        price *= math.exp(rng.gauss(0, 0.0005))
        b.score_then_update(price, 1000 * math.exp(rng.gauss(0, 0.3)))
    std_before = b.ret.std
    rz, _ = b.score_then_update(price * 0.98, 1000)  # -2% in one tick
    assert rz < -20
    # winsorised: one crash must not blow up the std used for the next ticks
    assert b.ret.std < std_before * 1.2
