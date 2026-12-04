from marketpulse.livefeeds import SecondBars, parse_coinbase, parse_finnhub


def test_coinbase_match_becomes_dollar_volume_and_last_match_is_skipped():
    m = {"type": "match", "product_id": "BTC-USD", "price": "97000.50", "size": "0.002",
         "time": "2026-12-04T20:15:30.250000Z"}
    (sym, ts, price, vol), = parse_coinbase(m)
    assert sym == "BTC-USD" and price == 97000.5
    assert abs(vol - 194.001) < 1e-6
    assert ts == 1796415330.25
    assert list(parse_coinbase({**m, "type": "last_match"})) == []
    assert list(parse_coinbase({"type": "subscriptions"})) == []


def test_finnhub_trade_batch():
    m = {"type": "trade", "data": [{"s": "AAPL", "p": 230.1, "t": 1796415330250, "v": 100},
                                   {"s": "AAPL", "p": 230.2, "t": 1796415330900, "v": 50}]}
    rows = list(parse_finnhub(m))
    assert [r[2] for r in rows] == [230.1, 230.2]
    assert list(parse_finnhub({"type": "ping"})) == []


def test_second_bars_last_price_summed_volume_and_waits_for_the_second_to_end():
    b = SecondBars(lateness=0.25)
    b.add("X", 100.10, 10.0, 1)
    b.add("X", 100.90, 10.5, 2)
    b.add("X", 100.50, 10.2, 3)     # arrives late but is older: volume counts, price doesn't
    b.add("Y", 100.40, 5.0, 7)
    assert b.due(now=101.1) == []    # 100's bar might still get late trades
    out = b.due(now=101.3)
    assert [(t.symbol, t.ts, t.price, t.volume) for t in out] == [("X", 100.0, 10.5, 6), ("Y", 100.0, 5.0, 7)]
    assert b.due(now=105) == []      # no trades, no tick
