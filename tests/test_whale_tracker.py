import whale_tracker


def _reset():
    with whale_tracker._lock:
        whale_tracker._events.clear()
        whale_tracker._rollups.clear()


def test_large_global_taker_buy_is_reported():
    _reset()
    whale_tracker._handle_trade("global", {
        "e": "aggTrade", "s": "BTCUSDT", "a": 101,
        "p": "60000", "q": "2", "m": False, "T": 1700000000000,
    })
    data = whale_tracker.snapshot()
    assert data["events"][0]["side"] == "BUY"
    assert data["events"][0]["notional"] == 120000
    assert data["events"][0]["quote_asset"] == "USDT"


def test_maker_flag_maps_to_aggressive_sell_and_net_flow():
    _reset()
    base = {"e": "aggTrade", "s": "ETHUSDT", "p": "4000", "T": 1700000000000}
    whale_tracker._handle_trade("global", dict(base, a=201, q="30", m=False))
    whale_tracker._handle_trade("global", dict(base, a=202, q="28", m=True))
    data = whale_tracker.snapshot()
    assert data["events"][0]["side"] == "SELL"
    flow = next(x for x in data["flow_1m"] if x["symbol"] == "ETHUSDT")
    assert flow["dominant_side"] == "BUY"
    assert flow["net_taker_flow_1m"] == 8000


def test_binance_tr_notional_stays_in_try():
    _reset()
    whale_tracker._handle_trade("tr", {
        "e": "aggTrade", "s": "BTCTRY", "a": 301,
        "p": "3000000", "q": "1", "m": True, "T": 1700000000000,
    })
    event = whale_tracker.snapshot()["events"][0]
    assert event["venue"] == "Binance TR"
    assert event["quote_asset"] == "TRY"
    assert event["notional"] == 3000000
    assert event["side"] == "SELL"
