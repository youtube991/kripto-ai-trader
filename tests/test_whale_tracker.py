import unittest

import whale_tracker


class WhaleTrackerTests(unittest.TestCase):
    def setUp(self):
        with whale_tracker._lock:
            whale_tracker._events.clear()
            whale_tracker._rollups.clear()
            whale_tracker._rollup_totals.clear()

    def test_large_global_taker_buy_is_reported(self):
        whale_tracker._handle_trade("global", {
            "e": "aggTrade", "s": "BTCUSDT", "a": 101,
            "p": "60000", "q": "2", "m": False, "T": 1700000000000,
        })
        data = whale_tracker.snapshot()
        self.assertEqual(data["events"][0]["side"], "BUY")
        self.assertEqual(data["events"][0]["notional"], 120000)
        self.assertEqual(data["events"][0]["quote_asset"], "USDT")

    def test_maker_flag_maps_to_aggressive_sell_and_net_flow(self):
        base = {"e": "aggTrade", "s": "ETHUSDT", "p": "4000", "T": 1700000000000}
        whale_tracker._handle_trade("global", dict(base, a=201, q="30", m=False))
        whale_tracker._handle_trade("global", dict(base, a=202, q="28", m=True))
        data = whale_tracker.snapshot()
        self.assertEqual(data["events"][0]["side"], "SELL")
        flow = next(x for x in data["flow_1m"] if x["symbol"] == "ETHUSDT")
        self.assertEqual(flow["dominant_side"], "BUY")
        self.assertEqual(flow["net_taker_flow_1m"], 8000)

    def test_binance_tr_notional_stays_in_try(self):
        whale_tracker._handle_trade("tr", {
            "e": "aggTrade", "s": "BTCTRY", "a": 301,
            "p": "3000000", "q": "1", "m": True, "T": 1700000000000,
        })
        event = whale_tracker.snapshot()["events"][0]
        self.assertEqual(event["venue"], "Binance TR")
        self.assertEqual(event["quote_asset"], "TRY")
        self.assertEqual(event["notional"], 3000000)
        self.assertEqual(event["side"], "SELL")


if __name__ == "__main__":
    unittest.main()
