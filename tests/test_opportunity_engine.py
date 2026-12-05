import unittest
import time

import opportunity_engine


class OpportunityRiskEngineTests(unittest.TestCase):
    def setUp(self):
        self.now_ms = int(time.time() * 1000)
        minute = self.now_ms // 60000
        prices = [1.0 + index * (0.01 / 30) for index in range(31)]
        self.good = {
            "price": 1.012,
            "last_event_ms": self.now_ms,
            "price_points": [
                [self.now_ms - 300000 + index * 10000, price]
                for index, price in enumerate(prices)
            ],
            "volume_buckets": [
                [minute - 5, 1000], [minute - 4, 1000], [minute - 3, 1000],
                [minute - 2, 1000], [minute - 1, 1000], [minute, 6000],
            ],
            "bid": 1.011, "bid_qty": 12000,
            "ask": 1.013, "ask_qty": 3000,
            "quote_volume_24h": 12_000_000,
            "high_24h": 1.02, "low_24h": 0.95,
        }

    def test_detects_ranked_opportunity_and_builds_risk_plan(self):
        results = opportunity_engine.analyze_opportunities({"ABCUSDT": self.good}, self.now_ms)
        self.assertEqual(len(results), 1)
        item = results[0]
        self.assertEqual(item["symbol"], "ABCUSDT")
        self.assertEqual(item["exchange"], "Binance Global")
        self.assertGreaterEqual(item["opportunity_score"], 48)
        self.assertEqual(len(item["entry_zone"]), 2)
        self.assertLess(item["stop"], item["entry_zone"][0])
        self.assertEqual(len(item["targets"]), 3)
        self.assertGreater(item["reliability"], 0)
        self.assertIn("hacim", item["components"])
        self.assertIn("momentum", item["components"])
        self.assertIn("alim_baskisi", item["components"])
        self.assertIn("kirilim", item["components"])
        self.assertIn("likidite", item["components"])
        self.assertFalse(item["live_orders_enabled"])

    def test_rejects_stale_market_data(self):
        stale = dict(self.good, last_event_ms=self.now_ms - 60000)
        self.assertEqual(opportunity_engine.analyze_opportunities({"ABCUSDT": stale}, self.now_ms), [])

    def test_rejects_illiquid_or_wide_spread_market(self):
        poor = dict(self.good, quote_volume_24h=10000, bid=1.0, ask=1.02)
        self.assertEqual(opportunity_engine.analyze_opportunities({"THINUSDT": poor}, self.now_ms), [])

    def test_rejects_missing_history(self):
        short = dict(self.good, price_points=self.good["price_points"][-3:])
        self.assertEqual(opportunity_engine.analyze_opportunities({"NEWUSDT": short}, self.now_ms), [])

    def test_allows_high_turnover_candidate_without_book_with_risk_penalty(self):
        no_book = dict(self.good, bid=0, bid_qty=0, ask=0, ask_qty=0)
        rows = opportunity_engine.analyze_opportunities({"NOB00KUSDT": no_book}, self.now_ms)
        self.assertEqual(len(rows), 1)
        self.assertFalse(rows[0]["order_book_confirmed"])
        self.assertIsNone(rows[0]["spread_pct"])
        self.assertGreaterEqual(rows[0]["fake_move_risk"], 25)
        self.assertIn("Anlık alış-satış kademesi doğrulanamadı", rows[0]["risk_reasons"])

    def test_rejects_low_turnover_candidate_without_book(self):
        no_book = dict(self.good, bid=0, bid_qty=0, ask=0, ask_qty=0,
                       quote_volume_24h=2_000_000)
        self.assertEqual(
            opportunity_engine.analyze_opportunities({"THINUSDT": no_book}, self.now_ms), []
        )

    def test_ranks_stronger_opportunity_first(self):
        stronger = dict(self.good, quote_volume_24h=25_000_000, bid_qty=20000, ask_qty=1000)
        weaker = dict(self.good, quote_volume_24h=5_000_000, bid_qty=6000, ask_qty=5000)
        rows = opportunity_engine.analyze_opportunities(
            {"WEAKUSDT": weaker, "STRONGUSDT": stronger}, self.now_ms
        )
        self.assertGreaterEqual(len(rows), 1)
        if len(rows) > 1:
            self.assertGreaterEqual(rows[0]["opportunity_score"], rows[1]["opportunity_score"])


if __name__ == "__main__":
    unittest.main()
