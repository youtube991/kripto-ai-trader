import unittest

from simulation_resilience import (
    ResilienceMonitor, audit_portfolio_isolation, execution_cost, simulate_round_trip,
)


class SimulationResilienceTests(unittest.TestCase):
    def test_all_three_portfolios_are_audited_independently(self):
        settings = {
            "paper_balance_global_USDT": "1000",
            "paper_balance_tr_USDT": "2000",
            "paper_balance_tr_TRY": "3000",
        }
        trades = [
            {"exchange": "global", "quote_asset": "USDT"},
            {"exchange": "tr", "quote_asset": "USDT"},
            {"exchange": "tr", "quote_asset": "TRY"},
        ]
        report = audit_portfolio_isolation(settings, trades)
        self.assertTrue(report["ok"])
        self.assertEqual(report["trade_counts"], {"global:USDT": 1, "tr:USDT": 1, "tr:TRY": 1})
        self.assertEqual(len(set(report["balances"].values())), 3)

    def test_missing_balance_and_invalid_portfolio_fail_closed(self):
        report = audit_portfolio_isolation(
            {"paper_balance_global_USDT": "1000"},
            [{"exchange": "other", "quote_asset": "USD"}],
        )
        self.assertFalse(report["ok"])
        self.assertTrue(any("missing_or_invalid_balance" in e for e in report["errors"]))
        self.assertTrue(any("invalid_trade_portfolio" in e for e in report["errors"]))

    def test_fee_and_slippage_validation(self):
        self.assertEqual(execution_cost("tr", 0.001, 0.002),
                         {"fee_rate": 0.001, "slippage": 0.002})
        with self.assertRaises(ValueError):
            execution_cost("global", -0.1, 0.0)
        with self.assertRaises(ValueError):
            execution_cost("global", 0.0, 0.03)

    def test_buy_and_sell_costs_are_conservative(self):
        buy = simulate_round_trip("BUY", 100, 2, 0.001, 0.002)
        sell = simulate_round_trip("SELL", 100, 2, 0.001, 0.002)
        self.assertGreater(buy["fill_price"], 100)
        self.assertLess(sell["fill_price"], 100)
        self.assertLess(buy["cash_delta"], -200)
        self.assertLess(sell["cash_delta"], 200)

    def test_rejects_invalid_order_inputs(self):
        with self.assertRaises(ValueError):
            simulate_round_trip("BUY", 0, 1, 0.001, 0.001)
        with self.assertRaises(ValueError):
            simulate_round_trip("HOLD", 100, 1, 0.001, 0.001)

    def test_feed_disconnect_reconnect_and_staleness_counters(self):
        monitor = ResilienceMonitor()
        monitor.record("global", "connected")
        monitor.record("global", "message")
        monitor.record("global", "disconnected")
        monitor.record("global", "reconnected")
        monitor.record("global", "error", "test failure")
        snapshot = monitor.snapshot()
        self.assertEqual(snapshot["events"]["disconnects"], 1)
        self.assertEqual(snapshot["events"]["reconnects"], 1)
        self.assertEqual(snapshot["events"]["errors"], 1)
        self.assertEqual(snapshot["feeds"]["global"]["messages"], 1)
        self.assertFalse(snapshot["feeds"]["global"]["stale"])

    def test_report_is_explicitly_simulation_only(self):
        monitor = ResilienceMonitor()
        report = monitor.report({"ok": True, "read_only": True})
        self.assertTrue(report["simulation_only"])
        self.assertFalse(report["exchange_orders_sent"])
        self.assertEqual(report["health"], "ok")


if __name__ == "__main__":
    unittest.main()
