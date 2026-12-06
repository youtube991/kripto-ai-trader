import unittest
from decimal import Decimal

from simulated_order_engine import (
    IdempotencyConflict,
    OrderValidationError,
    SimulatedOrderEngine,
    normalize_limit_order,
)


FILTERS = {
    "minQty": "0.001",
    "maxQty": "100",
    "stepSize": "0.001",
    "tickSize": "0.01",
    "minNotional": "5",
}


class OrderNormalizationTests(unittest.TestCase):
    def test_quantity_floors_and_buy_price_rounds_down(self):
        order = normalize_limit_order("btcusdt", "BUY", "0.01289", "65000.019", FILTERS)
        self.assertEqual(order["symbol"], "BTCUSDT")
        self.assertEqual(order["quantity"], "0.012")
        self.assertEqual(order["price"], "65000.01")
        self.assertEqual(order["notional"], "780.00012")

    def test_sell_price_rounds_up_to_tick(self):
        order = normalize_limit_order("BTCUSDT", "SELL", "0.01", "65000.011", FILTERS)
        self.assertEqual(order["price"], "65000.02")

    def test_rejects_below_minimum_quantity(self):
        with self.assertRaises(OrderValidationError):
            normalize_limit_order("BTCUSDT", "BUY", "0.0009", "65000", FILTERS)

    def test_rejects_below_minimum_notional(self):
        with self.assertRaisesRegex(OrderValidationError, "minimum notional"):
            normalize_limit_order("BTCUSDT", "BUY", "0.001", "1000", FILTERS)

    def test_rejects_invalid_side_and_non_finite_values(self):
        with self.assertRaises(OrderValidationError):
            normalize_limit_order("BTCUSDT", "HOLD", "1", "10", FILTERS)
        with self.assertRaises(OrderValidationError):
            normalize_limit_order("BTCUSDT", "BUY", "NaN", "10", FILTERS)


class SimulatedOrderLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.engine = SimulatedOrderEngine()

    def submit(self, client_id="test-001", fill_ratio="1"):
        return self.engine.submit(
            client_order_id=client_id,
            symbol="BTCUSDT",
            side="BUY",
            quantity="0.01",
            price="65000",
            filters=FILTERS,
            fill_ratio=fill_ratio,
        )

    def test_full_fill_and_exchange_is_never_called(self):
        order = self.submit()
        self.assertEqual(order["status"], "FILLED")
        self.assertEqual(order["executed_quantity"], "0.01")
        self.assertFalse(order["exchange_request_sent"])
        self.assertTrue(order["simulated"])

    def test_partial_fill_preserves_remaining_quantity(self):
        order = self.submit(fill_ratio="0.4")
        self.assertEqual(order["status"], "PARTIALLY_FILLED")
        self.assertEqual(order["executed_quantity"], "0.004")
        self.assertEqual(order["remaining_quantity"], "0.006")

    def test_idempotent_retry_returns_same_order(self):
        first = self.submit()
        second = self.submit()
        self.assertEqual(first["order_id"], second["order_id"])

    def test_concurrent_duplicate_submissions_create_one_order(self):
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=8) as pool:
            orders = list(pool.map(lambda _: self.submit(), range(24)))
        self.assertEqual(len({order["order_id"] for order in orders}), 1)
        self.assertEqual(len(self.engine._orders), 1)

    def test_same_id_with_different_order_is_rejected(self):
        self.submit()
        with self.assertRaises(IdempotencyConflict):
            self.engine.submit("test-001", "ETHUSDT", "BUY", "0.01", "3000", FILTERS)

    def test_partial_order_can_be_canceled_without_losing_fills(self):
        order = self.submit(fill_ratio="0.4")
        canceled = self.engine.cancel(order["order_id"])
        self.assertEqual(canceled["status"], "CANCELED")
        self.assertEqual(canceled["executed_quantity"], "0.004")
        self.assertEqual(canceled["remaining_quantity"], "0.006")

    def test_filled_order_cannot_be_canceled(self):
        order = self.submit()
        with self.assertRaises(OrderValidationError):
            self.engine.cancel(order["order_id"])

    def test_unknown_order_cannot_be_canceled(self):
        with self.assertRaises(OrderValidationError):
            self.engine.cancel("not-an-order")

    def test_multiple_fills_update_weighted_average_and_are_idempotent(self):
        order = self.submit(fill_ratio="0")
        first = self.engine.apply_fill(order["order_id"], "fill-1", "0.004", "64000")
        self.assertEqual(first["status"], "PARTIALLY_FILLED")
        self.assertEqual(first["remaining_quantity"], "0.006")
        second = self.engine.apply_fill(order["order_id"], "fill-2", "0.006", "66000")
        self.assertEqual(second["status"], "FILLED")
        self.assertEqual(Decimal(second["executed_quantity"]), Decimal("0.01"))
        self.assertEqual(Decimal(second["average_fill_price"]), Decimal("65200"))
        retried = self.engine.apply_fill(order["order_id"], "fill-2", "0.006", "66000")
        self.assertEqual(len(retried["fills"]), 2)
        with self.assertRaises(IdempotencyConflict):
            self.engine.apply_fill(order["order_id"], "fill-2", "0.005", "66000")

    def test_persistence_restores_orders_and_idempotency(self):
        saved = {}
        first_engine = SimulatedOrderEngine()
        first_engine.configure_persistence(lambda: saved, lambda state: saved.update(state))
        order = first_engine.submit("persist-1", "BTCUSDT", "BUY", "0.01", "65000", FILTERS, "0")
        restarted = SimulatedOrderEngine()
        restarted.configure_persistence(lambda: saved, lambda state: saved.update(state))
        restored = restarted.get(order["order_id"])
        self.assertEqual(restored["client_order_id"], "persist-1")
        retry = restarted.submit("persist-1", "BTCUSDT", "BUY", "0.01", "65000", FILTERS, "1")
        self.assertEqual(retry["order_id"], order["order_id"])

    def test_fill_quantity_and_price_must_match_symbol_steps(self):
        order = self.submit(fill_ratio="0")
        with self.assertRaisesRegex(OrderValidationError, "stepSize"):
            self.engine.apply_fill(order["order_id"], "bad-qty", "0.0045", "64000")
        with self.assertRaisesRegex(OrderValidationError, "tickSize"):
            self.engine.apply_fill(order["order_id"], "bad-price", "0.004", "64000.001")
        unchanged = self.engine.get(order["order_id"])
        self.assertEqual(Decimal(unchanged["executed_quantity"]), Decimal("0"))

    def test_failed_persistence_rolls_back_submit_fill_and_cancel(self):
        saved = {}
        engine = SimulatedOrderEngine()
        engine.configure_persistence(lambda: saved, lambda state: saved.update(state))
        engine._save_state = lambda state: (_ for _ in ()).throw(RuntimeError("storage unavailable"))
        with self.assertRaisesRegex(RuntimeError, "storage unavailable"):
            engine.submit("storage-fail", "BTCUSDT", "BUY", "0.01", "65000", FILTERS, "0")
        self.assertEqual(engine._orders, {})
        self.assertEqual(engine._idempotency, {})

        engine._save_state = lambda state: saved.update(state)
        order = engine.submit("storage-ok", "BTCUSDT", "BUY", "0.01", "65000", FILTERS, "0")
        engine._save_state = lambda state: (_ for _ in ()).throw(RuntimeError("storage unavailable"))
        with self.assertRaisesRegex(RuntimeError, "storage unavailable"):
            engine.apply_fill(order["order_id"], "fill-storage-fail", "0.004", "64000")
        self.assertEqual(Decimal(engine.get(order["order_id"])["executed_quantity"]), Decimal("0"))
        with self.assertRaisesRegex(RuntimeError, "storage unavailable"):
            engine.cancel(order["order_id"])
        self.assertEqual(engine.get(order["order_id"])["status"], "NEW")

    def test_corrupt_persisted_ledger_is_rejected(self):
        bad_state = {
            "orders": {"order-1": {"order_id": "order-1", "status": "FILLED"}},
            "idempotency": {"client-1": "order-1"},
        }
        with self.assertRaises(OrderValidationError):
            SimulatedOrderEngine().configure_persistence(lambda: bad_state, lambda state: None)

    def test_reconciliation_reports_missing_unexpected_and_changed_fills(self):
        order = self.submit(fill_ratio="0.4")
        report = self.engine.reconcile_fills(order["order_id"], order["fills"])
        self.assertTrue(report["matched"])
        mismatch = self.engine.reconcile_fills(order["order_id"], [
            {"fill_id": "external-only", "quantity": "0.004", "price": "65000"}
        ])
        self.assertFalse(mismatch["matched"])
        self.assertIn("initial:test-001", mismatch["missing_fill_ids"])
        self.assertIn("external-only", mismatch["unexpected_fill_ids"])


if __name__ == "__main__":
    unittest.main()
