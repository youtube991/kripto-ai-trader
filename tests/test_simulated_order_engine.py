import unittest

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


if __name__ == "__main__":
    unittest.main()
