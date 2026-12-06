"""Flask integration tests for the simulation-only order API."""
import base64
import json
import unittest
from unittest.mock import patch

import app as trader
from simulated_order_engine import SimulatedOrderEngine


FILTERS = {
    "minQty": "0.001",
    "maxQty": "100",
    "stepSize": "0.001",
    "tickSize": "0.01",
    "minNotional": "5",
}


class SimulatedOrderRouteTests(unittest.TestCase):
    def setUp(self):
        self.client = trader.app.test_client()
        self.auth = {
            "Authorization": "Basic "
            + base64.b64encode(b"user:ci-test-password").decode()
        }
        self.csrf = "integration-test-csrf"
        self.engine_patch = patch.object(
            trader.simulated_order_engine, "engine", SimulatedOrderEngine()
        )
        self.engine_patch.start()
        self.addCleanup(self.engine_patch.stop)
        with self.client.session_transaction() as session:
            session["_csrf_token"] = self.csrf

    def post_form(self, path, **values):
        values.setdefault("csrf_token", self.csrf)
        return self.client.post(path, data=values, headers=self.auth)

    def valid_order(self, **overrides):
        values = {
            "client_order_id": "route-test-001",
            "symbol": "BTCUSDT",
            "side": "BUY",
            "quantity": "0.01",
            "price": "65000",
            "filters": json.dumps(FILTERS),
            "fill_ratio": "1",
        }
        values.update(overrides)
        return values

    def test_create_get_and_cancel_simulated_order(self):
        created = self.post_form(
            "/api/test-orders/simulate", **self.valid_order(fill_ratio="0.4")
        )
        self.assertEqual(created.status_code, 200)
        payload = created.get_json()
        self.assertTrue(payload["ok"])
        self.assertTrue(payload["order"]["simulated"])
        self.assertFalse(payload["order"]["exchange_request_sent"])
        self.assertEqual(payload["order"]["status"], "PARTIALLY_FILLED")
        self.assertEqual(payload["order"]["executed_quantity"], "0.004")
        self.assertEqual(payload["order"]["remaining_quantity"], "0.006")

        order_id = payload["order"]["order_id"]
        fetched = self.client.get(
            f"/api/test-orders/{order_id}", headers=self.auth
        )
        self.assertEqual(fetched.status_code, 200)
        self.assertEqual(fetched.get_json()["order"]["order_id"], order_id)

        canceled = self.post_form(f"/api/test-orders/{order_id}/cancel")
        self.assertEqual(canceled.status_code, 200)
        self.assertEqual(canceled.get_json()["order"]["status"], "CANCELED")
        self.assertEqual(
            canceled.get_json()["order"]["executed_quantity"], "0.004"
        )

    def test_duplicate_client_id_returns_same_simulated_order(self):
        first = self.post_form(
            "/api/test-orders/simulate", **self.valid_order()
        ).get_json()
        second = self.post_form(
            "/api/test-orders/simulate", **self.valid_order()
        ).get_json()
        self.assertEqual(first["order"]["order_id"], second["order"]["order_id"])

    def test_reused_client_id_with_different_payload_returns_conflict(self):
        self.post_form("/api/test-orders/simulate", **self.valid_order())
        changed = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(quantity="0.02"),
        )
        self.assertEqual(changed.status_code, 409)
        self.assertFalse(changed.get_json()["ok"])

    def test_invalid_filter_json_returns_bad_request(self):
        response = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(filters="{not-json"),
        )
        self.assertEqual(response.status_code, 400)

    def test_invalid_filter_shape_and_fill_ratio_return_bad_request(self):
        bad_filters = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(filters=json.dumps(["not", "an", "object"])),
        )
        self.assertEqual(bad_filters.status_code, 400)

        bad_ratio = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(fill_ratio="1.5"),
        )
        self.assertEqual(bad_ratio.status_code, 400)

    def test_missing_required_fields_return_bad_request(self):
        response = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(client_order_id=""),
        )
        self.assertEqual(response.status_code, 400)

    def test_unknown_order_get_and_cancel_return_not_found(self):
        fetched = self.client.get(
            "/api/test-orders/not-found", headers=self.auth
        )
        self.assertEqual(fetched.status_code, 404)

        canceled = self.post_form("/api/test-orders/not-found/cancel")
        self.assertEqual(canceled.status_code, 409)

    def test_post_without_csrf_token_is_rejected(self):
        response = self.client.post(
            "/api/test-orders/simulate",
            data=self.valid_order(),
            headers=self.auth,
        )
        self.assertEqual(response.status_code, 400)

    def test_order_routes_require_dashboard_authentication(self):
        response = self.client.get("/api/test-orders/not-found")
        self.assertEqual(response.status_code, 401)

        unauthenticated_post = self.client.post(
            "/api/test-orders/simulate",
            data=self.valid_order(csrf_token=self.csrf),
        )
        self.assertEqual(unauthenticated_post.status_code, 401)



    def test_zero_step_or_tick_size_returns_bad_request(self):
        zero_step = dict(FILTERS, stepSize="0")
        response = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(filters=json.dumps(zero_step)),
        )
        self.assertEqual(response.status_code, 400)

        zero_tick = dict(FILTERS, tickSize="0")
        response = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(client_order_id="route-test-zero-tick",
                               filters=json.dumps(zero_tick)),
        )
        self.assertEqual(response.status_code, 400)

    def test_maximum_quantity_and_non_finite_values_are_rejected(self):
        too_large = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(quantity="100.001"),
        )
        self.assertEqual(too_large.status_code, 400)

        not_a_number = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(client_order_id="route-test-nan", price="NaN"),
        )
        self.assertEqual(not_a_number.status_code, 400)

    def test_sell_price_rounds_up_at_api_boundary(self):
        response = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(client_order_id="route-test-sell",
                               side="SELL", price="65000.011"),
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["order"]["price"], "65000.02")

    def test_multiple_fill_endpoint_and_reconciliation(self):
        created = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(fill_ratio="0"),
        ).get_json()["order"]
        order_id = created["order_id"]
        first = self.post_form(
            f"/api/test-orders/{order_id}/fills",
            fill_id="api-fill-1", quantity="0.004", price="64000",
        )
        self.assertEqual(first.status_code, 200)
        second = self.post_form(
            f"/api/test-orders/{order_id}/fills",
            fill_id="api-fill-2", quantity="0.006", price="66000",
        )
        self.assertEqual(second.status_code, 200)
        self.assertEqual(second.get_json()["order"]["status"], "FILLED")
        fills = second.get_json()["order"]["fills"]
        matched = self.post_form(
            f"/api/test-orders/{order_id}/reconcile",
            fills=json.dumps(fills),
        )
        self.assertTrue(matched.get_json()["reconciliation"]["matched"])
        mismatch = self.post_form(
            f"/api/test-orders/{order_id}/reconcile",
            fills=json.dumps([{"fill_id":"unknown","quantity":"0.01","price":"65000"}]),
        )
        self.assertFalse(mismatch.get_json()["reconciliation"]["matched"])

    def test_filled_and_already_canceled_orders_cannot_be_canceled_again(self):
        filled = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(client_order_id="route-test-filled"),
        ).get_json()["order"]
        filled_cancel = self.post_form(
            f"/api/test-orders/{filled['order_id']}/cancel"
        )
        self.assertEqual(filled_cancel.status_code, 409)

        partial = self.post_form(
            "/api/test-orders/simulate",
            **self.valid_order(client_order_id="route-test-partial", fill_ratio="0.4"),
        ).get_json()["order"]
        first_cancel = self.post_form(
            f"/api/test-orders/{partial['order_id']}/cancel"
        )
        second_cancel = self.post_form(
            f"/api/test-orders/{partial['order_id']}/cancel"
        )
        self.assertEqual(first_cancel.status_code, 200)
        self.assertEqual(second_cancel.status_code, 409)


if __name__ == "__main__":
    unittest.main()
