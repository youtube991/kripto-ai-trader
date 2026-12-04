import os
import tempfile
import unittest
import base64
from unittest.mock import patch, Mock

os.environ.pop("DATABASE_URL", None)
os.environ.setdefault("DASHBOARD_PASSWORD", "ci-test-password")
os.environ.setdefault("APP_SECRET", "ci-test-secret")
os.environ["DB_PATH"] = os.path.join(tempfile.gettempdir(), "kripto-ai-trader-ci-test.db")

import app as trader


class AppSmokeTests(unittest.TestCase):
    def test_health_checks_database(self):
        response = trader.app.test_client().get("/health")
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["ok"])
        self.assertEqual(response.get_json()["database"], "ok")
        self.assertFalse(response.get_json()["live_orders_enabled"])

    def test_dashboard_requires_authentication(self):
        response = trader.app.test_client().get("/")
        self.assertEqual(response.status_code, 401)

    def test_live_account_endpoint_fails_closed_without_keys(self):
        trader.API_KEY = ""
        trader.API_SECRET = ""
        response = trader.app.test_client().get(
            "/api/binance/account",
            headers={"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()},
        )
        self.assertEqual(response.status_code, 409)

    def test_binance_tr_account_endpoint_fails_closed_without_keys(self):
        trader.BINANCE_TR_API_KEY = ""
        trader.BINANCE_TR_API_SECRET = ""
        response = trader.app.test_client().get(
            "/api/binance-tr/account",
            headers={"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()},
        )
        self.assertEqual(response.status_code, 409)

    def test_indicators_include_atr(self):
        candles = []
        for i in range(70):
            close = 100 + i * 0.15
            candles.append([i, close - 0.1, close + 0.8, close - 0.7, close, 1000 + i])
        values = trader.indicators(candles)
        self.assertGreater(values["atr"], 0)
        self.assertGreater(values["atr_pct"], 0)
        self.assertIn("rsi", values)

    def test_binance_tr_klines_raw_list_response_is_cached(self):
        trader.tr_klines_cache.clear()
        trader.tr_api_last_call = 0.0
        trader.tr_api_backoff_until = 0.0
        payload = [[1, "1", "2", "0.5", "1.5", "10"]]
        response = Mock(status_code=200)
        response.json.return_value = payload
        with patch.object(trader.requests, "get", return_value=response) as mocked:
            first = trader.get_binance_tr_klines("BTC_TRY", "15m", 120)
            second = trader.get_binance_tr_klines("BTC_TRY", "15m", 120)
        self.assertEqual(first, payload)
        self.assertEqual(second, payload)
        mocked.assert_called_once()

    def test_binance_tr_429_sets_shared_cooldown(self):
        trader.tr_klines_cache.clear()
        trader.tr_api_last_call = 0.0
        trader.tr_api_backoff_until = 0.0
        response = Mock(status_code=429)
        response.headers = {"Retry-After": "75"}
        response.raise_for_status.side_effect = trader.requests.HTTPError("429")
        with patch.object(trader.requests, "get", return_value=response):
            with self.assertRaises(trader.requests.HTTPError):
                trader.get_binance_tr_klines("ETH_TRY", "15m", 120)
        self.assertGreaterEqual(trader.tr_api_backoff_until - __import__("time").monotonic(), 74)


if __name__ == "__main__":
    unittest.main()
