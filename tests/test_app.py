import os
import tempfile
import unittest
import base64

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


if __name__ == "__main__":
    unittest.main()
