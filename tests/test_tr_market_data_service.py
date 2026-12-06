import os
import unittest
from unittest.mock import Mock, patch

os.environ.setdefault("TR_SECONDARY_DATA_SERVICE_TOKEN", "test-token")
import tr_market_data_service as gateway


class BinanceTRSecondaryGatewayTests(unittest.TestCase):
    def setUp(self):
        gateway._cache.clear()
        gateway._last_call = 0.0
        gateway._cooldown_until = 0.0
        gateway._last_result.update({
            "at": None, "symbol": None, "interval": None, "count": 0,
            "source": None, "error": None, "upstream_status": None,
        })
        self.client = gateway.app.test_client()
        self.headers = {"Authorization": "Bearer test-token"}

    def _rows(self, count=3, interval="1m"):
        now_ms = int(__import__("time").time() * 1000)
        step = gateway.INTERVAL_MS[interval]
        current_open = (now_ms // step) * step
        return [
            [current_open - (count - i) * step, "10", "12", "9", "11", "100",
             current_open - (count - i) * step + step - 1]
            for i in range(count)
        ]

    def test_short_valid_symbol_stry_is_accepted(self):
        response = Mock(status_code=200)
        response.headers = {}
        response.json.return_value = self._rows()
        response.raise_for_status.return_value = None
        with patch.object(gateway.requests, "get", return_value=response) as get:
            result = self.client.get(
                "/v1/tr-klines?symbol=STRY&interval=1m&limit=3",
                headers=self.headers,
            )
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.get_json()["symbol"], "STRY")
        self.assertEqual(result.get_json()["count"], 3)
        get.assert_called_once()

    def test_unauthorized_request_is_rejected(self):
        response = self.client.get("/v1/tr-klines?symbol=BTCTRY")
        self.assertEqual(response.status_code, 401)

    def test_invalid_symbol_and_interval_are_rejected(self):
        response = self.client.get(
            "/v1/tr-klines?symbol=BTC-TRY&interval=2m&limit=60",
            headers=self.headers,
        )
        self.assertEqual(response.status_code, 400)

    def test_418_sets_retry_after_cooldown(self):
        response = Mock(status_code=418)
        response.headers = {"Retry-After": "75"}
        response.text = "banned"
        with patch.object(gateway.requests, "get", return_value=response), \
             patch.object(gateway.time, "sleep"):
            result = self.client.get(
                "/v1/tr-klines?symbol=BTCTRY&interval=1m&limit=3",
                headers=self.headers,
            )
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.get_json()["upstream_status"], 418)
        self.assertGreaterEqual(result.get_json()["cooldown_seconds"], 74)

    def test_451_is_reported_without_retrying_or_changing_sources(self):
        response = Mock(status_code=451)
        response.headers = {}
        with patch.object(gateway.requests, "get", return_value=response):
            result = self.client.get(
                "/v1/tr-klines?symbol=BTCTRY&interval=1m&limit=3",
                headers=self.headers,
            )
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.get_json()["upstream_status"], 451)
        self.assertIn("not eligible", result.get_json()["error"])

    def test_successful_result_is_cached(self):
        response = Mock(status_code=200)
        response.headers = {}
        response.json.return_value = self._rows()
        response.raise_for_status.return_value = None
        with patch.object(gateway.requests, "get", return_value=response) as get:
            first = self.client.get(
                "/v1/tr-klines?symbol=BTCTRY&interval=1m&limit=3",
                headers=self.headers,
            )
            second = self.client.get(
                "/v1/tr-klines?symbol=BTCTRY&interval=1m&limit=3",
                headers=self.headers,
            )
        self.assertEqual(first.status_code, 200)
        self.assertEqual(second.status_code, 200)
        self.assertTrue(second.get_json()["cached"])
        get.assert_called_once()


if __name__ == "__main__":
    unittest.main()
