import os
import time
import unittest
from unittest.mock import Mock, patch

os.environ.setdefault("TR_DATA_SERVICE_TOKEN", "ci-tr-data-token")
import tr_data_service as service


class IsolatedTrDataServiceTests(unittest.TestCase):
    def setUp(self):
        service._cache.clear()
        service._cooldown_until = 0
        service._last_call = 0
        service._last_result.update({"at": None, "symbol": None, "count": 0,
                                     "source": None, "error": None})

    def _rows(self, count=65):
        now_ms = int(time.time() * 1000)
        current_open = (now_ms // 900000) * 900000
        rows = []
        for i in range(count):
            opened = current_open - (count - i) * 900000
            rows.append([opened, "100", "105", "99", "103", "250",
                         opened + 900000 - 1, "25000", 10, "100", "10000", "0"])
        return rows

    def test_valid_closed_tr_candles_are_returned_oldest_first(self):
        response = Mock(status_code=200)
        response.json.return_value = {"code": 0, "data": self._rows()}
        response.raise_for_status.return_value = None
        with patch.object(service.requests, "get", return_value=response):
            rows, cached = service.fetch_klines("BTCTRY", "15m", 65)
        self.assertEqual(len(rows), 65)
        self.assertFalse(cached)
        self.assertLess(rows[0][0], rows[-1][0])

    def test_raw_six_field_binance_rows_are_accepted_for_five_minute_data(self):
        now_ms = int(time.time() * 1000)
        current_open = (now_ms // 300000) * 300000
        rows = [
            [current_open - (65 - i) * 300000, "1", "2", "0.5", "1.5", "10"]
            for i in range(65)
        ]
        response = Mock(status_code=200)
        response.json.return_value = rows
        response.raise_for_status.return_value = None
        with patch.object(service.requests, "get", return_value=response):
            result, cached = service.fetch_klines("BTCTRY", "5m", 65)
        self.assertFalse(cached)
        self.assertEqual(len(result), 65)
        self.assertEqual(result[-1][6], result[-1][0] + 300000 - 1)

    def test_root_health_probe_returns_success(self):
        result = service.app.test_client().get("/")
        self.assertEqual(result.status_code, 200)
        self.assertTrue(result.get_json()["ok"])

    def test_418_sets_retry_after_cooldown(self):
        response = Mock(status_code=418)
        response.headers = {"Retry-After": "600"}
        with patch.object(service.requests, "get", return_value=response):
            with self.assertRaisesRegex(RuntimeError, "HTTP 418"):
                service.fetch_klines("BTCTRY", "15m", 65)
        self.assertGreater(service._cooldown_until, time.monotonic() + 590)

    def test_endpoint_requires_bearer_token(self):
        response = service.app.test_client().get("/v1/klines?symbol=BTCTRY&interval=15m&limit=65")
        self.assertEqual(response.status_code, 401)

    def test_endpoint_returns_only_validated_native_tr_candles(self):
        response = Mock(status_code=200)
        response.json.return_value = {"code": 0, "data": self._rows()}
        response.raise_for_status.return_value = None
        with patch.object(service.requests, "get", return_value=response):
            result = service.app.test_client().get(
                "/v1/klines?symbol=BTCTRY&interval=15m&limit=65",
                headers={"Authorization": "Bearer ci-tr-data-token"},
            )
        self.assertEqual(result.status_code, 200)
        payload = result.get_json()
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["count"], 65)
        self.assertEqual(payload["source"], "Binance TR native market data")


    def test_upstream_5xx_error_body_is_recorded(self):
        response = Mock(status_code=502, text="upstream maintenance")
        response.raise_for_status.side_effect = __import__("requests").HTTPError("502")
        with patch.object(service.requests, "get", return_value=response):
            with self.assertRaisesRegex(RuntimeError, "upstream HTTP 502"):
                service.fetch_klines("BTCTRY", "15m", 65)
        self.assertIn("upstream maintenance", service._last_result["error"])
        self.assertEqual(service._last_result["upstream_status"], 502)

    def test_endpoint_returns_upstream_status_and_diagnostics(self):
        response = Mock(status_code=418)
        response.headers = {"Retry-After": "90"}
        with patch.object(service.requests, "get", return_value=response):
            result = service.app.test_client().get(
                "/v1/klines?symbol=BTCTRY&interval=15m&limit=65",
                headers={"Authorization": "Bearer ci-tr-data-token"},
            )
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.get_json()["upstream_status"], 418)
        self.assertIn("418", result.get_json()["error"])
        self.assertGreaterEqual(int(result.headers["Retry-After"]), 89)


if __name__ == "__main__":
    unittest.main()
