import os
import unittest
from unittest.mock import Mock, patch

os.environ["GLOBAL_DATA_SERVICE_TOKEN"] = "ci-global-token"
import global_data_service as gateway


class GlobalDataGatewayTests(unittest.TestCase):
    def setUp(self):
        gateway._cache.clear()
        gateway._last_call = 0.0
        gateway._cooldown_until = 0.0
        gateway._last_result.update({"at": None, "endpoint": None, "symbol": None,
                                     "count": 0, "source": None, "error": None,
                                     "upstream_status": None})
        gateway._tr_cache.clear()
        gateway._tr_last_call = 0.0
        gateway._tr_cooldown_until = 0.0
        gateway._tr_last_result.update({"at": None, "symbol": None, "count": 0,
                                        "source": None, "error": None, "upstream_status": None})

    def headers(self):
        return {"Authorization": "Bearer ci-global-token"}

    def test_health_and_root(self):
        client = gateway.app.test_client()
        self.assertEqual(client.get("/").status_code, 200)
        self.assertTrue(client.get("/health").get_json()["ok"])

    def test_tickers_map_only_fresh_usdt_spot_pairs(self):
        now = int(__import__("time").time() * 1000)
        response = Mock(status_code=200)
        response.json.return_value = {"code": "0", "data": [
            {"instId": "BTC-USDT", "last": "65000", "volCcy24h": "1000000", "ts": str(now)},
            {"instId": "ETH-USDT", "last": "3000", "volCcy24h": "500000", "ts": str(now)},
            {"instId": "BTC-USDC", "last": "65000", "volCcy24h": "1000000", "ts": str(now)},
            {"instId": "OLD-USDT", "last": "1", "volCcy24h": "20", "ts": "1"}
        ]}
        with patch.object(gateway.requests, "get", return_value=response):
            result = gateway.app.test_client().get("/v1/tickers", headers=self.headers())
        self.assertEqual(result.status_code, 200)
        rows = result.get_json()["tickers"]
        self.assertEqual([x["symbol"] for x in rows], ["BTCUSDT", "ETHUSDT"])

    def test_candles_return_sorted_completed_canonical_rows(self):
        now = int(__import__("time").time() * 1000)
        current_open = (now // 900000) * 900000
        response = Mock(status_code=200)
        response.json.return_value = {"code": "0", "data": [
            [str(current_open-900000), "10", "12", "9", "11", "100", "100", "1100", "1"],
            [str(current_open-1800000), "9", "11", "8", "10", "90", "90", "900", "1"],
            [str(current_open), "11", "13", "10", "12", "120", "120", "1440", "0"]
        ]}
        with patch.object(gateway.requests, "get", return_value=response):
            result = gateway.app.test_client().get(
                "/v1/klines?symbol=BTCUSDT&interval=15m&limit=60", headers=self.headers())
        self.assertEqual(result.status_code, 200)
        candles = result.get_json()["candles"]
        self.assertEqual(len(candles), 2)
        self.assertLess(candles[0][0], candles[1][0])
        self.assertLess(candles[-1][6], now)

    def test_tr_raw_six_field_candles_are_served_from_oregon_gateway(self):
        now = int(__import__("time").time() * 1000)
        current_open = (now // 300000) * 300000
        rows = [[current_open-(60-i)*300000, "1", "2", "0.5", "1.5", "10"]
                for i in range(60)]
        response = Mock(status_code=200)
        response.json.return_value = rows
        with patch.object(gateway.requests, "get", return_value=response):
            result = gateway.app.test_client().get(
                "/v1/tr-klines?symbol=BTCTRY&interval=5m&limit=60", headers=self.headers())
        self.assertEqual(result.status_code, 200)
        candles = result.get_json()["candles"]
        self.assertEqual(len(candles), 60)
        self.assertEqual(candles[-1][6], candles[-1][0] + 300000 - 1)
        self.assertIn("Binance TR", result.get_json()["source"])

    def test_tr_418_sets_separate_retry_after_and_status(self):
        response = Mock(status_code=418)
        response.headers = {"Retry-After": "90"}
        with patch.object(gateway.requests, "get", return_value=response):
            result = gateway.app.test_client().get(
                "/v1/tr-klines?symbol=BTCTRY&interval=15m&limit=60", headers=self.headers())
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.get_json()["upstream_status"], 418)
        self.assertGreaterEqual(int(result.headers["Retry-After"]), 89)
        self.assertGreaterEqual(gateway._tr_cooldown_until - __import__("time").monotonic(), 89)

    def test_tr_418_without_retry_header_uses_long_cooldown(self):
        response = Mock(status_code=418)
        response.headers = {}
        with patch.object(gateway.requests, "get", return_value=response):
            result = gateway.app.test_client().get(
                "/v1/tr-klines?symbol=BTCTRY&interval=15m&limit=60", headers=self.headers())
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.get_json()["upstream_status"], 418)
        self.assertGreaterEqual(int(result.headers["Retry-After"]), 899)

    def test_okx_429_sets_retry_after_and_exposes_status(self):
        response = Mock(status_code=429)
        response.headers = {"Retry-After": "75"}
        with patch.object(gateway.requests, "get", return_value=response):
            result = gateway.app.test_client().get("/v1/tickers", headers=self.headers())
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.get_json()["upstream_status"], 429)
        self.assertGreaterEqual(int(result.headers["Retry-After"]), 74)
        self.assertGreaterEqual(gateway._cooldown_until - __import__("time").monotonic(), 74)



    def test_btcturk_reference_endpoint_normalizes_completed_15m_candles(self):
        gateway._btcturk_cache.clear()
        gateway._btcturk_last_call = 0.0
        now_ms = int(__import__("time").time() * 1000)
        current_open = (now_ms // 900000) * 900000
        timestamps = [(current_open // 1000) - (60-i)*900 for i in range(60)]
        payload = {
            "s": "ok", "t": timestamps,
            "o": [100] * 60, "h": [102] * 60, "l": [99] * 60,
            "c": [101] * 60, "v": [10] * 60,
        }
        response = Mock(status_code=200)
        response.json.return_value = payload
        with patch.object(gateway.requests, "get", return_value=response) as mocked:
            result = gateway.app.test_client().get(
                "/v1/btcturk-reference-klines?symbol=BTCTRY&interval=15m&limit=60",
                headers=self.headers())
        self.assertEqual(result.status_code, 200)
        body = result.get_json()
        self.assertTrue(body["reference_only"])
        self.assertEqual(body["venue"], "BtcTurk")
        self.assertEqual(body["count"], 60)
        self.assertEqual(body["candles"][-1][4], "101.0")
        self.assertEqual(body["candles"][-1][6], body["candles"][-1][0] + 899999)
        mocked.assert_called_once()

    def test_btcturk_reference_endpoint_rejects_non_15m_and_bad_symbols(self):
        client = gateway.app.test_client()
        bad_symbol = client.get(
            "/v1/btcturk-reference-klines?symbol=STRY&interval=15m&limit=60",
            headers=self.headers())
        bad_interval = client.get(
            "/v1/btcturk-reference-klines?symbol=BTCTRY&interval=5m&limit=60",
            headers=self.headers())
        self.assertEqual(bad_symbol.status_code, 400)
        self.assertEqual(bad_interval.status_code, 400)



    def test_tr_collector_accepts_short_valid_symbol_stry(self):
        response = Mock(status_code=451)
        response.headers = {}
        response.text = "region restricted"
        response.raise_for_status.side_effect = gateway.requests.HTTPError("451")
        with patch.object(gateway.requests, "get", return_value=response):
            result = gateway.app.test_client().get(
                "/v1/tr-klines?symbol=STRY&interval=15m&limit=60",
                headers=self.headers())
        self.assertEqual(result.status_code, 503)
        self.assertNotEqual(result.status_code, 400)
        self.assertEqual(result.get_json()["upstream_status"], 451)

if __name__ == "__main__":
    unittest.main()
