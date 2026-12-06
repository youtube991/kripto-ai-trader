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

    def test_binance_global_account_accepts_only_explicit_read_only_permissions(self):
        account = Mock()
        account.fetch_balance.return_value = {
            "info": {"canTrade": False, "canWithdraw": False},
            "USDT": {"free": "12.5", "used": "1.5", "total": "14"},
        }
        headers = {"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()}
        with patch.object(trader, "API_KEY", "test-key"), patch.object(trader, "API_SECRET", "test-secret"), \
             patch.object(trader, "exchange", return_value=account), \
             patch.object(trader, "_fetch_binance_api_key_restrictions", return_value={"enableReading": True, "enableWithdrawals": False, "enableInternalTransfer": False, "enableMargin": False, "enableFutures": False, "enableVanillaOptions": False, "enableSpotAndMarginTrading": False, "enablePortfolioMarginTrading": False, "permitsUniversalTransfer": False, "enableFixApiTrade": False, "ipRestrict": True}):
            response = trader.app.test_client().get("/api/binance/account", headers=headers)
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertTrue(payload["permissions_safe"])
        self.assertTrue(payload["permissions"]["read_enabled"])
        self.assertFalse(payload["permissions"]["withdrawals_enabled"])
        self.assertFalse(payload["permissions"]["spot_trading_enabled"])
        self.assertTrue(payload["permissions"]["ip_restricted"])
        self.assertEqual(payload["usdt_total"], 14.0)
        self.assertFalse(payload["live_orders_enabled"])

    def test_binance_global_account_rejects_trade_or_withdraw_permission(self):
        account = Mock()
        account.fetch_balance.return_value = {
            "info": {"canTrade": False, "canWithdraw": True},
            "USDT": {"free": "12.5", "used": "0", "total": "12.5"},
        }
        headers = {"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()}
        with patch.object(trader, "API_KEY", "test-key"), patch.object(trader, "API_SECRET", "test-secret"), \
             patch.object(trader, "exchange", return_value=account), \
             patch.object(trader, "_fetch_binance_api_key_restrictions", return_value={"enableReading": True, "enableWithdrawals": True, "enableInternalTransfer": False, "enableMargin": False, "enableFutures": False, "enableVanillaOptions": False, "enableSpotAndMarginTrading": False, "enablePortfolioMarginTrading": False, "permitsUniversalTransfer": False, "enableFixApiTrade": False, "ipRestrict": True}):
            response = trader.app.test_client().get("/api/binance/account", headers=headers)
        self.assertEqual(response.status_code, 403)
        self.assertFalse(response.get_json()["permissions_safe"])

    def test_binance_tr_account_returns_balances_without_claiming_key_scope_verification(self):
        response_mock = Mock(status_code=200)
        response_mock.json.return_value = {
            "code": 0,
            "data": {
                "canTrade": 0, "canWithdraw": 0,
                "accountAssets": [
                    {"asset": "USDT", "free": "3", "locked": "1"},
                    {"asset": "TRY", "free": "500", "locked": "25"},
                ],
            },
        }
        headers = {"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()}
        with patch.object(trader, "BINANCE_TR_API_KEY", "test-tr-key"), \
             patch.object(trader, "BINANCE_TR_API_SECRET", "test-tr-secret"), \
             patch.object(trader.requests, "get", return_value=response_mock) as mocked:
            response = trader.app.test_client().get("/api/binance-tr/account", headers=headers)
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertIsNone(payload["permissions_safe"])
        self.assertFalse(payload["permissions_verified"])
        self.assertEqual(payload["account_can_trade"], 0)
        self.assertEqual(payload["account_can_withdraw"], 0)
        self.assertEqual(payload["usdt_total"], 4.0)
        self.assertEqual(payload["try_total"], 525.0)
        self.assertFalse(payload["live_orders_enabled"])
        self.assertEqual(mocked.call_args.kwargs["headers"]["X-MBX-APIKEY"], "test-tr-key")

    def test_binance_tr_account_capability_flags_are_not_misreported_as_api_key_scopes(self):
        response_mock = Mock(status_code=200)
        response_mock.json.return_value = {
            "code": 0, "data": {"canTrade": 1, "canWithdraw": 0, "accountAssets": []}
        }
        headers = {"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()}
        with patch.object(trader, "BINANCE_TR_API_KEY", "test-tr-key"), \
             patch.object(trader, "BINANCE_TR_API_SECRET", "test-tr-secret"), \
             patch.object(trader.requests, "get", return_value=response_mock):
            response = trader.app.test_client().get("/api/binance-tr/account", headers=headers)
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertIsNone(payload["permissions_safe"])
        self.assertEqual(payload["account_can_trade"], 1)
        self.assertEqual(payload["account_can_withdraw"], 0)

    def test_indicators_include_atr(self):
        candles = []
        for i in range(70):
            close = 100 + i * 0.15
            candles.append([i, close - 0.1, close + 0.8, close - 0.7, close, 1000 + i])
        values = trader.indicators(candles)
        self.assertGreater(values["atr"], 0)
        self.assertGreater(values["atr_pct"], 0)
        self.assertIn("rsi", values)

    def test_binance_tr_websocket_kline_parser_updates_and_closes_candles(self):
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_total_messages = 0
        open_msg = {
            "stream":"btctry@kline_15m",
            "data":{"e":"kline","E":int(__import__("time").time() * 1000),"s":"BTCTRY",
                    "k":{"t":int(__import__("time").time() * 1000),"s":"BTCTRY","i":"15m",
                         "o":"100","h":"105","l":"99","c":"103","v":"250","x":False}}
        }
        self.assertEqual(trader.update_tr_websocket_klines(open_msg), 1)
        cached = trader.tr_ws_klines[("BTCTRY","15m")]
        self.assertEqual(len(cached), 1)
        self.assertFalse(cached[0]["closed"])
        close_msg = dict(open_msg)
        close_msg["data"] = dict(open_msg["data"])
        close_msg["data"]["k"] = dict(open_msg["data"]["k"], c="104", x=True)
        self.assertEqual(trader.update_tr_websocket_klines(close_msg), 1)
        self.assertEqual(len(trader.tr_ws_klines[("BTCTRY","15m")]), 1)
        self.assertTrue(trader.tr_ws_klines[("BTCTRY","15m")][0]["closed"])
        self.assertEqual(trader.tr_ws_klines[("BTCTRY","15m")][0]["row"][4], "104")

    def test_binance_tr_kline_symbols_are_ranked_by_live_24h_quote_volume(self):
        trader.tr_ws_prices.clear()
        trader.update_tr_websocket_prices([
            {"e":"24hrMiniTicker","E":int(__import__("time").time() * 1000),"s":"AAA_TRY","c":"10","q":"100"},
            {"e":"24hrMiniTicker","E":int(__import__("time").time() * 1000),"s":"BTC_TRY","c":"20","q":"9000"},
            {"e":"24hrMiniTicker","E":int(__import__("time").time() * 1000),"s":"ETH_TRY","c":"30","q":"5000"},
        ])
        markets = [{"symbol":"AAA_TRY"},{"symbol":"BTC_TRY"},{"symbol":"ETH_TRY"}]
        selected = trader.rank_tr_symbols_by_volume(markets, trader.tr_ws_prices, 3)
        self.assertEqual(selected, ["btctry", "ethtry", "aaatry"])
        trader.tr_ws_prices.clear()


    def test_tr_kline_subscription_limit_defaults_to_ten_and_is_bounded(self):
        self.assertEqual(trader.TR_KLINE_SUBSCRIPTION_LIMIT, 10)
        self.assertGreaterEqual(trader.TR_KLINE_SUBSCRIPTION_LIMIT, 3)
        self.assertLessEqual(trader.TR_KLINE_SUBSCRIPTION_LIMIT, 20)

    def test_binance_tr_volume_ranking_ignores_stale_ticker_data(self):
        markets = [{"symbol":"OLD_TRY"},{"symbol":"FRESH_TRY"}]
        snapshot = {
            "OLDTRY": {"quote_volume": 999999, "received_monotonic": 10},
            "FRESHTRY": {"quote_volume": 1000, "received_monotonic": 995},
        }
        selected = trader.rank_tr_symbols_by_volume(
            markets, snapshot, 3, max_age_seconds=90, now_monotonic=1000
        )
        self.assertEqual(selected, ["freshtry"])


    def test_binance_tr_ws_warmup_falls_back_to_direct_rest_and_rejects_short_history(self):
        import time
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = {"BTCTRY"}
        trader.tr_ws_kline_last_message_monotonic = time.monotonic()
        trader.tr_ws_kline_symbol_last_message_monotonic["BTCTRY"] = trader.tr_ws_kline_last_message_monotonic
        trader.tr_klines_cache.clear()
        trader.tr_api_last_call = 0.0
        trader.tr_api_backoff_until = 0.0
        current_open = (int(time.time() * 1000) // 900000) * 900000
        payload = [
            [current_open - (20-i)*900000, "100", "101", "99", "100", "10"]
            for i in range(20)
        ]
        response = Mock(status_code=200)
        response.json.return_value = payload
        with patch.object(trader, "get_tr_collector_klines", return_value=None), \
             patch.object(trader.requests, "get", return_value=response) as mocked:
            with self.assertRaisesRegex(RuntimeError, "20/60"):
                trader.get_binance_tr_klines("BTCTRY","15m",120)
        mocked.assert_called_once()
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = set()
        trader.tr_ws_kline_symbol_last_message_monotonic = {}

    def test_binance_tr_ws_candles_replace_current_bar_and_serve_after_warmup(self):
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = {"BTCTRY"}
        trader.tr_ws_kline_last_message_monotonic = __import__("time").monotonic()
        trader.tr_ws_kline_symbol_last_message_monotonic["BTCTRY"] = trader.tr_ws_kline_last_message_monotonic
        now_ms = int(__import__("time").time() * 1000)
        current_open = (now_ms // 900000) * 900000
        history = []
        for i in range(60):
            history.append({"row":[current_open-(60-i)*900000,"100","101","99","100","10"],"closed":True})
        history.append({"row":[current_open,"100","101","99","100","10"],"closed":False})
        trader.tr_ws_klines[("BTCTRY","15m")] = history
        with patch.object(trader.requests, "get", side_effect=AssertionError("REST must not be called")):
            result = trader.get_binance_tr_klines("BTCTRY","15m",120)
        self.assertEqual(len(result), 61)
        self.assertEqual(result[-1][0], current_open)
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = set()

    def test_recent_persisted_tr_history_is_reused_during_api_cooldown(self):
        import time
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = {"BTCTRY"}
        trader.tr_ws_kline_symbol_last_message_monotonic = {"BTCTRY": time.monotonic()-120}
        trader.tr_api_backoff_until = time.monotonic()+300
        current_open = (int(time.time()*1000)//900000)*900000
        history = [
            {"row":[current_open-(60-i)*900000,"100","101","99","100","10"],"closed":True}
            for i in range(60)
        ]
        trader.tr_ws_klines[("BTCTRY","15m")] = history
        try:
            with patch.object(trader, "get_tr_collector_klines",
                              side_effect=AssertionError("collector must not be needed")), \
                 patch.object(trader.requests, "get",
                              side_effect=AssertionError("rate-limited REST must not be called")):
                result = trader.get_binance_tr_klines("BTCTRY","15m",120)
            self.assertEqual(len(trader.completed_market_klines(result)),60)
            self.assertEqual(trader.market_data_sources["BTCTRY"],
                             "Binance TR (doğrulanmış kayıtlı mum geçmişi)")
        finally:
            trader.tr_ws_klines.clear()
            trader.tr_ws_kline_symbols = set()
            trader.tr_ws_kline_symbol_last_message_monotonic = {}
            trader.tr_api_backoff_until = 0.0

    def test_tr_stale_ws_symbol_uses_direct_rest_fallback(self):
        import time
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = {"BTCTRY", "ETHTRY"}
        trader.tr_ws_kline_symbol_last_message_monotonic = {
            "BTCTRY": time.monotonic()-120, "ETHTRY": time.monotonic()
        }
        trader.tr_klines_cache.clear()
        trader.tr_api_last_call = 0.0
        trader.tr_api_backoff_until = 0.0
        current_open = (int(time.time() * 1000) // 900000) * 900000
        payload = [
            [current_open - (60-i)*900000, "100", "101", "99", "100", "10"]
            for i in range(60)
        ]
        response = Mock(status_code=200)
        response.json.return_value = payload
        with patch.object(trader, "get_tr_collector_klines", return_value=None), \
             patch.object(trader.requests, "get", return_value=response) as mocked:
            result = trader.get_binance_tr_klines("BTCTRY","15m",120)
        mocked.assert_called_once()
        self.assertEqual(len(trader.completed_market_klines(result)), 60)
        self.assertEqual(trader.market_data_sources["BTCTRY"], "Binance TR (direct REST fallback)")
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = set()
        trader.tr_ws_kline_symbol_last_message_monotonic = {}

    def test_binance_tr_klines_raw_list_response_is_cached(self):
        trader.tr_klines_cache.clear()
        trader.tr_api_last_call = 0.0
        trader.tr_api_backoff_until = 0.0
        current_open = (int(__import__("time").time() * 1000) // 900000) * 900000
        # A 15m scanner history must contain at least 60 completed candles.
        payload = [
            [current_open - (60-i)*900000, "1", "2", "0.5", "1.5", "10"]
            for i in range(60)
        ]
        response = Mock(status_code=200)
        response.json.return_value = payload
        with patch.object(trader.requests, "get", return_value=response) as mocked:
            first = trader.get_binance_tr_klines("BTC_TRY", "15m", 120)
            second = trader.get_binance_tr_klines("BTC_TRY", "15m", 120)
        self.assertEqual(first[0][:6], payload[0])
        self.assertTrue(first[0][6])
        self.assertEqual(second, first)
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


    def test_indicator_validation_rejects_malformed_candles(self):
        candles = [[i, 100, 102, 99, 101, 10] for i in range(70)]
        candles[30][2] = 98
        with self.assertRaises(ValueError):
            trader.indicators(candles)

    def test_paper_entry_rejects_wait_consensus(self):
        signal = {"symbol":"BTCUSDT","price":100,"score":95,"crash":False,
                  "decision":"WAIT","indicators":{"atr_pct":1.0}}
        self.assertFalse(trader.open_paper_trade(signal, "global"))

    def test_wilder_rsi_handles_rising_and_flat_markets(self):
        rising = trader.indicators([[i, 100+i, 101+i, 99+i, 100+i, 10] for i in range(70)])
        flat = trader.indicators([[i, 100, 101, 99, 100, 10] for i in range(70)])
        self.assertAlmostEqual(rising["rsi"], 100.0, places=5)
        self.assertAlmostEqual(flat["rsi"], 50.0, places=5)

    def test_global_and_tr_paper_ledgers_are_separate(self):
        for exchange_name, quote in (("global","USDT"),("tr","TRY")):
            trader.set_setting(trader.balance_key(exchange_name, quote), "1000")
        signal_global = {"symbol":"BTCUSDT","price":100,"score":85,"crash":False,
                         "indicators":{"atr_pct":1.0}}
        signal_tr = {"symbol":"BTCTRY","raw_symbol":"BTCTRY","price":100,"score":85,"crash":False,
                     "quote_asset":"TRY","indicators":{"atr_pct":1.0}}
        self.assertTrue(trader.open_paper_trade(signal_global, "global"))
        self.assertTrue(trader.open_paper_trade(signal_tr, "tr"))
        self.assertEqual(len(trader.open_positions("global","USDT")), 1)
        self.assertEqual(len(trader.open_positions("tr","TRY")), 1)
        global_cash = trader.current_balance("global","USDT")
        tr_cash = trader.current_balance("tr","TRY")
        self.assertLess(global_cash, 1000)
        self.assertLess(tr_cash, 1000)
        self.assertTrue(trader.close_trade(trader.open_positions("global","USDT")[0], 105, "test"))
        self.assertGreater(trader.current_balance("global","USDT"), global_cash)
        self.assertEqual(trader.current_balance("tr","TRY"), tr_cash)
        with trader.db() as con:
            con.execute("DELETE FROM trades WHERE symbol IN (?,?)", ("BTCUSDT","BTCTRY"))
        trader.set_setting(trader.balance_key("global","USDT"), "1000")
        trader.set_setting(trader.balance_key("tr","TRY"), "1000")

    def test_stale_global_prices_are_rejected_for_position_management(self):
        original_ts = trader.price_cache.get("ticker_ts", 0)
        original_prices = trader.price_cache.get("ticker_prices", {})
        try:
            trader.price_cache["ticker_ts"] = __import__("time").monotonic() - 90
            trader.price_cache["ticker_prices"] = {"BTCUSDT": 100.0}
            with patch.object(trader, "get_all_spot_prices", return_value={"BTCUSDT": 100.0}), \
                 patch.object(trader, "public_get", side_effect=RuntimeError("Binance unavailable")), \
                 patch.object(trader, "_market_gateway_get", side_effect=RuntimeError("gateway unavailable")), \
                 patch.object(trader, "okx_public_get", side_effect=RuntimeError("OKX unavailable")):
                with self.assertRaises(RuntimeError):
                    trader.current_price("BTCUSDT", "global")
        finally:
            trader.price_cache["ticker_ts"] = original_ts
            trader.price_cache["ticker_prices"] = original_prices



    def test_global_websocket_prices_are_parsed_and_timestamped(self):
        trader.global_ws_prices.clear()
        trader.global_ws_total_messages = 0
        trader.global_ws_last_message_at = None
        trader.global_ws_last_event_at = None
        now_ms = int(__import__("time").time() * 1000)
        count = trader.update_global_websocket_prices([
            {"e":"24hrMiniTicker","E":now_ms,"s":"BFUSDUSDT","c":"1.0001"},
            {"e":"24hrMiniTicker","E":now_ms,"s":"BTCUSDT","c":"65000"}
        ])
        self.assertEqual(count, 2)
        self.assertEqual(trader.global_ws_total_messages, 1)
        self.assertEqual(trader.global_ws_prices["BFUSDUSDT"]["price"], 1.0001)
        from datetime import datetime, timezone
        self.assertEqual(trader.global_ws_last_event_at, datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).isoformat())

    def test_global_websocket_snapshot_excludes_individually_stale_symbols(self):
        trader.global_ws_prices.clear()
        trader.update_global_websocket_prices([
            {"e":"24hrMiniTicker","E":int(__import__("time").time()*1000),"s":"ETHUSDT","c":"3000"}
        ])
        trader.global_ws_prices["BTCUSDT"] = {
            "price":65000.0, "updated_at":"2023-11-14T22:13:20+00:00",
            "received_monotonic":__import__("time").monotonic()-20
        }
        prices = trader.get_all_spot_prices(max_age=1)
        self.assertIn("ETHUSDT", prices)
        self.assertNotIn("BTCUSDT", prices)
        trader.global_ws_prices.clear()
        trader.price_cache.update({"ticker_ts":0.0,"ticker_prices":{},"ticker_updated_at":None})

    def test_global_price_snapshot_prefers_fresh_websocket(self):
        trader.global_ws_prices.clear()
        trader.update_global_websocket_prices([
            {"e":"24hrMiniTicker","E":int(__import__("time").time()*1000),"s":"BFUSDUSDT","c":"1.0002"}
        ])
        with patch.object(trader, "public_get", side_effect=AssertionError("REST must not be called")):
            prices = trader.get_all_spot_prices(max_age=1)
        self.assertEqual(prices["BFUSDUSDT"], 1.0002)
        self.assertEqual(trader.price_cache["ticker_source"], "Binance Global WebSocket")
        trader.global_ws_prices.clear()
        trader.price_cache.update({"ticker_ts":0.0,"ticker_prices":{},"ticker_updated_at":None})

    def test_binance_tr_websocket_prices_are_parsed_and_timestamped(self):
        trader.tr_ws_prices.clear()
        now_ms = int(__import__("time").time() * 1000)
        trader.update_tr_websocket_prices([{"e":"24hrMiniTicker","E":now_ms,"s":"BTC_TRY","c":"2500000"}])
        item = trader.get_tr_websocket_price("BTC_TRY", max_age=15)
        self.assertIsNotNone(item)
        self.assertEqual(item["price"], 2500000.0)
        from datetime import datetime, timezone
        self.assertEqual(item["updated_at"], datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).isoformat())

    def test_binance_tr_current_price_prefers_fresh_websocket(self):
        trader.tr_ws_prices.clear()
        trader.update_tr_websocket_prices({"e":"24hrMiniTicker","E":int(__import__("time").time()*1000),"s":"ETHTRY","c":"123456"})
        with patch.object(trader, "get_binance_tr_klines", side_effect=AssertionError("REST must not be called")):
            self.assertEqual(trader.current_price("ETHTRY", "tr"), 123456.0)
        trader.tr_ws_prices.clear()

    def test_websocket_status_counts_only_valid_market_messages(self):
        trader.tr_ws_prices.clear()
        trader.tr_ws_total_messages = 0
        trader.tr_ws_last_message_at = None
        trader.tr_ws_last_event_at = None
        trader.tr_ws_last_message_symbol_count = 0
        now_ms = int(__import__("time").time() * 1000)
        self.assertEqual(trader.update_tr_websocket_prices([{"e":"24hrMiniTicker","s":"BAD","c":"0"}]), 0)
        self.assertIsNone(trader.tr_ws_last_message_at)
        self.assertEqual(trader.update_tr_websocket_prices([
            {"e":"24hrMiniTicker","E":now_ms,"s":"BTC_TRY","c":"2500000"},
            {"e":"24hrMiniTicker","E":now_ms,"s":"ETH_TRY","c":"100000"}
        ]), 2)
        self.assertEqual(trader.tr_ws_total_messages, 1)
        self.assertEqual(trader.tr_ws_last_message_symbol_count, 2)
        from datetime import datetime, timezone
        self.assertEqual(trader.tr_ws_last_event_at, datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).isoformat())

    def test_positions_never_report_entry_as_live_price_when_mark_missing(self):
        fake_trade = {
            "symbol":"BFUSDUSDT", "exchange":"global", "quote_asset":"USDT",
            "entry":1.001, "amount":10, "stop":0.98, "trailing_stop":None,
            "high_water":1.001, "mode":"paper", "entry_fee":0.01
        }
        trader.position_price_cache.clear()
        with patch.object(trader, "open_positions", return_value=[fake_trade]):
            response = trader.app.test_client().get(
                "/api/positions",
                headers={"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()},
            )
        self.assertEqual(response.status_code, 200)
        item = response.get_json()[0]
        self.assertTrue(item["price_stale"])
        self.assertIsNone(item["current_price"])
        self.assertIsNone(item["unrealized_pnl"])

    def test_okx_symbol_normalization(self):
        self.assertEqual(trader.okx_symbol_to_binance("BTC-USDT"), "BTCUSDT")
        self.assertEqual(trader.okx_symbol_to_binance("ETH-EUR"), "ETHEUR")
        self.assertEqual(trader.okx_symbol_to_binance("INVALID"), "")

    def test_global_klines_fall_back_to_okx_after_binance_block(self):
        now_ms = int(__import__("time").time() * 1000)
        rows = [
            [str(now_ms - 900000), "2", "3", "1", "2.5", "20", "0", "0", "1"],
            [str(now_ms - 1800000), "1", "2", "0.5", "1.5", "10", "0", "0", "1"],
        ]
        with patch.object(trader, "public_get", side_effect=RuntimeError("Binance 418")), \
             patch.object(trader, "okx_public_get", return_value=rows):
            result = trader.get_klines("BTCUSDT", "15m", 2)
        self.assertEqual(result[0][0], now_ms - 1800000)
        self.assertEqual(result[1][0], now_ms - 900000)
        self.assertEqual(result[1][4], "2.5")
        self.assertTrue(result[0][6])
        self.assertTrue(result[1][6])

    def test_global_ticker_falls_back_to_okx_after_binance_block(self):
        trader.ticker_24h_cache.update({"ts": 0.0, "data": []})
        with patch.object(trader, "public_get", side_effect=RuntimeError("Binance 418")), \
             patch.object(trader, "okx_public_get", return_value=[
                 {"instId": "BTC-USDT", "last": "65000", "volCcy24h": "1000000"},
                 {"instId": "ETH-USDT", "last": "3000", "volCcy24h": "500000"},
                 {"instId": "BTC-EUR", "last": "60000", "volCcy24h": "1000"},
             ]):
            result = trader.get_24h_tickers()
        self.assertEqual({item["symbol"] for item in result}, {"BTCUSDT", "ETHUSDT"})
        self.assertEqual(float(result[0]["lastPrice"]), 65000.0)
        trader.ticker_24h_cache.update({"ts": 0.0, "data": []})

    def test_tr_scanner_keeps_ready_pairs_when_other_pair_is_rate_limited(self):
        import time
        trader.tr_ws_kline_symbols = {"BTCTRY","ETHTRY"}
        trader.state["tr_signals"] = []
        trader.state["tr_scan_error"] = None
        current_open = (int(time.time()*1000)//900000)*900000
        candles = [
            [current_open-(60-i)*900000,"100","101","99","100","10",True]
            for i in range(60)
        ]
        markets = [
            {"symbol":"BTCTRY","baseAsset":"BTC","quoteAsset":"TRY"},
            {"symbol":"ETHTRY","baseAsset":"ETH","quoteAsset":"TRY"},
        ]
        def candle_lookup(symbol, interval, limit):
            if symbol == "BTCTRY":
                return candles
            raise RuntimeError("Binance TR API hız sınırında; güvenli bekleme sürüyor.")
        with patch.object(trader, "get_binance_tr_symbols", return_value=markets), \
             patch.object(trader, "backfill_tr_candles_once"), \
             patch.object(trader, "get_binance_tr_klines", side_effect=candle_lookup), \
             patch.object(trader, "score_market", return_value={"score":88,"symbol":"BTCTRY"}):
            result = trader.scan_binance_tr_market()
        self.assertEqual(len(result),1)
        self.assertEqual(trader.state["tr_signals"][0]["raw_symbol"],"BTCTRY")
        self.assertIn("1/2",trader.state["tr_scan_error"])
        trader.tr_ws_kline_symbols = set()

    def test_tr_scanner_uses_exact_kline_subscription_symbols(self):
        from unittest.mock import patch
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = {"USDTTRY", "ETHTRY", "XRPTRY"}
        trader.tr_ws_prices.clear()
        trader.tr_ws_prices.update({
            "USDTTRY":{"quote_volume":100,"received_monotonic":9999999999},
            "ETHTRY":{"quote_volume":90,"received_monotonic":9999999999},
            "XRPTRY":{"quote_volume":80,"received_monotonic":9999999999},
            "BTCTRY":{"quote_volume":1000,"received_monotonic":9999999999},
        })
        markets = [{"symbol":s,"baseAsset":s[:-3],"quoteAsset":"TRY"} for s in
                   ("BTCTRY","USDTTRY","ETHTRY","XRPTRY")]
        with patch.object(trader, "get_binance_tr_symbols", return_value=markets), \
             patch.object(trader, "backfill_tr_candles_once") as backfill, \
             patch.object(trader, "get_binance_tr_klines", side_effect=RuntimeError("warmup")) as klines:
            trader.scan_binance_tr_market()
        backfill.assert_called_once_with(["ETHTRY", "USDTTRY", "XRPTRY"])
        self.assertEqual([call.args[0] for call in klines.call_args_list],
                         ["USDTTRY","ETHTRY","XRPTRY"])
        trader.tr_ws_kline_symbols = set()
        trader.tr_ws_prices.clear()

    def test_tr_candle_persistence_and_restore(self):
        import sqlite3
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        connection.execute("""CREATE TABLE market_candles (
            symbol TEXT NOT NULL, interval TEXT NOT NULL, open_time INTEGER NOT NULL,
            open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
            close REAL NOT NULL, volume REAL NOT NULL, closed INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY(symbol, interval, open_time))""")
        candle = {"row":[int(__import__("time").time() * 1000),"100","105","99","103","250"],"closed":True}
        with patch.object(trader, "db", return_value=connection):
            trader.persist_tr_candle("BTCTRY", "15m", candle)
            trader.tr_ws_klines.clear()
            self.assertEqual(trader.load_tr_candle_history(["BTCTRY"]), 1)
        restored = trader.tr_ws_klines[("BTCTRY","15m")]
        self.assertEqual(restored[0]["row"][4], "103.0")
        self.assertTrue(restored[0]["closed"])
        connection.close()
        trader.tr_ws_klines.clear()

    def test_tr_rest_backfill_populates_native_history_once(self):
        trader.tr_ws_klines.clear()
        trader.tr_backfill_attempted.clear()
        trader.tr_api_backoff_until = 0
        trader.tr_api_last_call = 0
        current_open = (int(__import__("time").time() * 1000) // 900000) * 900000
        rows = [[current_open-(64-i)*900000,"100","105","99","103","250"] for i in range(65)]
        response = type("Response", (), {
            "status_code":200, "headers":{},
            "json":lambda self: rows,
            "raise_for_status":lambda self: None
        })()
        with patch.object(trader.requests, "get", return_value=response) as request, \
             patch.object(trader, "persist_tr_candle") as persist, \
             patch.object(trader.time, "sleep"):
            trader.backfill_tr_candles_once(["BTCTRY"])
            trader.backfill_tr_candles_once(["BTCTRY"])
        request.assert_called_once()
        self.assertEqual(len(trader.tr_ws_klines[("BTCTRY","15m")]), 65)
        self.assertEqual(sum(1 for item in trader.tr_ws_klines[("BTCTRY","15m")] if item["closed"]), 64)
        self.assertEqual(persist.call_count, 64)
        trader.tr_ws_klines.clear()
        trader.tr_backfill_attempted.clear()

    def test_tr_websocket_persists_only_closed_candles(self):
        trader.tr_ws_klines.clear()
        with patch.object(trader, "persist_tr_candle") as persist:
            open_message = {"e":"kline","s":"BTCTRY","k":{"i":"15m","t":int(__import__("time").time() * 1000),
                "o":"100","h":"105","l":"99","c":"103","v":"250","x":False}}
            close_message = {"e":"kline","s":"BTCTRY","k":{"i":"15m","t":int(__import__("time").time() * 1000),
                "o":"100","h":"106","l":"99","c":"104","v":"300","x":True}}
            self.assertEqual(trader.update_tr_websocket_klines(open_message), 1)
            persist.assert_not_called()
            self.assertEqual(trader.update_tr_websocket_klines(close_message), 1)
            persist.assert_called_once()
        trader.tr_ws_klines.clear()

    def test_historical_chart_endpoint_returns_exchange_specific_candles(self):
        sample = [[int(__import__("time").time() * 1000), "100", "105", "99", "103", "250"]]
        with patch.object(trader, "get_klines", return_value=sample), \
             patch.dict(trader.market_data_sources, {"BTCUSDT": "Binance Global"}):
            response = trader.app.test_client().get(
                "/api/klines?exchange=global&symbol=BTCUSDT&interval=15m",
                headers={"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()},
            )
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertEqual(payload["source"], "Binance Global")
        self.assertEqual(payload["candles"][0]["close"], 103.0)

    def test_historical_chart_tr_uses_partial_native_websocket_history(self):
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = {"BTCTRY"}
        trader.tr_ws_kline_last_message_monotonic = __import__("time").monotonic()
        trader.tr_ws_kline_symbol_last_message_monotonic["BTCTRY"] = trader.tr_ws_kline_last_message_monotonic
        trader.tr_ws_klines[("BTCTRY", "15m")] = [
            {"row": [int(__import__("time").time() * 1000), "100", "105", "99", "103", "250"], "closed": True}
        ]
        with patch.object(trader, "get_binance_tr_klines", side_effect=AssertionError("REST must not be called")):
            response = trader.app.test_client().get(
                "/api/klines?exchange=tr&symbol=BTCTRY&interval=15m",
                headers={"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()},
            )
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertEqual(payload["source"], "Binance TR WebSocket")
        self.assertEqual(payload["count"], 1)
        trader.tr_ws_klines.clear()
        trader.tr_ws_kline_symbols = set()


    def test_market_kline_normalization_sorts_deduplicates_and_rejects_bad_rows(self):
        now_ms = int(__import__("time").time() * 1000)
        rows = [
            [now_ms - 900000, "10", "12", "9", "11", "100", "1", "0", "1"],
            [now_ms - 1800000, "9", "11", "8", "10", "90", "1", "0", "1"],
            [now_ms - 900000, "10", "12", "9", "11", "100", "1", "0", "1"],
            [now_ms - 900000, "10", "8", "9", "11", "100", "1", "0", "1"],
            ["bad", "1", "2", "1", "2", "3", "1", "0", "1"],
            [now_ms + 60_000, "10", "12", "9", "11", "100", "1", "0", "1"],
        ]
        result = trader.normalize_market_klines(rows, "OKX", "15m")
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0][0], now_ms - 1800000)
        self.assertEqual(result[1][0], now_ms - 900000)
        self.assertTrue(all(row[6] is True for row in result))

    def test_market_kline_normalization_rejects_stale_history(self):
        stale = int(__import__("time").time() * 1000) - 4 * 900000
        with self.assertRaisesRegex(RuntimeError, "güncel değil"):
            trader.normalize_market_klines(
                [[stale, "10", "11", "9", "10", "100", "1", "0", "1"]],
                "OKX", "15m"
            )

    def test_completed_market_klines_uses_confirmed_flag(self):
        candles = [
            [1, "10", "11", "9", "10", "100", True],
            [2, "10", "11", "9", "10", "100", False],
        ]
        self.assertEqual(trader.completed_market_klines(candles), [candles[0]])

    def test_tr_backfill_can_retry_after_retry_after_cooldown(self):
        trader.tr_ws_klines.clear()
        trader.tr_backfill_attempted.clear()
        trader.tr_api_backoff_until = 0
        trader.tr_api_last_call = 0
        limited = Mock(status_code=418)
        limited.headers = {"Retry-After": "60"}
        current_open = (int(__import__("time").time() * 1000) // 900000) * 900000
        success_rows = [
            [current_open - (64-i)*900000, "100", "105", "99", "103", "250"]
            for i in range(65)
        ]
        success = Mock(status_code=200)
        success.headers = {}
        success.json.return_value = success_rows
        success.raise_for_status.return_value = None
        with patch.object(trader.requests, "get", side_effect=[limited, success]) as request, \
             patch.object(trader, "persist_tr_candle"), \
             patch.object(trader.time, "sleep"):
            trader.backfill_tr_candles_once(["BTCTRY"])
            self.assertNotIn("BTCTRY", trader.tr_backfill_attempted)
            trader.backfill_tr_candles_once(["BTCTRY"])
            request.assert_called_once()
            trader.tr_api_backoff_until = 0
            trader.backfill_tr_candles_once(["BTCTRY"])
            self.assertEqual(request.call_count, 2)
        trader.tr_ws_klines.clear()
        trader.tr_backfill_attempted.clear()
        trader.tr_api_backoff_until = 0


    def test_okx_public_get_caches_successful_market_snapshot(self):
        trader.okx_response_cache.clear()
        trader.okx_backoff_until = 0
        response = Mock(status_code=200)
        response.json.return_value = {"code": "0", "data": [{"instId": "BTC-USDT"}]}
        with patch.object(trader.requests, "get", return_value=response) as request:
            first = trader.okx_public_get("/market/tickers", {"instType": "SPOT"})
            second = trader.okx_public_get("/market/tickers", {"instType": "SPOT"})
        self.assertEqual(first, second)
        request.assert_called_once()
        trader.okx_response_cache.clear()

    def test_market_status_reports_zero_candles_for_unwarmed_subscribed_pair(self):
        trader.tr_ws_kline_symbols = {"BTCTRY", "ETHTRY"}
        trader.tr_ws_klines.clear()
        response = trader.app.test_client().get(
            "/api/status",
            headers={"Authorization": "Basic " + base64.b64encode(b"user:ci-test-password").decode()},
        )
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertEqual(payload["tr_kline_websocket_closed_candles"]["BTCTRY"], 0)
        self.assertEqual(payload["tr_kline_websocket_closed_candles"]["ETHTRY"], 0)
        self.assertIn("okx_api_cooldown_active", payload)
        self.assertIn("global_candle_data_sources", payload)
        trader.tr_ws_kline_symbols = set()


    def test_stale_websocket_market_events_are_ignored(self):
        trader.global_ws_prices.clear()
        trader.tr_ws_prices.clear()
        self.assertEqual(trader.update_global_websocket_prices([
            {"e":"24hrMiniTicker","E":1,"s":"BTCUSDT","c":"65000"}
        ]), 0)
        self.assertEqual(trader.update_tr_websocket_prices([
            {"e":"24hrMiniTicker","E":1,"s":"BTC_TRY","c":"2500000"}
        ]), 0)
        self.assertNotIn("BTCUSDT", trader.global_ws_prices)
        self.assertNotIn("BTCTRY", trader.tr_ws_prices)


    def test_tr_history_database_failure_does_not_abort_restore_worker(self):
        trader.tr_ws_klines.clear()
        with patch.object(trader, "db", side_effect=RuntimeError("database unavailable")):
            restored = trader.load_tr_candle_history(["BTCTRY"])
        self.assertEqual(restored, 0)
        self.assertNotIn(("BTCTRY", "15m"), trader.tr_ws_klines)


    def test_tr_backfill_keeps_history_in_memory_if_database_write_fails(self):
        trader.tr_ws_klines.clear()
        trader.tr_backfill_attempted.clear()
        trader.tr_api_backoff_until = 0
        trader.tr_api_last_call = 0
        now_ms = int(__import__("time").time() * 1000)
        current_open = (now_ms // 900000) * 900000
        rows = [[current_open - (64-i)*900000, "100", "105", "99", "103", "250"] for i in range(65)]
        response = Mock(status_code=200)
        response.headers = {}
        response.json.return_value = rows
        response.raise_for_status.return_value = None
        with patch.object(trader.requests, "get", return_value=response), \
             patch.object(trader, "persist_tr_candle", side_effect=RuntimeError("database unavailable")), \
             patch.object(trader.time, "sleep"):
            trader.backfill_tr_candles_once(["BTCTRY"])
        self.assertEqual(len(trader.tr_ws_klines[("BTCTRY", "15m")]), 65)
        self.assertEqual(
            sum(1 for item in trader.tr_ws_klines[("BTCTRY", "15m")] if item["closed"]), 64
        )
        trader.tr_ws_klines.clear()
        trader.tr_backfill_attempted.clear()
        trader.tr_api_backoff_until = 0

    def test_global_collector_is_used_after_binance_418(self):
        original_data = trader.ticker_24h_cache["data"]
        original_ts = trader.ticker_24h_cache["ts"]
        try:
            trader.ticker_24h_cache["data"] = []
            trader.ticker_24h_cache["ts"] = 0
            expected = [{"symbol":"BTCUSDT","lastPrice":"65000","quoteVolume":"1000000",
                         "source":"OKX independent gateway"}]
            with patch.object(trader, "public_get", side_effect=RuntimeError("HTTP 418")):
                with patch.object(trader, "get_global_collector_tickers", return_value=expected):
                    self.assertEqual(trader.get_24h_tickers(), expected)
        finally:
            trader.ticker_24h_cache["data"] = original_data
            trader.ticker_24h_cache["ts"] = original_ts

    def test_global_candle_collector_is_used_before_local_okx(self):
        now = int(__import__("time").time() * 1000)
        current_open = (now // 900000) * 900000
        expected = [[current_open-(61-i)*900000, "100", "101", "99", "100", "10",
                     current_open-(60-i)*900000-1] for i in range(60)]
        with patch.object(trader, "public_get", side_effect=RuntimeError("HTTP 418")):
            with patch.object(trader, "get_global_collector_klines", return_value=expected):
                with patch.object(trader, "okx_public_get", side_effect=AssertionError("local OKX must not run")):
                    result = trader.get_klines("BTCUSDT", "15m", 60)
        self.assertEqual(len(result), 60)
        self.assertEqual(trader.market_data_sources["BTCUSDT"], "OKX (independent gateway)")

    def test_tr_collector_uses_regional_tr_endpoint_and_validates_closed_bars(self):
        old_url, old_token = trader.TR_DATA_SERVICE_URL, trader.TR_DATA_SERVICE_TOKEN
        try:
            trader.TR_DATA_SERVICE_URL = "https://regional-gateway.example"
            trader.TR_DATA_SERVICE_TOKEN = "test-token"
            now = int(__import__("time").time() * 1000)
            current_open = (now // 900000) * 900000
            candles = [[current_open-(60-i)*900000, "100", "101", "99", "100", "10",
                        current_open-(59-i)*900000-1] for i in range(60)]
            response = Mock(status_code=200)
            response.json.return_value = {"ok":True,"candles":candles}
            with patch.object(trader.requests, "get", return_value=response) as mocked:
                result = trader.get_tr_collector_klines("BTCTRY", "15m", 60)
            self.assertEqual(len(result), 60)
            self.assertTrue(mocked.call_args.args[0].endswith("/v1/tr-klines"))
            self.assertEqual(mocked.call_args.kwargs["headers"]["Authorization"], "Bearer test-token")
        finally:
            trader.TR_DATA_SERVICE_URL, trader.TR_DATA_SERVICE_TOKEN = old_url, old_token


    def test_global_position_uses_symbol_specific_rest_when_ws_snapshot_omits_pair(self):
        import time
        old_ts = trader.price_cache.get("ticker_ts", 0)
        old_prices = trader.price_cache.get("ticker_prices", {})
        trader.price_cache["ticker_ts"] = time.monotonic()
        trader.price_cache["ticker_prices"] = {"BTCUSDT": 65000.0}
        try:
            with patch.object(trader, "get_all_spot_prices", return_value={"BTCUSDT": 65000.0}), \
                 patch.object(trader, "public_get", return_value={
                     "symbol": "BFUSDUSDT", "price": "1.0003"
                 }) as ticker:
                price, updated_at, source = trader.current_price_mark("BFUSDUSDT", "global")
            self.assertEqual(price, 1.0003)
            self.assertIn("sembol bazlı", source)
            self.assertTrue(updated_at)
            ticker.assert_called_once_with("/api/v3/ticker/price", {"symbol": "BFUSDUSDT"})
        finally:
            trader.price_cache["ticker_ts"] = old_ts
            trader.price_cache["ticker_prices"] = old_prices

    def test_tr_position_uses_symbol_specific_rest_ticker_when_ws_pair_is_quiet(self):
        trader.tr_ws_prices.clear()
        trader.tr_symbol_price_cache.clear()
        old_last_call = trader.tr_api_last_call
        old_backoff = trader.tr_api_backoff_until
        trader.tr_api_last_call = 0.0
        trader.tr_api_backoff_until = 0.0
        response = Mock(status_code=200)
        response.json.return_value = {"code": 0, "data": [{
            "id": 123, "price": "3.162", "time": int(__import__("time").time() * 1000)
        }]}
        try:
            with patch.object(trader.requests, "get", return_value=response) as request, \
                 patch.object(trader.time, "sleep"):
                price, updated_at, source = trader.current_price_mark("OPTRY", "tr")
            self.assertEqual(price, 3.162)
            self.assertIn("son işlem", source)
            self.assertTrue(updated_at)
            request.assert_called_once_with(
                trader.BINANCE_TR_KLINES_URL.replace("/api/v1/klines", "/api/v3/trades"),
                params={"symbol": "OPTRY", "limit": 1}, timeout=12
            )
        finally:
            trader.tr_api_last_call = old_last_call
            trader.tr_api_backoff_until = old_backoff
            trader.tr_symbol_price_cache.clear()

    def test_tr_position_depth5_stream_parser_caches_best_bid_from_combined_payload(self):
        import time
        trader.tr_position_book_prices.clear()
        payload = {
            "stream": "acttry@depth5",
            "data": {
                "lastUpdateId": 42,
                "bids": [["12.30", "100"]],
                "asks": [["12.35", "80"]],
            },
        }
        self.assertEqual(trader.update_tr_position_book_prices(payload), 1)
        cached = trader.tr_position_book_prices["ACTTRY"]
        self.assertEqual(cached["bid"], 12.30)
        self.assertEqual(cached["ask"], 12.35)
        self.assertLessEqual(time.monotonic() - cached["received_monotonic"], 1)
        trader.tr_position_book_prices.clear()

    def test_tr_position_prefers_fresh_depth5_best_bid_without_rest_fallback(self):
        import time
        old = trader.tr_position_book_prices.get("ACTTRY")
        trader.tr_position_book_prices["ACTTRY"] = {
            "bid": 12.30, "ask": 12.35, "price": 12.30,
            "updated_at": trader.now(), "received_monotonic": time.monotonic(),
        }
        try:
            with patch.object(trader, "get_binance_tr_symbol_price",
                              side_effect=AssertionError("REST fallback must not run")):
                price, updated_at, source = trader.current_price_mark("ACTTRY", "tr")
            self.assertEqual(price, 12.30)
            self.assertTrue(updated_at)
            self.assertIn("en iyi alış", source)
        finally:
            if old is None:
                trader.tr_position_book_prices.pop("ACTTRY", None)
            else:
                trader.tr_position_book_prices["ACTTRY"] = old

    def test_position_5m_crash_guard_skips_rate_limited_candles_without_raising(self):
        with patch.object(trader, "get_binance_tr_klines",
                          side_effect=trader.requests.exceptions.HTTPError("429 Too Many Requests")):
            self.assertFalse(trader.position_5m_crash_detected("OPTRY", "tr"))

    def test_position_5m_crash_guard_detects_confirmed_drop(self):
        candles = [
            [0, "1", "1", "1", "1.00", "1"],
            [300000, "1", "1", "1", "0.97", "1"],
            [600000, "1", "1", "1", "0.96", "1"],
        ]
        with patch.object(trader, "get_binance_tr_klines", return_value=candles):
            self.assertTrue(trader.position_5m_crash_detected("OPTRY", "tr"))


    def test_global_radar_parser_records_all_market_quote_volume(self):
        trader.global_radar_history.clear(); trader.global_ws_prices.clear()
        event_ms=int(__import__("time").time()*1000)
        self.assertEqual(trader.update_global_websocket_prices([{
            "e":"24hrMiniTicker","E":event_ms,"s":"CKBUSDT","c":"0.02","q":"100000"
        }]),1)
        self.assertEqual(trader.global_radar_history["CKBUSDT"]["last_quote_volume"],100000)
        trader.global_radar_history.clear(); trader.global_ws_prices.clear()

    def test_three_stage_radar_keeps_volume_and_momentum_independent(self):
        now_ms=int(__import__("time").time()*1000); minute=now_ms//60000
        volume_only={"price":1.001,"last_event_ms":now_ms,
          "price_points":[[now_ms-300000,1.0],[now_ms-10000,1.001]],
          "volume_buckets":[[minute-5,1000],[minute-4,1000],[minute-3,1000],
                            [minute-2,1000],[minute-1,1000],[minute,6000]]}
        momentum_only={"price":1.02,"last_event_ms":now_ms,
          "price_points":[[now_ms-300000,1.0],[now_ms-180000,1.005],
                          [now_ms-60000,1.01],[now_ms-10000,1.02]],
          "volume_buckets":[]}
        vol,mom,early,combined=trader.evaluate_fast_radar(
          {"VOLUMEUSDT":volume_only,"MOMENTUMUSDT":momentum_only},now_ms)
        self.assertIn("VOLUMEUSDT",[x["symbol"] for x in vol])
        self.assertIn("MOMENTUMUSDT",[x["symbol"] for x in mom])
        self.assertNotIn("MOMENTUMUSDT",[x["symbol"] for x in vol])
        self.assertNotIn("VOLUMEUSDT",[x["symbol"] for x in mom])
        self.assertEqual({x["symbol"] for x in combined},{"VOLUMEUSDT","MOMENTUMUSDT"})

    def test_three_stage_radar_rejects_stale_snapshots(self):
        now_ms=int(__import__("time").time()*1000)
        stale={"price":1.0,"last_event_ms":now_ms-60000,
               "price_points":[[now_ms-300000,0.9],[now_ms-60000,1.0]],"volume_buckets":[]}
        self.assertEqual(trader.evaluate_fast_radar({"STALEUSDT":stale},now_ms),([],[],[],[]))


    def test_btcturk_reference_klines_are_labelled_and_15m_only(self):
        import time
        original_url, original_token = trader.GLOBAL_DATA_SERVICE_URL, trader.GLOBAL_DATA_SERVICE_TOKEN
        original_sources = dict(trader.market_data_sources)
        trader.GLOBAL_DATA_SERVICE_URL = "https://collector.example"
        trader.GLOBAL_DATA_SERVICE_TOKEN = "ci-token"
        current_open = (int(time.time() * 1000) // 900000) * 900000
        candles = [
            [current_open-(60-i)*900000, "100", "102", "99", "101", "10",
             current_open-(60-i)*900000+899999]
            for i in range(60)
        ]
        try:
            with patch.object(trader, "_market_gateway_get",
                              return_value={"ok": True, "venue": "BtcTurk",
                                            "reference_only": True, "candles": candles}) as mocked:
                result = trader.get_btcturk_reference_klines("BTCTRY", "15m", 60)
            self.assertEqual(len(trader.completed_market_klines(result)), 60)
            self.assertIn("BtcTurk referans", trader.market_data_sources["BTCTRY"])
            mocked.assert_called_once()
            self.assertIsNone(trader.get_btcturk_reference_klines("BTCTRY", "1m", 60))
        finally:
            trader.GLOBAL_DATA_SERVICE_URL, trader.GLOBAL_DATA_SERVICE_TOKEN = original_url, original_token
            trader.market_data_sources.clear()
            trader.market_data_sources.update(original_sources)

    def test_short_valid_tr_symbol_stry_is_not_rejected_by_app(self):
        import time
        original_symbols = set(trader.tr_ws_kline_symbols)
        current_open = (int(time.time() * 1000) // 900000) * 900000
        candles = [
            [current_open-(60-i)*900000, "100", "102", "99", "101", "10", True]
            for i in range(60)
        ]
        try:
            trader.tr_ws_kline_symbols = {"STRY"}
            with patch.object(trader, "get_tr_collector_klines",
                              side_effect=RuntimeError("primary collector unavailable")), \
                 patch.object(trader, "get_btcturk_reference_klines", return_value=candles):
                result = trader.get_binance_tr_klines("STRY", "15m", 60)
            self.assertEqual(len(trader.completed_market_klines(result)), 60)
        finally:
            trader.tr_ws_kline_symbols = original_symbols

    def test_emergency_stop_blocks_new_paper_entries(self):
        original_mode = trader.state["mode"]
        trader.state["mode"] = "paper"
        try:
            with patch.object(trader, "setting", return_value="1"):
                self.assertFalse(trader.open_paper_trade({"symbol":"BTCUSDT","price":100}, "global"))
        finally:
            trader.state["mode"] = original_mode

    def test_consecutive_loss_cooldown_fails_closed_when_timestamp_is_invalid(self):
        with patch.object(trader, "setting", return_value="not-a-timestamp"):
            self.assertTrue(trader.risk_cooldown_active("global", "USDT"))

    def test_consecutive_loss_cooldown_recognizes_future_expiry(self):
        from datetime import datetime, timezone, timedelta
        expiry = (datetime.now(timezone.utc) + timedelta(minutes=30)).isoformat()
        with patch.object(trader, "setting", return_value=expiry):
            self.assertTrue(trader.risk_cooldown_active("global", "USDT"))

    def test_consecutive_loss_cooldown_allows_expired_timestamp(self):
        from datetime import datetime, timezone, timedelta
        expiry = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
        with patch.object(trader, "setting", return_value=expiry):
            self.assertFalse(trader.risk_cooldown_active("global", "USDT"))


    def test_market_shock_pauses_entries_after_fast_btc_move(self):
        import time
        now_ms = int(time.time() * 1000)
        trader.global_radar_history["BTCUSDT"] = {
            "price_points": [
                [now_ms - 70000, 100.0],
                [now_ms - 50000, 100.1],
                [now_ms - 30000, 100.2],
                [now_ms - 10000, 102.6],
            ]
        }
        try:
            with patch.object(trader, "setting", return_value=None), \
                 patch.object(trader, "set_setting") as save:
                self.assertTrue(trader.market_shock_pause_active("global", "USDT", now_ms))
                save.assert_called_once()
        finally:
            trader.global_radar_history.pop("BTCUSDT", None)

    def test_market_shock_ignores_small_move(self):
        import time
        now_ms = int(time.time() * 1000)
        trader.global_radar_history["BTCUSDT"] = {
            "price_points": [[now_ms - 70000, 100.0], [now_ms - 10000, 101.0]]
        }
        try:
            with patch.object(trader, "setting", return_value=None), \
                 patch.object(trader, "set_setting") as save:
                self.assertFalse(trader.market_shock_pause_active("global", "USDT", now_ms))
                save.assert_not_called()
        finally:
            trader.global_radar_history.pop("BTCUSDT", None)

if __name__ == "__main__":
    unittest.main()
