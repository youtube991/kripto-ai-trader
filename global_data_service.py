"""Independent Global spot market-data gateway backed by OKX public market data.

This service is read-only. It provides cached 24h USDT spot tickers and completed
candles so the trading app does not fan out hundreds of OKX requests itself.
"""
import logging
import os
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
log = logging.getLogger("global-market-data-gateway")
BASE_URL = os.getenv("OKX_API_URL", "https://www.okx.com/api/v5").rstrip("/")
TOKEN = os.getenv("GLOBAL_DATA_SERVICE_TOKEN", "")
MIN_SPACING = max(0.10, float(os.getenv("GLOBAL_DATA_MIN_REQUEST_SPACING_SECONDS", "0.15")))
CACHE_SECONDS = max(15, int(os.getenv("GLOBAL_DATA_CACHE_SECONDS", "60")))
TICKER_CACHE_SECONDS = max(8, int(os.getenv("GLOBAL_TICKER_CACHE_SECONDS", "15")))
TR_API_URL = os.getenv("BINANCE_TR_KLINES_URL", "https://api.binance.me/api/v1/klines")
TR_MIN_SPACING = max(2.0, float(os.getenv("TR_DATA_MIN_REQUEST_SPACING_SECONDS", "3")))
TR_CACHE_SECONDS = max(15, int(os.getenv("TR_DATA_CACHE_SECONDS", "60")))
INTERVAL_MS = {
    "1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000,
    "30m": 1_800_000, "1h": 3_600_000, "2h": 7_200_000,
    "4h": 14_400_000, "6h": 21_600_000, "8h": 28_800_000,
    "12h": 43_200_000, "1d": 86_400_000, "3d": 259_200_000, "1w": 604_800_000,
}
_lock = threading.RLock()
_last_call = 0.0
_cooldown_until = 0.0
_cache = {}
_last_result = {"at": None, "endpoint": None, "symbol": None, "count": 0,
                "source": None, "error": None, "upstream_status": None}
_tr_lock = threading.RLock()
_tr_last_call = 0.0
_tr_cooldown_until = 0.0
_tr_cache = {}
_tr_last_result = {"at": None, "symbol": None, "count": 0, "source": None,
                   "error": None, "upstream_status": None}

# Independent BtcTurk reference candles; never used for Binance TR position marks.
_BTCTURK_BASE_URL = os.getenv("BTCTURK_GRAPH_API_URL", "https://graph-api.btcturk.com").rstrip("/")
_BTCTURK_CACHE_SECONDS = max(10, int(os.getenv("BTCTURK_DATA_CACHE_SECONDS", "30")))
_btcturk_lock = threading.RLock()
_btcturk_last_call = 0.0
_btcturk_cache = {}
_btcturk_last_result = {"at": None, "symbol": None, "count": 0, "source": None,
                        "error": None, "upstream_status": None}


def _retry_after(response):
    value = (getattr(response, "headers", {}) or {}).get("Retry-After")
    if not value:
        return 900 if response.status_code == 418 else 60
    try:
        return max(1, int(float(value)))
    except (TypeError, ValueError):
        try:
            return max(1, int((parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds()))
        except Exception:
            return 900 if response.status_code == 418 else 60


def _request(path, params, cache_key, ttl):
    global _last_call, _cooldown_until
    current = time.monotonic()
    with _lock:
        cached = _cache.get(cache_key)
        if cached and current - cached["at"] <= ttl:
            return cached["data"], True
        wait = _cooldown_until - current
        if wait > 0:
            raise RuntimeError(f"OKX upstream cooldown active: {int(wait)} seconds.")
        spacing = MIN_SPACING - (current - _last_call)
        if spacing > 0:
            time.sleep(spacing)
        _last_call = time.monotonic()
    try:
        response = requests.get(BASE_URL + path, params=params, timeout=15)
    except Exception as exc:
        detail = f"OKX connection error: {str(exc)[:160]}"
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": path, "error": detail, "upstream_status": None})
        raise RuntimeError(detail) from exc
    if response.status_code in (418, 429):
        delay = _retry_after(response)
        with _lock:
            _cooldown_until = max(_cooldown_until, time.monotonic() + delay)
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": path, "error": f"HTTP {response.status_code}; {delay}s cooldown",
                                 "upstream_status": response.status_code})
        raise RuntimeError(f"OKX upstream HTTP {response.status_code}; retry after {delay}s.")
    try:
        response.raise_for_status()
        payload = response.json()
    except Exception as exc:
        detail = f"OKX upstream HTTP/JSON error {response.status_code}: {str(getattr(response, 'text', '') or exc)[:160]}"
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": path, "error": detail, "upstream_status": response.status_code})
        raise RuntimeError(detail) from exc
    if not isinstance(payload, dict) or str(payload.get("code")) != "0" or not isinstance(payload.get("data"), list):
        detail = f"OKX returned invalid payload: {str(payload)[:160]}"
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": path, "error": detail, "upstream_status": response.status_code})
        raise RuntimeError(detail)
    data = payload["data"]
    with _lock:
        _cache[cache_key] = {"at": time.monotonic(), "data": data}
        _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                             "endpoint": path, "count": len(data), "source": "OKX public API",
                             "error": None, "upstream_status": response.status_code})
    return data, False



def _fetch_tr_klines(symbol, interval, limit):
    global _tr_last_call, _tr_cooldown_until
    key = (symbol, interval, limit)
    current = time.monotonic()
    with _tr_lock:
        cached = _tr_cache.get(key)
        if cached and current - cached["at"] <= TR_CACHE_SECONDS:
            return cached["candles"], True
        wait = _tr_cooldown_until - current
        if wait > 0:
            raise RuntimeError(f"Binance TR upstream cooldown active: {int(wait)} seconds.")
        spacing = TR_MIN_SPACING - (current - _tr_last_call)
        if spacing > 0:
            time.sleep(spacing)
        _tr_last_call = time.monotonic()
    try:
        response = requests.get(TR_API_URL,
                                params={"symbol": symbol, "interval": interval, "limit": limit},
                                timeout=15)
    except Exception as exc:
        detail = f"Binance TR connection error: {str(exc)[:150]}"
        with _tr_lock:
            _tr_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                    "symbol": symbol, "error": detail, "upstream_status": None})
        raise RuntimeError(detail) from exc
    if response.status_code in (418, 429):
        delay = _retry_after(response)
        with _tr_lock:
            _tr_cooldown_until = max(_tr_cooldown_until, time.monotonic() + delay)
            _tr_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                    "symbol": symbol, "error": f"HTTP {response.status_code}; {delay}s cooldown",
                                    "upstream_status": response.status_code})
        raise RuntimeError(f"Binance TR upstream HTTP {response.status_code}; retry after {delay}s.")
    try:
        response.raise_for_status()
        payload = response.json()
    except Exception as exc:
        detail = f"Binance TR upstream HTTP/JSON error {response.status_code}: {str(getattr(response, 'text', '') or exc)[:160]}"
        with _tr_lock:
            _tr_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                    "symbol": symbol, "error": detail,
                                    "upstream_status": response.status_code})
        raise RuntimeError(detail) from exc
    if isinstance(payload, list):
        raw_rows = payload
    elif isinstance(payload, dict) and payload.get("code") in (0, "0", None):
        raw_rows = payload.get("data")
    else:
        raw_rows = None
    if not isinstance(raw_rows, list):
        raise RuntimeError("Binance TR returned an invalid kline payload.")
    now_ms = int(time.time() * 1000)
    interval_ms = INTERVAL_MS[interval]
    unique = {}
    for row in raw_rows:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue
        try:
            opened = int(row[0])
            o, h, low, close, volume = map(float, row[1:6])
            close_time = int(row[6]) if len(row) >= 7 else opened + interval_ms - 1
            if (opened <= 0 or opened > now_ms + 5000 or min(o, h, low, close) <= 0
                    or volume < 0 or h < max(o, close) or low > min(o, close) or h < low
                    or close_time > now_ms):
                continue
            unique[opened] = [opened, str(row[1]), str(row[2]), str(row[3]),
                              str(row[4]), str(row[5]), close_time]
        except (TypeError, ValueError, OverflowError):
            continue
    candles = [unique[key] for key in sorted(unique)]
    if not candles:
        raise RuntimeError("Binance TR returned no valid completed candles.")
    if now_ms - candles[-1][0] > interval_ms * 2:
        raise RuntimeError("Binance TR candle history is stale.")
    with _tr_lock:
        _tr_cache[key] = {"at": time.monotonic(), "candles": candles}
        _tr_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                "symbol": symbol, "count": len(candles),
                                "source": "Binance TR REST via Oregon gateway",
                                "error": None, "upstream_status": response.status_code})
    return candles, False


def _fetch_btcturk_reference_klines(symbol, interval, limit):
    """Fetch completed 15m candles from BtcTurk as a clearly-labelled reference venue."""
    global _btcturk_last_call
    symbol = str(symbol or "").replace("_", "").upper()
    if not symbol.isalnum() or len(symbol) < 4:
        raise ValueError("Invalid BtcTurk market symbol.")
    if interval != "15m" or not 60 <= int(limit) <= 120:
        raise ValueError("BtcTurk reference candles currently support 15m and 60-120 bars.")
    key = (symbol, interval, int(limit))
    current = time.monotonic()
    with _btcturk_lock:
        cached = _btcturk_cache.get(key)
        if cached and current - cached["at"] <= _BTCTURK_CACHE_SECONDS:
            return cached["candles"], True
        spacing = 0.35 - (current - _btcturk_last_call)
        if spacing > 0:
            time.sleep(spacing)
        _btcturk_last_call = time.monotonic()
    now_seconds = int(time.time())
    params = {"symbol": symbol, "resolution": 15,
              "from": now_seconds - (int(limit) + 2) * 900, "to": now_seconds}
    try:
        response = requests.get(_BTCTURK_BASE_URL + "/v1/klines/history",
                                params=params, timeout=15)
        response.raise_for_status()
        payload = response.json()
    except Exception as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        with _btcturk_lock:
            _btcturk_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                         "symbol": symbol, "error": str(exc)[:180],
                                         "upstream_status": status})
        raise RuntimeError(f"BtcTurk reference API error: {str(exc)[:160]}") from exc
    if not isinstance(payload, dict) or payload.get("s") != "ok":
        raise RuntimeError("BtcTurk returned no reference candle history.")
    arrays = [payload.get(name) for name in ("t", "o", "h", "l", "c", "v")]
    if not all(isinstance(values, list) for values in arrays):
        raise RuntimeError("BtcTurk returned an invalid candle schema.")
    count = min(map(len, arrays))
    now_ms = int(time.time() * 1000)
    interval_ms = 900_000
    unique = {}
    for index in range(count):
        try:
            opened = int(arrays[0][index]) * 1000
            o, h, low, close, volume = [float(values[index]) for values in arrays[1:]]
            close_time = opened + interval_ms - 1
            if (opened <= 0 or opened > now_ms + 5000 or close_time > now_ms
                    or min(o, h, low, close) <= 0 or volume < 0
                    or h < max(o, close) or low > min(o, close) or h < low):
                continue
            unique[opened] = [opened, str(o), str(h), str(low), str(close),
                              str(volume), close_time]
        except (TypeError, ValueError, OverflowError):
            continue
    candles = [unique[opened] for opened in sorted(unique)]
    if not candles:
        raise RuntimeError("BtcTurk returned no valid completed 15m candles.")
    if now_ms - candles[-1][0] > interval_ms * 2:
        raise RuntimeError("BtcTurk reference candle history is stale.")
    with _btcturk_lock:
        _btcturk_cache[key] = {"at": time.monotonic(), "candles": candles}
        _btcturk_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                     "symbol": symbol, "count": len(candles),
                                     "source": "BtcTurk public 15m candles (reference only)",
                                     "error": None, "upstream_status": 200})
    return candles, False



def _authorized():
    supplied = request.headers.get("Authorization", "")
    return bool(TOKEN) and supplied == "Bearer " + TOKEN


def _symbol_to_inst_id(symbol):
    symbol = str(symbol or "").replace("_", "").upper()
    if not symbol.endswith("USDT") or len(symbol) <= 4:
        raise ValueError("Only USDT-quoted spot symbols are supported.")
    return symbol[:-4] + "-USDT"


@app.route("/", methods=["GET", "HEAD"])
def root():
    return jsonify({"ok": True, "service": "independent-global-market-data"})


@app.get("/health")
def health():
    with _lock:
        return jsonify({"ok": True, "service": "independent-global-market-data",
                        "token_configured": bool(TOKEN),
                        "cooldown_seconds": max(0, int(_cooldown_until - time.monotonic())),
                        "cache_entries": len(_cache), "last_result": dict(_last_result),
                        "tr_cooldown_seconds": max(0, int(_tr_cooldown_until - time.monotonic())),
                        "tr_last_result": dict(_tr_last_result),
                        "btcturk_last_result": dict(_btcturk_last_result),
                        "btcturk_cache_entries": len(_btcturk_cache)})


@app.get("/v1/klines")
def klines():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    symbol = str(request.args.get("symbol", "")).replace("_", "").upper()
    interval = str(request.args.get("interval", "15m"))
    try:
        limit = int(request.args.get("limit", "120"))
        inst_id = _symbol_to_inst_id(symbol)
        if interval not in INTERVAL_MS or not 60 <= limit <= 120:
            raise ValueError("Invalid interval or limit.")
    except ValueError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    try:
        raw, cached = _request("/market/candles", {"instId": inst_id, "bar": interval, "limit": str(limit)},
                               ("candles", inst_id, interval, limit), CACHE_SECONDS)
        now_ms = int(time.time() * 1000)
        interval_ms = INTERVAL_MS[interval]
        unique = {}
        for row in raw:
            if not isinstance(row, (list, tuple)) or len(row) < 9:
                continue
            try:
                opened = int(row[0])
                o, h, low, close, volume = map(float, row[1:6])
                confirmed = str(row[8]) == "1"
                if (not confirmed or opened <= 0 or opened > now_ms + 5000
                        or min(o, h, low, close) <= 0 or volume < 0
                        or h < max(o, close) or low > min(o, close) or h < low):
                    continue
                unique[opened] = [opened, str(row[1]), str(row[2]), str(row[3]),
                                  str(row[4]), str(row[5]), opened + interval_ms - 1]
            except (TypeError, ValueError, OverflowError):
                continue
        candles = [unique[key] for key in sorted(unique)]
        if not candles:
            raise RuntimeError("OKX returned no valid completed candles.")
        if now_ms - candles[-1][0] > interval_ms * 2:
            raise RuntimeError("OKX candle history is stale.")
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": "/market/candles", "symbol": symbol,
                                 "count": len(candles), "source": "OKX completed spot candles",
                                 "error": None, "upstream_status": 200})
        return jsonify({"ok": True, "symbol": symbol, "interval": interval, "count": len(candles),
                        "cached": cached, "source": "OKX spot candles", "candles": candles[-limit:]})
    except Exception as exc:
        error = str(exc)[:220]
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": "/market/candles", "symbol": symbol, "error": error})
            retry_after = max(0, int(_cooldown_until - time.monotonic()))
            last_result = dict(_last_result)
        log.warning("Global mum isteği başarısız (%s, %s): %s", symbol, interval, error)
        response = jsonify({"ok": False, "symbol": symbol, "error": error,
                            "upstream_status": last_result.get("upstream_status"),
                            "cooldown_seconds": retry_after})
        if retry_after:
            response.headers["Retry-After"] = str(retry_after)
        return response, 503


@app.get("/v1/tickers")
def tickers():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    try:
        raw, cached = _request("/market/tickers", {"instType": "SPOT"},
                               ("tickers", "SPOT"), TICKER_CACHE_SECONDS)
        now_ms = int(time.time() * 1000)
        result = []
        for row in raw:
            inst_id = str(row.get("instId") or "")
            if not inst_id.endswith("-USDT"):
                continue
            try:
                price = float(row.get("last") or 0)
                quote_volume = float(row.get("volCcy24h") or 0)
                event_ms = int(row.get("ts") or 0)
            except (TypeError, ValueError):
                continue
            if price <= 0 or quote_volume <= 0 or event_ms <= 0 or abs(now_ms - event_ms) > 180_000:
                continue
            result.append({"symbol": inst_id.replace("-", ""), "lastPrice": str(price),
                           "quoteVolume": str(quote_volume), "source": "OKX independent gateway"})
        if not result:
            raise RuntimeError("OKX returned no fresh USDT spot tickers.")
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": "/market/tickers", "symbol": None,
                                 "count": len(result), "source": "OKX 24h USDT spot tickers",
                                 "error": None, "upstream_status": 200})
        return jsonify({"ok": True, "count": len(result), "cached": cached,
                        "source": "OKX spot tickers", "tickers": result})
    except Exception as exc:
        error = str(exc)[:220]
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "endpoint": "/market/tickers", "error": error})
            retry_after = max(0, int(_cooldown_until - time.monotonic()))
            last_result = dict(_last_result)
        log.warning("Global ticker isteği başarısız: %s", error)
        response = jsonify({"ok": False, "error": error,
                            "upstream_status": last_result.get("upstream_status"),
                            "cooldown_seconds": retry_after})
        if retry_after:
            response.headers["Retry-After"] = str(retry_after)
        return response, 503

@app.get("/v1/btcturk-reference-klines")
def btcturk_reference_klines():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    symbol = str(request.args.get("symbol", "")).replace("_", "").upper()
    interval = str(request.args.get("interval", "15m"))
    try:
        limit = int(request.args.get("limit", "120"))
        if not symbol.isalnum() or len(symbol) < 4 or interval != "15m" or not 60 <= limit <= 120:
            raise ValueError("Invalid symbol, interval or limit.")
    except ValueError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    try:
        candles, cached = _fetch_btcturk_reference_klines(symbol, interval, limit)
        return jsonify({"ok": True, "symbol": symbol, "interval": interval,
                        "count": len(candles), "cached": cached,
                        "source": "BtcTurk public 15m candles (reference only)",
                        "venue": "BtcTurk", "reference_only": True,
                        "candles": candles[-limit:]})
    except Exception as exc:
        error = str(exc)[:220]
        with _btcturk_lock:
            _btcturk_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                         "symbol": symbol, "error": error})
        log.warning("BtcTurk reference candle request failed (%s): %s", symbol, error)
        return jsonify({"ok": False, "symbol": symbol, "error": error,
                        "source": "BtcTurk public API", "reference_only": True}), 503


@app.get("/v1/tr-klines")
def tr_klines():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    symbol = str(request.args.get("symbol", "")).replace("_", "").upper()
    interval = str(request.args.get("interval", "15m"))
    try:
        limit = int(request.args.get("limit", "120"))
    except ValueError:
        return jsonify({"ok": False, "error": "invalid limit"}), 400
    if (not symbol.isalnum() or len(symbol) < 4 or len(symbol) > 24
            or interval not in INTERVAL_MS or not 60 <= limit <= 120):
        return jsonify({"ok": False, "error": "invalid symbol, interval or limit"}), 400
    try:
        candles, cached = _fetch_tr_klines(symbol, interval, limit)
        return jsonify({"ok": True, "symbol": symbol, "interval": interval,
                        "count": len(candles), "cached": cached,
                        "source": "Binance TR native candles via independent gateway",
                        "candles": candles[-limit:]})
    except Exception as exc:
        error = str(exc)[:220]
        with _tr_lock:
            _tr_last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                    "symbol": symbol, "error": error})
            retry_after = max(0, int(_tr_cooldown_until - time.monotonic()))
            last_result = dict(_tr_last_result)
        log.warning("Binance TR gateway request failed (%s, %s): %s", symbol, interval, error)
        result = jsonify({"ok": False, "symbol": symbol, "error": error,
                          "upstream_status": last_result.get("upstream_status"),
                          "cooldown_seconds": retry_after})
        if retry_after:
            result.headers["Retry-After"] = str(retry_after)
        return result, 503

