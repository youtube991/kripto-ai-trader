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


def _retry_after(response):
    value = (getattr(response, "headers", {}) or {}).get("Retry-After")
    if not value:
        return 60
    try:
        return max(1, int(float(value)))
    except (TypeError, ValueError):
        try:
            return max(1, int((parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds()))
        except Exception:
            return 60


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
                        "cache_entries": len(_cache), "last_result": dict(_last_result)})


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
