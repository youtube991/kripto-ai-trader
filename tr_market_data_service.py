"""Isolated, read-only Binance TR native candle collector.

Deploy as a separate Frankfurt Render web service. It does not share the
trading app's process, WebSocket clients, database, or rate-limit state.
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
log = logging.getLogger("binance-tr-secondary-gateway")

API_URL = os.getenv("BINANCE_TR_KLINES_URL", "https://api.binance.me/api/v1/klines")
TOKEN = os.getenv("TR_SECONDARY_DATA_SERVICE_TOKEN", "")
MIN_SPACING = max(3.0, float(os.getenv("TR_SECONDARY_MIN_SPACING_SECONDS", "3.0")))
CACHE_SECONDS = max(15, int(os.getenv("TR_SECONDARY_CACHE_SECONDS", "60")))
INTERVAL_MS = {
    "1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000,
    "30m": 1_800_000, "1h": 3_600_000, "2h": 7_200_000,
    "4h": 14_400_000, "6h": 21_600_000, "8h": 28_800_000,
    "12h": 43_200_000, "1d": 86_400_000, "3d": 259_200_000,
    "1w": 604_800_000,
}
_lock = threading.RLock()
_last_call = 0.0
_cooldown_until = 0.0
_cache = {}
_last_result = {
    "at": None, "symbol": None, "interval": None, "count": 0,
    "source": None, "error": None, "upstream_status": None,
}


def _retry_after(response):
    value = (getattr(response, "headers", {}) or {}).get("Retry-After")
    if not value:
        return 900 if response.status_code == 418 else 60
    try:
        return max(1, int(float(value)))
    except (TypeError, ValueError):
        try:
            return max(1, int((parsedate_to_datetime(value) -
                               datetime.now(timezone.utc)).total_seconds()))
        except Exception:
            return 900 if response.status_code == 418 else 60


def _authorized():
    supplied = request.headers.get("Authorization", "")
    return bool(TOKEN) and supplied == "Bearer " + TOKEN


def _normalize_rows(raw_rows, interval):
    now_ms = int(time.time() * 1000)
    interval_ms = INTERVAL_MS[interval]
    unique = {}
    for row in raw_rows:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue
        try:
            opened = int(row[0])
            open_price, high, low, close, volume = map(float, row[1:6])
            close_time = int(row[6]) if len(row) >= 7 else opened + interval_ms - 1
            if (opened <= 0 or opened > now_ms + 5_000
                    or min(open_price, high, low, close) <= 0 or volume < 0
                    or high < max(open_price, close) or low > min(open_price, close)
                    or high < low or close_time > now_ms):
                continue
            unique[opened] = [
                opened, str(row[1]), str(row[2]), str(row[3]),
                str(row[4]), str(row[5]), close_time,
            ]
        except (TypeError, ValueError, OverflowError):
            continue
    candles = [unique[key] for key in sorted(unique)]
    if not candles:
        raise RuntimeError("Binance TR returned no valid completed candles.")
    if now_ms - candles[-1][0] > interval_ms * 2:
        raise RuntimeError("Binance TR candle history is stale.")
    return candles


def _fetch(symbol, interval, limit):
    global _last_call, _cooldown_until
    cache_key = (symbol, interval, limit)
    current = time.monotonic()
    with _lock:
        cached = _cache.get(cache_key)
        if cached and current - cached["at"] <= CACHE_SECONDS:
            return cached["candles"], True
        wait = _cooldown_until - current
        if wait > 0:
            raise RuntimeError(f"Binance TR secondary cooldown active: {int(wait)} seconds.")
        spacing = MIN_SPACING - (current - _last_call)
        if spacing > 0:
            time.sleep(spacing)
        _last_call = time.monotonic()

    try:
        response = requests.get(
            API_URL,
            params={"symbol": symbol, "interval": interval, "limit": limit},
            timeout=15,
        )
    except Exception as exc:
        detail = f"Binance TR secondary connection error: {str(exc)[:150]}"
        with _lock:
            _last_result.update({
                "at": datetime.now(timezone.utc).isoformat(),
                "symbol": symbol, "interval": interval, "error": detail,
                "upstream_status": None,
            })
        raise RuntimeError(detail) from exc

    if response.status_code in (418, 429):
        delay = _retry_after(response)
        with _lock:
            _cooldown_until = max(_cooldown_until, time.monotonic() + delay)
            _last_result.update({
                "at": datetime.now(timezone.utc).isoformat(),
                "symbol": symbol, "interval": interval,
                "error": f"HTTP {response.status_code}; {delay}s cooldown",
                "upstream_status": response.status_code,
            })
        raise RuntimeError(f"Binance TR secondary HTTP {response.status_code}; retry after {delay}s.")
    if response.status_code == 451:
        detail = "Binance TR upstream HTTP 451: request origin is not eligible for this market-data endpoint."
        with _lock:
            _last_result.update({
                "at": datetime.now(timezone.utc).isoformat(),
                "symbol": symbol, "interval": interval, "error": detail,
                "upstream_status": 451,
            })
        raise RuntimeError(detail)

    try:
        response.raise_for_status()
        payload = response.json()
    except Exception as exc:
        detail = f"Binance TR secondary HTTP/JSON error {response.status_code}: {str(getattr(response, 'text', '') or exc)[:160]}"
        with _lock:
            _last_result.update({
                "at": datetime.now(timezone.utc).isoformat(),
                "symbol": symbol, "interval": interval, "error": detail,
                "upstream_status": response.status_code,
            })
        raise RuntimeError(detail) from exc

    if isinstance(payload, list):
        raw_rows = payload
    elif isinstance(payload, dict) and payload.get("code") in (0, "0", None):
        raw_rows = payload.get("data")
    else:
        raw_rows = None
    if not isinstance(raw_rows, list):
        raise RuntimeError("Binance TR returned an invalid kline payload.")

    candles = _normalize_rows(raw_rows, interval)
    with _lock:
        _cache[cache_key] = {"at": time.monotonic(), "candles": candles}
        _last_result.update({
            "at": datetime.now(timezone.utc).isoformat(),
            "symbol": symbol, "interval": interval, "count": len(candles),
            "source": "Binance TR native REST (secondary Frankfurt collector)",
            "error": None, "upstream_status": response.status_code,
        })
    return candles, False


@app.get("/")
def root():
    return jsonify({"ok": True, "service": "binance-tr-secondary-gateway"})


@app.get("/health")
def health():
    with _lock:
        return jsonify({
            "ok": True,
            "service": "binance-tr-secondary-gateway",
            "token_configured": bool(TOKEN),
            "cooldown_seconds": max(0, int(_cooldown_until - time.monotonic())),
            "cache_entries": len(_cache),
            "last_result": dict(_last_result),
        })


@app.get("/v1/tr-klines")
def tr_klines():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401

    # Binance TR has valid short symbols such as STRY (S/TRY); do not
    # incorrectly reject symbols merely because they contain fewer than 5 chars.
    symbol = str(request.args.get("symbol", "")).replace("_", "").upper()
    interval = str(request.args.get("interval", "15m"))
    try:
        limit = int(request.args.get("limit", "120"))
    except ValueError:
        return jsonify({"ok": False, "error": "invalid limit"}), 400
    if (not symbol.isalnum() or len(symbol) < 4 or len(symbol) > 24
            or interval not in INTERVAL_MS or not 1 <= limit <= 120):
        return jsonify({"ok": False, "error": "invalid symbol, interval or limit"}), 400

    try:
        candles, cached = _fetch(symbol, interval, limit)
        return jsonify({
            "ok": True, "symbol": symbol, "interval": interval,
            "count": len(candles), "cached": cached,
            "source": "Binance TR native REST (secondary Frankfurt collector)",
            "candles": candles[-limit:],
        })
    except Exception as exc:
        error = str(exc)[:220]
        with _lock:
            retry_after = max(0, int(_cooldown_until - time.monotonic()))
            status = _last_result.get("upstream_status")
        result = jsonify({
            "ok": False, "symbol": symbol, "error": error,
            "upstream_status": status, "cooldown_seconds": retry_after,
        })
        if retry_after:
            result.headers["Retry-After"] = str(retry_after)
        log.warning("Binance TR secondary request failed (%s, %s): %s",
                    symbol, interval, error)
        return result, 503
