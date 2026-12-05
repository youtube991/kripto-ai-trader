"""Isolated Binance TR market-data gateway.

This service is intended to run in a separate Render region from the trading app.
It only relays public, exchange-native Binance TR candles; it never places orders.
"""
import os
import re
import time
import threading
import logging
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
log = logging.getLogger("binance-tr-data-gateway")
API_URL = os.getenv("BINANCE_TR_KLINES_URL", "https://api.binance.me/api/v1/klines")
TOKEN = os.getenv("TR_DATA_SERVICE_TOKEN", "")
MIN_SPACING = max(2.0, float(os.getenv("TR_DATA_MIN_REQUEST_SPACING_SECONDS", "3")))
CACHE_TTL = max(15, int(os.getenv("TR_DATA_CACHE_SECONDS", "60")))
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
_last_result = {"at": None, "symbol": None, "count": 0, "source": None, "error": None}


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


def _validate_rows(rows, interval):
    now_ms = int(time.time() * 1000)
    interval_ms = INTERVAL_MS[interval]
    unique = {}
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue
        try:
            opened = int(row[0])
            o, h, low, close, volume = map(float, row[1:6])
            # Binance TR commonly returns compact six-field rows. In that
            # format the close timestamp is implicit in the requested interval.
            close_time = int(row[6]) if len(row) >= 7 else opened + interval_ms - 1
            if (opened <= 0 or opened > now_ms + 5000 or min(o, h, low, close) <= 0
                    or volume < 0 or h < max(o, close) or low > min(o, close) or h < low):
                continue
            # Binance TR REST returns closeTime in field 6; accept only bars whose
            # close timestamp has passed. Keep the original Binance kline shape.
            if close_time > now_ms:
                continue
            unique[opened] = [opened, str(row[1]), str(row[2]), str(row[3]),
                              str(row[4]), str(row[5]), close_time]
        except (TypeError, ValueError, OverflowError):
            continue
    result = [unique[key] for key in sorted(unique)]
    if not result:
        raise RuntimeError("Binance TR geçerli ve kapanmış mum döndürmedi.")
    if now_ms - result[-1][0] > interval_ms * 2:
        raise RuntimeError("Binance TR mum geçmişi güncel değil.")
    return result


def fetch_klines(symbol, interval, limit):
    global _last_call, _cooldown_until
    key = (symbol, interval, limit)
    now_mono = time.monotonic()
    with _lock:
        cached = _cache.get(key)
        if cached and now_mono - cached["at"] < CACHE_TTL:
            return cached["rows"], True
        wait = _cooldown_until - now_mono
        if wait > 0:
            raise RuntimeError(f"Binance TR IP bekleme süresi sürüyor: {int(wait)} saniye.")
        spacing = MIN_SPACING - (now_mono - _last_call)
        if spacing > 0:
            time.sleep(spacing)
        _last_call = time.monotonic()
    try:
        response = requests.get(API_URL, params={"symbol": symbol, "interval": interval, "limit": limit}, timeout=15)
    except Exception as exc:
        detail = f"upstream connection error: {str(exc)[:160]}"
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "symbol": symbol, "error": detail, "upstream_status": None})
        log.warning("Binance TR upstream bağlantı hatası (%s): %s", symbol, detail)
        raise RuntimeError(detail) from exc
    if response.status_code in (418, 429):
        delay = _retry_after(response)
        with _lock:
            _cooldown_until = max(_cooldown_until, time.monotonic() + delay)
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "symbol": symbol, "error": f"HTTP {response.status_code}; {delay}s cooldown",
                                 "upstream_status": response.status_code})
        log.warning("Binance TR upstream HTTP %s (%s); %ss bekleme.", response.status_code, symbol, delay)
        raise RuntimeError(f"Binance TR upstream HTTP {response.status_code}; {delay} saniye bekleniyor.")
    try:
        response.raise_for_status()
    except requests.HTTPError as exc:
        body = str(getattr(response, "text", "") or "")[:180]
        detail = f"upstream HTTP {response.status_code}: {body}"
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "symbol": symbol, "error": detail,
                                 "upstream_status": response.status_code})
        log.warning("Binance TR upstream yanıtı başarısız (%s): %s", symbol, detail)
        raise RuntimeError(detail) from exc
    try:
        payload = response.json()
    except Exception as exc:
        detail = f"upstream JSON parse error: {str(exc)[:120]}"
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "symbol": symbol, "error": detail, "upstream_status": response.status_code})
        raise RuntimeError(detail) from exc
    # Binance TR endpoints have returned both a raw kline array and the
    # {code, data} envelope. Accept both documented-in-practice shapes.
    if isinstance(payload, list):
        data = payload
    elif isinstance(payload, dict):
        if payload.get("code") not in (0, "0", None):
            raise RuntimeError("Binance TR API yanıt kodu geçersiz.")
        data = payload.get("data")
    else:
        raise RuntimeError("Binance TR API mum yanıtı beklenmeyen formatta.")
    if not isinstance(data, list):
        raise RuntimeError("Binance TR API mum yanıtı liste değil.")
    rows = _validate_rows(data, interval)
    with _lock:
        _cache[key] = {"at": time.monotonic(), "rows": rows}
        _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                             "symbol": symbol, "count": len(rows),
                             "source": "Binance TR REST / isolated collector", "error": None,
                             "upstream_status": response.status_code})
    return rows, False


def _authorized():
    supplied = request.headers.get("Authorization", "")
    return bool(TOKEN) and supplied == "Bearer " + TOKEN


@app.route("/", methods=["GET", "HEAD"])
def root():
    # Render's default service probe checks the root path unless configured
    # otherwise; return a healthy response instead of a misleading 404.
    return jsonify({"ok": True, "service": "isolated-binance-tr-market-data"})


@app.get("/health")
def health():
    with _lock:
        return jsonify({
            "ok": True,
            "service": "isolated-binance-tr-market-data",
            "token_configured": bool(TOKEN),
            "cooldown_seconds": max(0, int(_cooldown_until - time.monotonic())),
            "last_result": dict(_last_result),
        })


@app.get("/v1/klines")
def klines():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    symbol = str(request.args.get("symbol", "")).replace("_", "").upper()
    interval = str(request.args.get("interval", "15m"))
    try:
        limit = int(request.args.get("limit", "120"))
    except ValueError:
        return jsonify({"ok": False, "error": "invalid limit"}), 400
    if not re.fullmatch(r"[A-Z0-9]{4,24}", symbol) or interval not in INTERVAL_MS or not 60 <= limit <= 120:
        return jsonify({"ok": False, "error": "invalid symbol, interval or limit"}), 400
    try:
        rows, cached = fetch_klines(symbol, interval, limit)
        return jsonify({"ok": True, "symbol": symbol, "interval": interval,
                        "count": len(rows), "cached": cached,
                        "source": "Binance TR native market data", "candles": rows[-limit:]})
    except Exception as exc:
        error = str(exc)[:220]
        with _lock:
            _last_result.update({"at": datetime.now(timezone.utc).isoformat(),
                                 "symbol": symbol, "error": error})
            retry_after = max(0, int(_cooldown_until - time.monotonic()))
            last_result = dict(_last_result)
        log.warning("TR veri isteği başarısız (%s, %s): %s", symbol, interval, error)
        response = jsonify({"ok": False, "symbol": symbol, "error": error,
                            "upstream_status": last_result.get("upstream_status"),
                            "cooldown_seconds": retry_after})
        if retry_after:
            response.headers["Retry-After"] = str(retry_after)
        return response, 503
