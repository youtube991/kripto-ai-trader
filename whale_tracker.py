"""Public-market whale-scale trade monitor (no account credentials required).

This module detects unusually large taker executions from public Binance Spot
aggregate-trade streams. It does NOT identify the beneficial owner or prove a
wallet belongs to a whale. Global USDT and Binance TR TRY notional are kept
separate; no FX conversion is fabricated.
"""
import json
import logging
import os
import threading
import time
from collections import defaultdict, deque
from datetime import datetime, timezone

try:
    import websocket
except Exception:
    websocket = None

log = logging.getLogger("kripto-ai-trader.whales")

GLOBAL_WS = os.getenv("WHALE_GLOBAL_WS_URL", "wss://stream.binance.com:9443/stream")
TR_WS = os.getenv("WHALE_TR_WS_URL", "wss://stream-cloud.binance.tr/stream")
GLOBAL_SYMBOLS = [
    x.strip().upper() for x in os.getenv(
        "WHALE_GLOBAL_SYMBOLS",
        "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT,DOGEUSDT,ADAUSDT,AVAXUSDT,LINKUSDT,WLDUSDT,EIGENUSDT"
    ).split(",") if x.strip()
]
TR_SYMBOLS = [
    x.strip().replace("_", "").upper() for x in os.getenv(
        "WHALE_TR_SYMBOLS", "BTCTRY,ETHTRY,BNBTRY,XRPTRY,SOLTRY"
    ).split(",") if x.strip()
]
GLOBAL_MIN_NOTIONAL = max(1000.0, float(os.getenv("WHALE_MIN_NOTIONAL_USDT", "100000")))
TR_MIN_NOTIONAL = max(10000.0, float(os.getenv("WHALE_MIN_NOTIONAL_TRY", "2000000")))
MAX_EVENTS = 120
_events = deque(maxlen=MAX_EVENTS)
_rollups = defaultdict(lambda: deque())
_rollup_totals = defaultdict(lambda: {"BUY": 0.0, "SELL": 0.0})
_lock = threading.RLock()
_started = False
_connections = {"global": False, "tr": False}
_last_message = {"global": None, "tr": None}
_last_error = {"global": None, "tr": None}
_threads = []


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _handle_trade(venue, payload):
    if not isinstance(payload, dict) or payload.get("e") != "aggTrade":
        return
    try:
        symbol = str(payload["s"]).replace("_", "").upper()
        price = float(payload["p"])
        qty = float(payload["q"])
        timestamp = int(payload.get("T") or payload.get("E") or time.time() * 1000)
        trade_id = str(payload.get("a", payload.get("t", "")))
        notional = price * qty
        if notional <= 0:
            return
    except (KeyError, TypeError, ValueError, OverflowError):
        return

    # m=true means buyer was maker, therefore the aggressive taker was selling.
    side = "SELL" if bool(payload.get("m")) else "BUY"
    quote = "USDT" if venue == "global" else "TRY"
    threshold = GLOBAL_MIN_NOTIONAL if venue == "global" else TR_MIN_NOTIONAL
    key = venue + ":" + symbol
    now_mono = time.monotonic()
    event = None
    with _lock:
        _last_message[venue] = _now()
        bucket = _rollups[key]
        totals = _rollup_totals[key]
        bucket.append((now_mono, side, notional))
        totals[side] += notional
        while bucket and now_mono - bucket[0][0] > 60:
            _, expired_side, expired_value = bucket.popleft()
            totals[expired_side] = max(0.0, totals[expired_side] - expired_value)
        buys = totals["BUY"]
        sells = totals["SELL"]
        if notional >= threshold:
            event = {
                "id": venue + ":" + symbol + ":" + trade_id,
                "venue": "Binance Global" if venue == "global" else "Binance TR",
                "market": venue,
                "symbol": symbol,
                "side": side,
                "price": price,
                "quantity": qty,
                "notional": round(notional, 2),
                "quote_asset": quote,
                "time": datetime.fromtimestamp(timestamp / 1000, timezone.utc).isoformat(timespec="seconds"),
                "threshold": threshold,
                "buy_volume_1m": round(buys, 2),
                "sell_volume_1m": round(sells, 2),
                "net_taker_flow_1m": round(buys - sells, 2),
                "source": "Binance public Spot aggTrade",
                "interpretation": "Agresif alıcı" if side == "BUY" else "Agresif satıcı",
            }
            _events.appendleft(event)


def _run(venue, url, symbols):
    if websocket is None or not symbols:
        with _lock:
            _last_error[venue] = "websocket-client paketi yok veya izlenecek parite tanımlı değil."
        return
    streams = "/".join(symbol.lower() + "@aggTrade" for symbol in symbols)
    target = url + "?streams=" + streams
    delay = 3
    while True:
        app = None
        try:
            def on_open(ws):
                nonlocal delay
                delay = 3
                with _lock:
                    _connections[venue] = True
                    _last_error[venue] = None
                log.info("Whale tape %s bağlandı (%s parite).", venue, len(symbols))

            def on_message(ws, raw):
                try:
                    packet = json.loads(raw)
                    payload = packet.get("data", packet) if isinstance(packet, dict) else packet
                    _handle_trade(venue, payload)
                except Exception as exc:
                    log.debug("Whale tape mesajı çözümlenemedi (%s): %s", venue, exc)

            def on_error(ws, error):
                with _lock:
                    _last_error[venue] = str(error)[:180]
                log.warning("Whale tape %s WebSocket hatası: %s", venue, error)

            def on_close(ws, code, message):
                with _lock:
                    _connections[venue] = False

            app = websocket.WebSocketApp(target, on_open=on_open, on_message=on_message,
                                         on_error=on_error, on_close=on_close)
            app.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as exc:
            with _lock:
                _connections[venue] = False
                _last_error[venue] = str(exc)[:180]
            log.exception("Whale tape %s bağlantı döngüsü başarısız", venue)
        finally:
            with _lock:
                _connections[venue] = False
        time.sleep(delay)
        delay = min(delay * 2, 45)


def start():
    global _started
    with _lock:
        if _started:
            return
        _started = True
    for venue, url, symbols in (
        ("global", GLOBAL_WS, GLOBAL_SYMBOLS),
        ("tr", TR_WS, TR_SYMBOLS),
    ):
        thread = threading.Thread(target=_run, args=(venue, url, symbols),
                                  daemon=True, name="whale-tape-" + venue)
        thread.start()
        _threads.append(thread)


def snapshot():
    now_mono = time.monotonic()
    with _lock:
        recent = []
        for event in list(_events):
            item = dict(event)
            try:
                age = max(0, time.time() - datetime.fromisoformat(item["time"]).timestamp())
            except Exception:
                age = None
            item["age_seconds"] = round(age, 1) if age is not None else None
            recent.append(item)
        flow = []
        for key, bucket in list(_rollups.items()):
            totals = _rollup_totals[key]
            while bucket and now_mono - bucket[0][0] > 60:
                _, expired_side, expired_value = bucket.popleft()
                totals[expired_side] = max(0.0, totals[expired_side] - expired_value)
            buys = totals["BUY"]
            sells = totals["SELL"]
            venue, symbol = key.split(":", 1)
            flow.append({
                "market": venue, "venue": "Binance Global" if venue == "global" else "Binance TR",
                "symbol": symbol, "quote_asset": "USDT" if venue == "global" else "TRY",
                "buy_volume_1m": round(buys, 2), "sell_volume_1m": round(sells, 2),
                "net_taker_flow_1m": round(buys - sells, 2),
                "dominant_side": "BUY" if buys > sells else ("SELL" if sells > buys else "NEUTRAL"),
            })
        flow.sort(key=lambda x: abs(x["net_taker_flow_1m"]), reverse=True)
        return {
            "enabled": websocket is not None,
            "connections": dict(_connections),
            "last_message": dict(_last_message),
            "errors": dict(_last_error),
            "thresholds": {"global_usdt": GLOBAL_MIN_NOTIONAL, "tr_try": TR_MIN_NOTIONAL},
            "events": recent[:MAX_EVENTS],
            "flow_1m": flow[:30],
            "event_count": len(_events),
            "source_note": (
                "Bunlar herkese açık borsa işlemlerindeki büyük taker emirleridir; "
                "cüzdan sahibi/kurumsal kimliği tespit etmez. Global USDT ve TR TRY hacimleri "
                "birbirine çevrilmeden ayrı gösterilir."
            ),
        }
