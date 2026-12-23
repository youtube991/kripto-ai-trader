import os, time, threading, sqlite3, logging, secrets, json, hmac, hashlib, struct, zlib
from urllib.parse import urlencode
from datetime import datetime, timezone, timedelta
from functools import wraps
from flask import Flask, jsonify, request, render_template, redirect, url_for, session, flash, Response
import requests
import ai_engine
import opportunity_engine
import simulated_order_engine
import whale_tracker

try:
    import websocket
except Exception:
    websocket = None

try:
    import ccxt
except Exception:
    ccxt = None

APP_SECRET = os.getenv("APP_SECRET") or secrets.token_urlsafe(48)
DB_PATH = os.getenv("DB_PATH", "trader.db")
DATABASE_URL = os.getenv("DATABASE_URL", "").replace("postgres://", "postgresql://", 1)
SCAN_INTERVAL = max(60, int(os.getenv("SCAN_INTERVAL_SECONDS", "300")))
FAST_SCAN_INTERVAL = max(10, min(15, int(os.getenv("FAST_SCAN_INTERVAL_SECONDS", "10"))))
POSITION_CHECK_INTERVAL = max(15, int(os.getenv("POSITION_CHECK_INTERVAL_SECONDS", "15")))
MAX_POSITIONS = min(10, max(1, int(os.getenv("MAX_POSITIONS", "3"))))
RISK_PER_TRADE = min(0.02, max(0.0025, float(os.getenv("RISK_PER_TRADE", "0.01"))))
MAX_DAILY_LOSS = min(0.10, max(0.01, float(os.getenv("MAX_DAILY_LOSS", "0.03"))))
PAPER_START_BALANCE = max(100.0, float(os.getenv("PAPER_START_BALANCE", "1000")))
TRADING_FEE_RATE = min(0.005, max(0.0, float(os.getenv("TRADING_FEE_RATE", "0.001"))))
SIMULATED_SLIPPAGE = min(0.005, max(0.0, float(os.getenv("SIMULATED_SLIPPAGE", "0.0005"))))
TRAILING_STOP_ENABLED = os.getenv("TRAILING_STOP_ENABLED", "true").lower() == "true"
MAX_HOLD_HOURS = min(168, max(1, int(os.getenv("MAX_HOLD_HOURS", "48"))))
ALLOW_LIVE = os.getenv("ALLOW_LIVE_TRADING", "false").lower() == "true"
API_KEY = os.getenv("BINANCE_API_KEY", "")
API_SECRET = os.getenv("BINANCE_API_SECRET", "")
BINANCE_TR_API_KEY = os.getenv("BINANCE_TR_API_KEY", "")
BINANCE_TR_API_SECRET = os.getenv("BINANCE_TR_API_SECRET", "")
# Binance TR has no documented endpoint to inspect API-key scopes.
BINANCE_TR_READ_ONLY_CONFIRMED = os.getenv("BINANCE_TR_READ_ONLY_CONFIRMED", "false").lower() == "true"
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "")
BASE_URL = os.getenv("BINANCE_MARKET_DATA_URL", "https://data-api.binance.vision")
BINANCE_TR_PUBLIC_SYMBOLS_URL = "https://www.binance.tr/open/v1/common/symbols"
BINANCE_TR_KLINES_URL = "https://api.binance.me/api/v1/klines"
tr_symbols_cache = {"ts": 0.0, "symbols": []}
tr_symbols_lock = threading.RLock()
# Binance TR has a separate public API host and its own cooldown/spacing.
tr_api_lock = threading.RLock()
tr_api_last_call = 0.0
tr_api_backoff_until = 0.0
tr_klines_cache = {}
tr_klines_cache_lock = threading.RLock()
# Position-only quote cache; isolated from scanner snapshots and short-lived by design.
tr_symbol_price_cache = {}
tr_symbol_price_cache_lock = threading.RLock()
TR_API_MIN_SPACING = max(1.5, float(os.getenv("BINANCE_TR_MIN_REQUEST_SPACING_SECONDS", "2.0")))
TR_KLINES_CACHE_SECONDS = max(60, int(os.getenv("BINANCE_TR_KLINES_CACHE_SECONDS", "300")))
# Subscribe more than a handful of liquid TR markets so candle history warms in parallel.
# Keep at least ten liquid TR markets in the candle stream; cap at twenty to avoid oversized combined-stream URLs.
TR_KLINE_SUBSCRIPTION_LIMIT = max(10, min(20, int(os.getenv("TR_KLINE_SUBSCRIPTION_LIMIT", "20"))))
TR_WS_URL = os.getenv("BINANCE_TR_WS_URL", "wss://stream-cloud.binance.tr/ws/!miniTicker@arr")
GLOBAL_WS_URL = os.getenv("BINANCE_GLOBAL_WS_URL", "wss://stream.binance.com:9443/ws/!miniTicker@arr")
global_ws_prices = {}
global_ws_prices_lock = threading.RLock()
global_radar_history = {}
global_radar_history_lock = threading.RLock()
global_ws_thread_lock = threading.RLock()
global_ws_thread_started = False
global_ws_connected = False
global_ws_last_message_at = None
global_ws_last_event_at = None
global_ws_total_messages = 0
tr_ws_prices = {}
tr_ws_prices_lock = threading.RLock()
tr_ws_thread_lock = threading.RLock()
tr_ws_thread_started = False
tr_ws_connected = False
tr_ws_last_message_at = None
tr_ws_last_event_at = None
tr_ws_total_messages = 0
tr_ws_last_message_symbol_count = 0
# Dedicated top-of-book stream for open TR paper positions; isolated from scanner feeds.
tr_position_book_prices = {}
tr_position_book_lock = threading.RLock()
tr_position_book_symbols = set()
tr_position_book_client = None
tr_position_book_connected = False
tr_position_book_thread_started = False
tr_position_book_manager_started = False
TR_WS_KLINE_BASE_URL = os.getenv("BINANCE_TR_KLINE_WS_URL", "wss://stream-cloud.binance.tr/stream")
tr_ws_klines = {}
tr_ws_klines_lock = threading.RLock()
tr_ws_kline_symbols = set()
tr_ws_kline_connected = False
tr_ws_kline_last_message_at = None
tr_ws_kline_last_message_monotonic = 0.0
tr_ws_kline_total_messages = 0
tr_ws_kline_symbol_last_message_monotonic = {}
tr_ws_kline_thread_started = False
tr_ws_kline_thread_lock = threading.RLock()
tr_backfill_attempted = set()
tr_backfill_lock = threading.RLock()

app = Flask(__name__)
app.secret_key = APP_SECRET
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE="Lax", SESSION_COOKIE_SECURE=True)

@app.context_processor
def inject_csrf_token():
    def csrf_token():
        token = session.get("_csrf_token")
        if not token:
            token = secrets.token_urlsafe(32)
            session["_csrf_token"] = token
        return token
    return {"csrf_token": csrf_token}

@app.before_request
def csrf_protect():
    if request.method == "POST":
        expected = session.get("_csrf_token")
        supplied = request.form.get("csrf_token", "")
        if not expected or not supplied or not secrets.compare_digest(expected, supplied):
            return ("İstek doğrulanamadı. Sayfayı yenileyip tekrar deneyin.", 400)

@app.before_request
def protect_dashboard():
    # Public PWA shell assets contain no account or trading data.
    if (request.path in ("/health", "/manifest.webmanifest", "/app-icon.svg", "/sw.js")
            or (request.path.startswith("/app-icon-") and request.path.endswith(".png"))):
        return None
    if not DASHBOARD_PASSWORD:
        return ("Dashboard password is not configured. Set DASHBOARD_PASSWORD in server environment.", 503)
    auth = request.authorization
    if not auth or not secrets.compare_digest(auth.password or "", DASHBOARD_PASSWORD):
        return ("Giriş gerekli", 401, {"WWW-Authenticate": 'Basic realm="Kripto AI Trader"'})

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("kripto-ai-trader")

state = {"running": False, "mode": "paper", "last_scan": None, "market_status": "Hazır",
         "signals": [], "fast_signals": [], "fast_volume_signals": [], "fast_momentum_signals": [], "fast_early_signals": [], "opportunity_signals": [], "opportunity_ai_status": "Açıklanabilir çok faktörlü skor aktif; eğitilmiş model olasılığı henüz bağlı değil.", "last_fast_scan": None, "fast_scan_error": None, "scan_error": None,
         "tr_signals": [], "tr_last_scan": None, "tr_scan_error": None, "thread_started": False}
lock = threading.RLock()
price_cache = {"ts": 0.0, "prices": {}, "updated_at": None,
               "ticker_ts": 0.0, "ticker_prices": {}}
position_price_cache = {}
position_price_lock = threading.RLock()
market_data_sources = {}
public_api_lock = threading.RLock()
public_api_last_call = 0.0
public_api_backoff_until = 0.0
ticker_24h_cache = {"ts": 0.0, "data": []}
ticker_24h_cache_lock = threading.RLock()
okx_request_lock = threading.RLock()
okx_last_call = 0.0
okx_backoff_until = 0.0
okx_response_cache = {}
OKX_MIN_REQUEST_SPACING = max(0.12, float(os.getenv("OKX_MIN_REQUEST_SPACING_SECONDS", "0.12")))
position_candle_check = {}
ai_training_lock = threading.RLock()
ai_training_state = {"running": False, "started_at": None, "finished_at": None, "result": None, "error": None}

class PostgresCompat:
    def __init__(self):
        import psycopg
        from psycopg.rows import dict_row
        self.con = psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=15)
    def __enter__(self):
        return self
    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None: self.con.commit()
            else: self.con.rollback()
        finally:
            self.con.close()
    def execute(self, sql, params=()):
        return self.con.execute(sql.replace("?", "%s"), params)

def db():
    if DATABASE_URL:
        return PostgresCompat()
    con = sqlite3.connect(DB_PATH, timeout=20)
    con.row_factory = sqlite3.Row
    return con

def init_db():
    if DATABASE_URL:
        with db() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS trades (
                id BIGSERIAL PRIMARY KEY, symbol TEXT NOT NULL, side TEXT NOT NULL,
                entry DOUBLE PRECISION NOT NULL, exit DOUBLE PRECISION, amount DOUBLE PRECISION NOT NULL,
                stop DOUBLE PRECISION, target DOUBLE PRECISION, pnl DOUBLE PRECISION DEFAULT 0,
                status TEXT NOT NULL, mode TEXT NOT NULL, opened_at TEXT NOT NULL, closed_at TEXT, reason TEXT)""")
            c.execute("""CREATE TABLE IF NOT EXISTS equity (
                id BIGSERIAL PRIMARY KEY, ts TEXT NOT NULL, balance DOUBLE PRECISION NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS market_candles (
                symbol TEXT NOT NULL, interval TEXT NOT NULL, open_time BIGINT NOT NULL,
                open DOUBLE PRECISION NOT NULL, high DOUBLE PRECISION NOT NULL,
                low DOUBLE PRECISION NOT NULL, close DOUBLE PRECISION NOT NULL,
                volume DOUBLE PRECISION NOT NULL, closed BOOLEAN NOT NULL DEFAULT TRUE,
                PRIMARY KEY(symbol, interval, open_time))""")
            for name, typ in [("high_water","DOUBLE PRECISION"),("trailing_stop","DOUBLE PRECISION"),("entry_fee","DOUBLE PRECISION DEFAULT 0"),("exit_fee","DOUBLE PRECISION DEFAULT 0"),("entry_order_id","TEXT"),("exit_order_id","TEXT"),("last_checked_at","TEXT"),("peak_pnl_pct","DOUBLE PRECISION DEFAULT 0"),("exchange","TEXT NOT NULL DEFAULT 'global'"),("quote_asset","TEXT NOT NULL DEFAULT 'USDT'")]:
                c.execute(f"ALTER TABLE trades ADD COLUMN IF NOT EXISTS {name} {typ}")
            c.execute("CREATE INDEX IF NOT EXISTS idx_trades_portfolio_status ON trades(exchange,quote_asset,status)")
        # Migrate any SQLite history still present on the service's local disk.
        if os.path.exists(DB_PATH):
            try:
                src = sqlite3.connect(DB_PATH, timeout=10)
                src.row_factory = sqlite3.Row
                tables = {r[0] for r in src.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                with db() as dst:
                    if "settings" in tables:
                        for row in src.execute("SELECT key,value FROM settings"):
                            dst.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO NOTHING", (row["key"], row["value"]))
                    if "trades" in tables:
                        for row in src.execute("SELECT * FROM trades"):
                            dst.execute("""INSERT INTO trades(id,symbol,side,entry,exit,amount,stop,target,pnl,status,mode,opened_at,closed_at,reason)
                                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING""",
                                tuple(row[k] for k in ("id","symbol","side","entry","exit","amount","stop","target","pnl","status","mode","opened_at","closed_at","reason")))
                    if "equity" in tables:
                        for row in src.execute("SELECT * FROM equity"):
                            dst.execute("INSERT INTO equity(id,ts,balance) VALUES(?,?,?) ON CONFLICT(id) DO NOTHING", (row["id"],row["ts"],row["balance"]))
                    dst.execute("SELECT setval(pg_get_serial_sequence('trades','id'), GREATEST(COALESCE((SELECT MAX(id) FROM trades),1),1), true)")
                    dst.execute("SELECT setval(pg_get_serial_sequence('equity','id'), GREATEST(COALESCE((SELECT MAX(id) FROM equity),1),1), true)")
                src.close()
                log.info("SQLite geçmişi PostgreSQL'e aktarıldı (varsa).")
            except Exception:
                log.exception("SQLite geçmişi aktarılırken hata oluştu.")
    else:
        with db() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, side TEXT NOT NULL,
                entry REAL NOT NULL, exit REAL, amount REAL NOT NULL, stop REAL, target REAL,
                pnl REAL DEFAULT 0, status TEXT NOT NULL, mode TEXT NOT NULL,
                opened_at TEXT NOT NULL, closed_at TEXT, reason TEXT)""")
            c.execute("""CREATE TABLE IF NOT EXISTS equity (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, balance REAL NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS market_candles (
                symbol TEXT NOT NULL, interval TEXT NOT NULL, open_time INTEGER NOT NULL,
                open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                close REAL NOT NULL, volume REAL NOT NULL, closed INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY(symbol, interval, open_time))""")
            existing = {row["name"] for row in c.execute("PRAGMA table_info(trades)").fetchall()}
            for name, typ in [("high_water","REAL"),("trailing_stop","REAL"),("entry_fee","REAL DEFAULT 0"),("exit_fee","REAL DEFAULT 0"),("entry_order_id","TEXT"),("exit_order_id","TEXT"),("last_checked_at","TEXT"),("peak_pnl_pct","REAL DEFAULT 0"),("exchange","TEXT NOT NULL DEFAULT 'global'"),("quote_asset","TEXT NOT NULL DEFAULT 'USDT'")]:
                if name not in existing:
                    c.execute(f"ALTER TABLE trades ADD COLUMN {name} {typ}")
            c.execute("CREATE INDEX IF NOT EXISTS idx_trades_portfolio_status ON trades(exchange,quote_asset,status)")
    if not setting("paper_balance"):
        set_setting("paper_balance", str(PAPER_START_BALANCE))
    for exchange_name, quote in (("global","USDT"),("tr","USDT"),("tr","TRY")):
        key = f"paper_balance_{exchange_name}_{quote}"
        if not setting(key):
            initial = setting("paper_balance", str(PAPER_START_BALANCE)) if exchange_name == "global" and quote == "USDT" else str(PAPER_START_BALANCE)
            set_setting(key, initial)
    if not setting("bot_enabled"):
        set_setting("bot_enabled", "0")

def setting(key, default=None):
    with db() as c:
        r = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return r["value"] if r else default

def set_setting(key, value):
    with db() as c:
        c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                  (key, str(value)))

def now():
    return datetime.now(timezone.utc).isoformat()

def retry_after_seconds(response, default_seconds):
    """Honor both numeric and HTTP-date Retry-After values."""
    value = (getattr(response, "headers", {}) or {}).get("Retry-After")
    if not value:
        return default_seconds
    try:
        return max(1, int(float(value)))
    except (TypeError, ValueError):
        try:
            from email.utils import parsedate_to_datetime
            retry_at = parsedate_to_datetime(value)
            return max(1, int((retry_at - datetime.now(timezone.utc)).total_seconds()))
        except Exception:
            return default_seconds


def okx_public_get(path, params=None):
    """Rate-limited, short-cache OKX public market-data adapter."""
    global okx_last_call, okx_backoff_until
    params = params or {}
    cache_key = (path, json.dumps(params, sort_keys=True, separators=(",", ":")))
    current = time.monotonic()
    with okx_request_lock:
        cached = okx_response_cache.get(cache_key)
        ttl = 8 if path.endswith("/tickers") else 5
        if cached and current - cached["ts"] <= ttl:
            return cached["data"]
        wait = okx_backoff_until - current
        if wait > 0:
            raise RuntimeError(f"OKX API güvenli beklemede: {int(wait)} saniye.")
        spacing = OKX_MIN_REQUEST_SPACING - (current - okx_last_call)
        if spacing > 0:
            time.sleep(spacing)
        okx_last_call = time.monotonic()
    response = requests.get("https://www.okx.com/api/v5" + path, params=params, timeout=15)
    if response.status_code in (418, 429):
        delay = retry_after_seconds(response, 60)
        with okx_request_lock:
            okx_backoff_until = max(okx_backoff_until, time.monotonic() + delay)
        raise RuntimeError(f"OKX hız sınırı HTTP {response.status_code}; {delay} saniye bekleniyor.")
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        raise RuntimeError("OKX piyasa verisi geçerli yanıt vermedi")
    data = payload.get("data") or []
    if not isinstance(data, list):
        raise RuntimeError("OKX piyasa verisi liste biçiminde değil")
    with okx_request_lock:
        okx_response_cache[cache_key] = {"ts": time.monotonic(), "data": data}
    return data


INTERVAL_MILLISECONDS = {
    "1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000,
    "30m": 1_800_000, "1h": 3_600_000, "2h": 7_200_000,
    "4h": 14_400_000, "6h": 21_600_000, "8h": 28_800_000,
    "12h": 43_200_000, "1d": 86_400_000, "3d": 259_200_000,
    "1w": 604_800_000
}


def is_fresh_market_event(event_ms, max_age_seconds=30, future_tolerance_seconds=5):
    now_ms = int(time.time() * 1000)
    return now_ms - max_age_seconds * 1000 <= int(event_ms) <= now_ms + future_tolerance_seconds * 1000


def normalize_market_klines(rows, source, interval):
    """Validate, de-duplicate, sort and freshness-check exchange candles."""
    interval_ms = INTERVAL_MILLISECONDS.get(interval)
    if not interval_ms:
        raise RuntimeError("Desteklenmeyen mum aralığı.")
    now_ms = int(time.time() * 1000)
    by_open_time = {}
    for raw in rows or []:
        if not isinstance(raw, (list, tuple)) or len(raw) < 6:
            continue
        try:
            open_time = int(raw[0])
            values = [float(raw[i]) for i in range(1, 6)]
            open_price, high, low, close, volume = values
            if (open_time <= 0 or open_time > now_ms + 5_000
                    or min(open_price, high, low, close) <= 0 or volume < 0
                    or high < max(open_price, close) or low > min(open_price, close)
                    or high < low):
                continue
            if source == "OKX" and len(raw) >= 9:
                closed = str(raw[8]) == "1"
            elif len(raw) >= 7:
                closed = int(raw[6]) < now_ms
            else:
                closed = open_time < (now_ms // interval_ms) * interval_ms
            by_open_time[open_time] = [
                open_time, str(raw[1]), str(raw[2]), str(raw[3]),
                str(raw[4]), str(raw[5]), bool(closed)
            ]
        except (TypeError, ValueError, OverflowError):
            continue
    normalized = [by_open_time[key] for key in sorted(by_open_time)]
    if not normalized:
        raise RuntimeError(f"{source} geçerli mum verisi döndürmedi.")
    latest_open = normalized[-1][0]
    if now_ms - latest_open > interval_ms * 2:
        raise RuntimeError(f"{source} mum verisi güncel değil; eski mumlarla sinyal üretilmedi.")
    return normalized


def completed_market_klines(candles):
    """Use exchange-confirmed closed bars; legacy six-field fixtures drop the last bar."""
    if candles and len(candles[0]) >= 7:
        return [row for row in candles if row[6] is True]
    return candles[:-1]


def okx_symbol_to_binance(inst_id):
    parts = str(inst_id or "").split("-")
    return "".join(parts) if len(parts) == 2 else ""


def get_24h_tickers():
    """Prefer Binance Global; use isolated OKX gateway before local OKX as a fallback."""
    current = time.monotonic()
    with ticker_24h_cache_lock:
        if ticker_24h_cache["data"] and current - ticker_24h_cache["ts"] < 120:
            return ticker_24h_cache["data"]
    try:
        data = public_get("/api/v3/ticker/24hr")
    except Exception as binance_error:
        try:
            data = get_global_collector_tickers()
            log.warning("Binance ticker erişilemedi; bağımsız Global veri servisi kullanıldı: %s", binance_error)
        except Exception as collector_error:
            try:
                okx_rows = okx_public_get("/market/tickers", {"instType": "SPOT"})
                data = []
                now_ms = int(time.time() * 1000)
                for row in okx_rows:
                    symbol = okx_symbol_to_binance(row.get("instId"))
                    if not symbol or not symbol.endswith("USDT") or row.get("instType", "SPOT") != "SPOT":
                        continue
                    try:
                        price = float(row.get("last") or 0)
                        quote_volume = float(row.get("volCcy24h") or 0)
                        event_ms = int(row.get("ts") or now_ms)
                    except (TypeError, ValueError):
                        continue
                    if price <= 0 or quote_volume <= 0 or abs(now_ms - event_ms) > 180_000:
                        continue
                    data.append({"symbol": symbol, "lastPrice": str(price),
                                 "quoteVolume": str(quote_volume), "source": "OKX direct"})
                if not data:
                    raise RuntimeError("OKX üzerinde taranabilir USDT spot paritesi bulunamadı")
                log.warning("Bağımsız Global servis kullanılamadı; yerel OKX yedeği kullanıldı: %s", collector_error)
            except Exception as fallback_error:
                with ticker_24h_cache_lock:
                    cached_age = time.monotonic() - ticker_24h_cache["ts"]
                    if ticker_24h_cache["data"] and cached_age <= 120:
                        log.warning("Tüm ticker kaynakları erişilemedi; yalnızca %s saniyelik ticker önbelleği kullanılıyor.", int(cached_age))
                        return ticker_24h_cache["data"]
                raise RuntimeError("Binance, bağımsız Global servis ve OKX ticker verisi alınamadı: " + str(fallback_error)[:180]) from binance_error
    with ticker_24h_cache_lock:
        ticker_24h_cache["data"] = data
        ticker_24h_cache["ts"] = time.monotonic()
    return data


def public_get(path, params=None):
    global public_api_last_call, public_api_backoff_until
    with public_api_lock:
        wait = public_api_backoff_until - time.monotonic()
        if wait > 0:
            raise RuntimeError("Binance piyasa verisi geçici hız sınırında; yeniden denenecek.")
        spacing = 0.5 - (time.monotonic() - public_api_last_call)
        if spacing > 0:
            time.sleep(spacing)
        public_api_last_call = time.monotonic()
    response = requests.get(BASE_URL + path, params=params, timeout=15)
    if response.status_code in (418, 429):
        retry_after = response.headers.get("Retry-After")
        delay = None
        if retry_after:
            try:
                delay = max(1, int(float(retry_after)))
            except (TypeError, ValueError):
                try:
                    from email.utils import parsedate_to_datetime
                    retry_at = parsedate_to_datetime(retry_after)
                    delay = max(1, int((retry_at - datetime.now(timezone.utc)).total_seconds()))
                except Exception:
                    delay = None
        # 418 bans may exceed five minutes. Never retry before Retry-After expires.
        if delay is None:
            delay = 900 if response.status_code == 418 else 60
        with public_api_lock:
            public_api_backoff_until = max(public_api_backoff_until, time.monotonic() + delay)
        log.warning("Binance hız sınırı (%s); istekler %s saniye durduruldu.", response.status_code, delay)
        response.raise_for_status()
    response.raise_for_status()
    return response.json()

def get_klines(symbol, interval="15m", limit=120):
    """Prefer Binance Global, then isolated OKX gateway, then paced local OKX."""
    try:
        raw_candles = public_get("/api/v3/klines", {"symbol": symbol, "interval": interval, "limit": limit})
        candles = normalize_market_klines(raw_candles, "Binance Global", interval)
        market_data_sources[symbol] = "Binance Global"
        return candles
    except Exception as binance_error:
        raw = str(symbol).upper()
        if not raw.endswith("USDT"):
            raise
        try:
            candles = get_global_collector_klines(raw, interval, limit)
            market_data_sources[symbol] = "OKX (independent gateway)"
            return candles
        except Exception as collector_error:
            inst_id = raw[:-4] + "-USDT"
            try:
                rows = okx_public_get("/market/candles", {"instId": inst_id, "bar": interval, "limit": str(limit)})
                normalized = normalize_market_klines(rows, "OKX", interval)
                market_data_sources[symbol] = "OKX direct"
                return normalized
            except Exception as fallback_error:
                raise RuntimeError(
                    "Binance Global, bağımsız Global servis ve OKX mum verisi alınamadı: "
                    + str(fallback_error)[:130] + " | collector: " + str(collector_error)[:100]
                ) from binance_error

def indicators(klines):
    # Technical rules and LightGBM consume the same validated, closed OHLCV history.
    klines = ai_engine.validate_candles(klines, min_rows=55)
    closes = [float(k[4]) for k in klines]
    highs = [float(k[2]) for k in klines]
    lows = [float(k[3]) for k in klines]
    volumes = [float(k[5]) for k in klines]
    def ema(vals, period):
        alpha = 2 / (period + 1)
        out = [vals[0]]
        for v in vals[1:]:
            out.append(alpha * v + (1-alpha) * out[-1])
        return out
    def rsi(vals, period=14):
        gains, losses = [], []
        for a,b in zip(vals[:-1], vals[1:]):
            gains.append(max(b-a, 0)); losses.append(max(a-b, 0))
        if len(gains) < period: return 50.0
        ag = sum(gains[:period]) / period
        al = sum(losses[:period]) / period
        for gain, loss in zip(gains[period:], losses[period:]):
            ag = ((period - 1) * ag + gain) / period
            al = ((period - 1) * al + loss) / period
        if al == 0: return 100.0 if ag > 0 else 50.0
        if ag == 0: return 0.0
        return 100 - 100/(1+ag/al)
    e9, e21, e50 = ema(closes,9), ema(closes,21), ema(closes,50)
    macd_line = ema(closes,12)[-1] - ema(closes,26)[-1]
    signal_line = (ema([ema(closes,12)[i]-ema(closes,26)[i] for i in range(len(closes))],9)[-1])
    avg_vol = sum(volumes[-21:-1])/max(1,len(volumes[-21:-1]))
    vol_ratio = volumes[-1]/avg_vol if avg_vol else 1
    change_5m = (closes[-1]/closes[-2]-1)*100 if len(closes)>1 else 0
    true_ranges = [max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1])) for i in range(1,len(closes))]
    atr = sum(true_ranges[-14:]) / max(1,len(true_ranges[-14:]))
    return {"price":closes[-1], "rsi":rsi(closes), "ema9":e9[-1], "ema21":e21[-1],
            "ema50":e50[-1], "macd":macd_line, "macd_signal":signal_line,
            "volume_ratio":vol_ratio, "change_pct":change_5m, "change_15m":change_5m, "atr":atr,
            "atr_pct":(atr/closes[-1]*100) if closes[-1] else 0,
            "high":max(highs[-20:]), "low":min(lows[-20:])}

def score_market(symbol, k15, k5=None, source=None):
    x = indicators(k15)
    score, reasons = 0, []
    if x["ema9"] > x["ema21"] > x["ema50"]: score += 25; reasons.append("EMA trendi pozitif")
    elif x["ema9"] > x["ema21"]: score += 14; reasons.append("Kısa trend pozitif")
    if x["macd"] > x["macd_signal"]: score += 20; reasons.append("MACD alım yönünde")
    if 45 <= x["rsi"] <= 68: score += 20; reasons.append("RSI dengeli")
    elif 35 <= x["rsi"] < 45: score += 10; reasons.append("RSI toparlanma bölgesinde")
    if x["volume_ratio"] >= 1.5: score += 20; reasons.append("Hacim artışı")
    elif x["volume_ratio"] >= 1.1: score += 10; reasons.append("Hacim destekli")
    if x["price"] > x["ema21"]: score += 15; reasons.append("Fiyat EMA21 üzerinde")
    if x["rsi"] > 75: score -= 25; reasons.append("Aşırı alım riski")
    if x["change_pct"] < -4: score -= 40; reasons.append("Ani düşüş filtresi")
    crash = x["change_pct"] <= -2.5
    technical_score = max(0, min(100, score))
    technical_decision = "SELL" if crash or technical_score <= 25 else ("BUY" if technical_score >= 70 else "WAIT")
    signal = {"symbol":symbol, "price":x["price"], "score":technical_score,
              "decision":technical_decision,
              "decision_label":"AL" if technical_decision == "BUY" else ("SAT / alımdan kaçın" if technical_decision == "SELL" else "BEKLE"),
              "decision_scope":"Yeni pozisyon araştırma sinyali; açık pozisyon kapatma emri değildir.",
              "price_source": source or market_data_sources.get(symbol, "Binance Global"),
              "decision_engine":"technical_rules", "decision_explanation":"EMA, MACD, RSI, hacim ve volatilite filtreleri",
              "rsi":round(x["rsi"],1), "volume_ratio":round(x["volume_ratio"],2),
              "trend":"Yükseliş" if x["ema9"]>x["ema21"] else "Yatay / Zayıf",
              "reasons":reasons, "crash":crash, "indicators":x}
    prediction = ai_engine.predict_market(k15)
    if prediction:
        signal["ai_prediction"] = prediction
        signal["ai_decision"] = prediction["decision"]
        signal["decision_engine"] = "lightgbm+technical_rules"
        signal["decision_explanation"] = (
            "LightGBM 1 saatlik olasılıkları teknik analizle birlikte değerlendiriyor; "
            "Llama açıklaması ayrıca etkinleştirilebilir."
        )
        up_probability = prediction["probabilities"]["UP"]
        signal["score"] = round(max(0, min(100, 0.55*signal["score"] + 0.45*up_probability*100)))
        if technical_decision == "BUY" and prediction["decision"] == "BUY":
            signal["decision"] = "BUY"
            signal["decision_label"] = "AL"
        elif technical_decision == "SELL" and prediction["decision"] == "AVOID":
            signal["decision"] = "SELL"
            signal["decision_label"] = "SAT / alımdan kaçın"
        else:
            signal["decision"] = "WAIT"
            signal["decision_label"] = "BEKLE"
        signal["decision_explanation"] += " LightGBM ve teknik kurallar aynı yönü doğrulamadıkça sinyal BEKLE olur."
        signal["reasons"].append(
            "AI yukarı olasılığı: %s" % round(up_probability*100, 1)
        )
    return signal



def record_global_radar_tick(symbol, price, quote_volume, event_ms, ticker=None):
    """Keep all-market price, quote-turnover and best-bid/ask observations."""
    minute = int(event_ms // 60000)
    ticker = ticker or {}
    market = {
        "quote_volume_24h": float(ticker.get("q") or 0),
        "high_24h": float(ticker.get("h") or 0), "low_24h": float(ticker.get("l") or 0),
    }
    # Mini-ticker frames do not contain book quotes; preserve the separate bookTicker snapshot.
    for key, source_key in (("bid", "b"), ("bid_qty", "B"), ("ask", "a"), ("ask_qty", "A")):
        try:
            value = float(ticker.get(source_key) or 0)
            if value > 0:
                market[key] = value
        except (TypeError, ValueError):
            pass
    with global_radar_history_lock:
        item = global_radar_history.get(symbol)
        if item is None:
            item = {"price": price, "last_event_ms": event_ms, "last_quote_volume": quote_volume,
                    "price_points": [[event_ms, price]], "volume_buckets": [[minute, 0.0]]}
            item.update(market)
            global_radar_history[symbol] = item
            return
        previous_quote = item.get("last_quote_volume", 0.0)
        delta = max(0.0, quote_volume - previous_quote) if quote_volume > 0 and previous_quote > 0 else 0.0
        item.update(market)
        item["last_quote_volume"] = quote_volume
        item["price"] = price
        item["last_event_ms"] = event_ms
        buckets = item["volume_buckets"]
        if not buckets or buckets[-1][0] != minute:
            buckets.append([minute, 0.0])
            if len(buckets) > 26:
                del buckets[:-26]
        buckets[-1][1] += delta
        points = item["price_points"]
        if not points or event_ms - points[-1][0] >= 10000:
            points.append([event_ms, price])
            if len(points) > 40:
                del points[:-40]



def update_global_websocket_prices(message):
    """Cache Global mini-ticker marks and feed the all-market opportunity radar."""
    global global_ws_last_message_at, global_ws_last_event_at, global_ws_total_messages
    try:
        payload = json.loads(message) if isinstance(message, str) else message
        if isinstance(payload, dict) and isinstance(payload.get("data"), (dict, list)):
            payload = payload["data"]
        rows = payload if isinstance(payload, list) else [payload]
        received_at = time.monotonic()
        updated, latest_event_at = 0, None
        with global_ws_prices_lock:
            for row in rows:
                if not isinstance(row, dict):
                    continue
                symbol = str(row.get("s") or "").upper()
                price = float(row.get("c") or 0)
                if not symbol or price <= 0:
                    continue
                event_ms = int(row.get("E") or time.time() * 1000)
                if not is_fresh_market_event(event_ms, max_age_seconds=30):
                    continue
                event_at = datetime.fromtimestamp(event_ms / 1000, tz=timezone.utc).isoformat()
                global_ws_prices[symbol] = {
                    "price": price, "updated_at": event_at, "received_monotonic": received_at
                }
                try:
                    quote_volume = float(row.get("q") or 0)
                    if quote_volume >= 0:
                        record_global_radar_tick(symbol, price, quote_volume, event_ms, row)
                except (TypeError, ValueError):
                    pass
                latest_event_at = event_at
                updated += 1
            if updated:
                global_ws_last_message_at = now()
                global_ws_last_event_at = latest_event_at
                global_ws_total_messages += 1
                if global_ws_total_messages == 1 or global_ws_total_messages % 300 == 0:
                    log.info("Binance Global WebSocket veri alıyor: %s geçerli parite güncellendi; toplam mesaj=%s.",
                             updated, global_ws_total_messages)
        return updated
    except Exception as exc:
        log.warning("Binance Global WebSocket mesajı çözümlenemedi: %s", exc)
        return 0


def global_websocket_worker():
    """Reconnect to Binance Global's public mini-ticker stream."""
    if websocket is None:
        log.error("Binance Global WebSocket başlatılamadı: websocket-client paketi kurulu değil.")
        return
    delay = 5
    while True:
        try:
            def on_open(ws):
                nonlocal delay
                global global_ws_connected
                delay = 5
                global_ws_connected = True
                log.info("Binance Global canlı fiyat WebSocket bağlantısı kuruldu.")

            def on_message(ws, message):
                update_global_websocket_prices(message)

            def on_error(ws, error):
                log.warning("Binance Global WebSocket bağlantı hatası: %s", str(error)[:180])

            def on_close(ws, status_code, message):
                global global_ws_connected
                global_ws_connected = False
                log.warning("Binance Global WebSocket bağlantısı kapandı: %s %s", status_code, str(message or "")[:100])

            client = websocket.WebSocketApp(GLOBAL_WS_URL, on_open=on_open, on_message=on_message,
                                            on_error=on_error, on_close=on_close)
            client.run_forever(ping_interval=0, ping_timeout=None)
        except Exception as exc:
            log.warning("Binance Global WebSocket yeniden bağlanacak: %s", str(exc)[:180])
        time.sleep(delay)
        delay = min(60, delay * 2)


def start_global_websocket():
    global global_ws_thread_started
    with global_ws_thread_lock:
        if global_ws_thread_started:
            return
        global_ws_thread_started = True
    threading.Thread(target=global_websocket_worker, daemon=True, name="binance-global-websocket").start()


def update_tr_websocket_prices(message):
    """Store valid Binance TR mini-ticker events and expose proof of actual message flow."""
    global tr_ws_last_message_at, tr_ws_last_event_at
    global tr_ws_total_messages, tr_ws_last_message_symbol_count
    try:
        payload = json.loads(message) if isinstance(message, str) else message
        if isinstance(payload, dict) and isinstance(payload.get("data"), (dict, list)):
            payload = payload["data"]
        rows = payload if isinstance(payload, list) else [payload]
        received_at = time.monotonic()
        updated = 0
        latest_event_at = None
        with tr_ws_prices_lock:
            for row in rows:
                if not isinstance(row, dict):
                    continue
                symbol = str(row.get("s") or "").replace("_", "").upper()
                price = float(row.get("c") or 0)
                quote_volume = float(row.get("q") or 0)
                if not symbol or price <= 0:
                    continue
                event_ms = int(row.get("E") or time.time() * 1000)
                if not is_fresh_market_event(event_ms, max_age_seconds=30):
                    continue
                event_at = datetime.fromtimestamp(event_ms / 1000, tz=timezone.utc).isoformat()
                tr_ws_prices[symbol] = {"price": price, "quote_volume": quote_volume, "updated_at": event_at, "received_monotonic": received_at}
                latest_event_at = event_at
                updated += 1
        if updated:
            tr_ws_last_message_at = now()
            tr_ws_last_event_at = latest_event_at
            tr_ws_last_message_symbol_count = updated
            tr_ws_total_messages += 1
            if tr_ws_total_messages == 1 or tr_ws_total_messages % 300 == 0:
                log.info("Binance TR WebSocket veri alıyor: %s geçerli parite güncellendi; toplam mesaj=%s.",
                         updated, tr_ws_total_messages)
        return updated
    except Exception as exc:
        log.warning("Binance TR WebSocket mesajı çözümlenemedi: %s", exc)
        return 0


def get_tr_websocket_price(symbol, max_age=15):
    key = str(symbol).replace("_", "").upper()
    with tr_ws_prices_lock:
        item = tr_ws_prices.get(key)
        if not item or time.monotonic() - item.get("received_monotonic", 0) > max_age:
            return None
        return dict(item)


def update_tr_position_book_prices(message):
    """Cache best bid/ask snapshots for open TR positions from Binance TR depth5 streams."""
    global tr_position_book_last_message_at
    try:
        payload = json.loads(message) if isinstance(message, str) else message
        stream_name = payload.get("stream", "") if isinstance(payload, dict) else ""
        if isinstance(payload, dict) and isinstance(payload.get("data"), dict):
            payload = payload["data"]
        if not isinstance(payload, dict):
            return 0
        stream_symbol = str(stream_name).split("@", 1)[0]
        symbol = str(payload.get("s") or stream_symbol).replace("_", "").upper()
        bids, asks = payload.get("bids") or [], payload.get("asks") or []
        if not symbol or not bids or not asks:
            return 0
        bid = float(bids[0][0])
        ask = float(asks[0][0])
        if bid <= 0 or ask < bid:
            return 0
        received = time.monotonic()
        updated_at = now()
        with tr_position_book_lock:
            tr_position_book_prices[symbol] = {
                "bid": bid, "ask": ask, "price": bid,
                "updated_at": updated_at, "received_monotonic": received,
            }
            tr_position_book_last_message_at = updated_at
        return 1
    except (TypeError, ValueError, IndexError, KeyError) as exc:
        log.warning("Binance TR açık pozisyon order-book mesajı çözümlenemedi: %s", str(exc)[:140])
        return 0


def tr_position_book_manager_worker():
    """Refresh the dedicated depth subscriptions only when the open TR position set changes."""
    global tr_position_book_symbols, tr_position_book_client
    while True:
        try:
            symbols = {
                str(row["symbol"] or "").replace("_", "").upper()
                for row in open_positions() if (row["exchange"] or "global") == "tr"
            }
            symbols.discard("")
            with tr_position_book_lock:
                changed = symbols != tr_position_book_symbols
                if changed:
                    tr_position_book_symbols = symbols
                    client = tr_position_book_client
                else:
                    client = None
            if changed:
                log.info("Binance TR açık pozisyon fiyat abonelikleri güncellendi: %s",
                         ",".join(sorted(symbols)) if symbols else "açık TR pozisyonu yok")
                if client is not None:
                    client.close()
        except Exception as exc:
            log.warning("Açık TR pozisyon abonelik listesi okunamadı: %s", str(exc)[:140])
        time.sleep(10)


def tr_position_book_worker():
    """Maintain a separate, dynamic depth5 stream for currently open TR positions."""
    global tr_position_book_client, tr_position_book_connected
    if websocket is None:
        log.error("Binance TR pozisyon order-book WebSocket başlatılamadı: websocket-client paketi kurulu değil.")
        return
    while True:
        with tr_position_book_lock:
            symbols = sorted(tr_position_book_symbols)
        if not symbols:
            time.sleep(5)
            continue
        try:
            streams = "/".join(f"{symbol.lower()}@depth5" for symbol in symbols)
            url = TR_WS_KLINE_BASE_URL + "?streams=" + streams

            def on_open(ws):
                global tr_position_book_connected
                tr_position_book_connected = True
                log.info("Binance TR açık pozisyon order-book WebSocket bağlantısı kuruldu: %s", ",".join(symbols))

            def on_message(ws, message):
                update_tr_position_book_prices(message)

            def on_error(ws, error):
                log.warning("Binance TR açık pozisyon order-book WebSocket hatası: %s", str(error)[:160])

            def on_close(ws, status_code, message):
                global tr_position_book_connected
                tr_position_book_connected = False
                log.warning("Binance TR açık pozisyon order-book WebSocket kapandı: %s %s",
                            status_code, str(message or "")[:100])

            client = websocket.WebSocketApp(url, on_open=on_open, on_message=on_message,
                                            on_error=on_error, on_close=on_close)
            with tr_position_book_lock:
                tr_position_book_client = client
            client.run_forever(ping_interval=0, ping_timeout=None)
        except Exception as exc:
            tr_position_book_connected = False
            log.warning("Binance TR açık pozisyon fiyat akışı yeniden bağlanacak: %s", str(exc)[:160])
        finally:
            with tr_position_book_lock:
                if tr_position_book_client is locals().get("client"):
                    tr_position_book_client = None
        time.sleep(5)


def start_tr_position_book_websocket():
    global tr_position_book_thread_started, tr_position_book_manager_started
    with tr_position_book_lock:
        if not tr_position_book_manager_started:
            tr_position_book_manager_started = True
            threading.Thread(target=tr_position_book_manager_worker, daemon=True,
                             name="binance-tr-position-book-manager").start()
        if not tr_position_book_thread_started:
            tr_position_book_thread_started = True
            threading.Thread(target=tr_position_book_worker, daemon=True,
                             name="binance-tr-position-book-websocket").start()


def tr_websocket_worker():
    """Reconnect indefinitely to Binance TR's official public mini-ticker stream."""
    if websocket is None:
        log.error("Binance TR WebSocket başlatılamadı: websocket-client paketi kurulu değil.")
        return
    delay = 5
    while True:
        try:
            def on_open(ws):
                nonlocal delay
                global tr_ws_connected
                delay = 5
                tr_ws_connected = True
                log.info("Binance TR canlı fiyat WebSocket bağlantısı kuruldu.")

            def on_message(ws, message):
                update_tr_websocket_prices(message)

            def on_error(ws, error):
                log.warning("Binance TR WebSocket bağlantı hatası: %s", str(error)[:180])

            def on_close(ws, status_code, message):
                global tr_ws_connected
                tr_ws_connected = False
                log.warning("Binance TR WebSocket bağlantısı kapandı: %s %s", status_code, str(message or "")[:100])

            client = websocket.WebSocketApp(TR_WS_URL, on_open=on_open, on_message=on_message,
                                            on_error=on_error, on_close=on_close)
            client.run_forever(ping_interval=0, ping_timeout=None)
        except Exception as exc:
            log.warning("Binance TR WebSocket yeniden bağlanacak: %s", str(exc)[:180])
        time.sleep(delay)
        delay = min(60, delay * 2)


def start_tr_websocket():
    global tr_ws_thread_started
    with tr_ws_thread_lock:
        if tr_ws_thread_started:
            return
        tr_ws_thread_started = True
    threading.Thread(target=tr_websocket_worker, daemon=True, name="binance-tr-websocket").start()
    start_tr_kline_websocket()


def get_binance_tr_symbols():
    """Discover active Binance TR MAIN spot markets; do not assume every Global pair exists on TR."""
    current = time.monotonic()
    with tr_symbols_lock:
        if tr_symbols_cache["symbols"] and current - tr_symbols_cache["ts"] < 900:
            return tr_symbols_cache["symbols"]
    response = requests.get(BINANCE_TR_PUBLIC_SYMBOLS_URL, timeout=15)
    response.raise_for_status()
    payload = response.json()
    if payload.get("code") != 0:
        raise RuntimeError("Binance TR sembol listesi alınamadı")
    data = payload.get("data") or {}
    items = data.get("list") or []
    symbols = []
    for item in items:
        enabled = item.get("spotTradingEnable", True)
        enabled = enabled is True or str(enabled).lower() in ("1", "true")
        quote = str(item.get("quoteAsset") or "").upper()
        if (int(item.get("type", 0) or 0) == 1 and enabled
                and quote in ("TRY", "USDT")
                and item.get("baseAsset") and item.get("symbol")):
            symbols.append(item)
    # Binance TR spot pairs are commonly TRY-quoted; keep both supported quote assets.
    symbols.sort(key=lambda item: (0 if str(item.get("quoteAsset", "")).upper() == "TRY" else 1,
                                   str(item.get("symbol", ""))))
    with tr_symbols_lock:
        tr_symbols_cache["symbols"] = symbols
        tr_symbols_cache["ts"] = time.monotonic()
    return symbols


def persist_tr_candle(symbol, interval, item):
    """Persist only completed exchange-native candles so restarts do not erase warmup history."""
    row = item["row"] if isinstance(item, dict) else item
    with db() as c:
        c.execute("""INSERT INTO market_candles
            (symbol, interval, open_time, open, high, low, close, volume, closed)
            VALUES(?,?,?,?,?,?,?,?,?)
            ON CONFLICT(symbol, interval, open_time) DO UPDATE SET
            open=excluded.open, high=excluded.high, low=excluded.low,
            close=excluded.close, volume=excluded.volume, closed=excluded.closed""",
            (str(symbol).upper(), str(interval), int(row[0]), float(row[1]), float(row[2]),
             float(row[3]), float(row[4]), float(row[5]), True))


def load_tr_candle_history(symbols):
    """Restore recent TR-native completed candles; DB outages must not block live streams."""
    restored = 0
    try:
        with db() as c:
            for symbol in symbols:
                rows = c.execute("""SELECT open_time, open, high, low, close, volume
                    FROM market_candles WHERE symbol=? AND interval=? AND closed=TRUE
                    ORDER BY open_time DESC LIMIT 121""", (str(symbol).upper(), "15m")).fetchall()
                history = [{
                    "row": [int(row["open_time"]), str(row["open"]), str(row["high"]),
                            str(row["low"]), str(row["close"]), str(row["volume"])],
                    "closed": True
                } for row in reversed(rows)]
                if history:
                    with tr_ws_klines_lock:
                        tr_ws_klines[(str(symbol).upper(), "15m")] = history
                    restored += len(history)
    except Exception as exc:
        log.warning("Binance TR mum geçmişi veritabanından geri yüklenemedi; canlı WebSocket biriktirmesi sürdürülecek: %s",
                    str(exc)[:160])
        return restored
    if restored:
        log.info("Binance TR geçmişi kalıcı veritabanından geri yüklendi: %s tamamlanmış mum.", restored)
    return restored


def backfill_tr_candles_once(symbols):
    """Make one paced official Binance TR REST backfill attempt per symbol; never loop on 418/429."""
    global tr_api_last_call, tr_api_backoff_until
    for symbol in symbols:
        market_symbol = str(symbol).replace("_", "").upper()
        with tr_backfill_lock:
            if market_symbol in tr_backfill_attempted:
                continue
        with tr_ws_klines_lock:
            existing = list(tr_ws_klines.get((market_symbol, "15m"), []))
        if sum(1 for item in existing if item.get("closed")) >= 60:
            with tr_backfill_lock:
                tr_backfill_attempted.add(market_symbol)
            continue
        with tr_api_lock:
            wait = tr_api_backoff_until - time.monotonic()
            if wait > 0:
                log.warning("Binance TR geçmiş mum doldurma bekletildi: API bekleme süresi %s saniye.", int(wait))
                return
            spacing = TR_API_MIN_SPACING - (time.monotonic() - tr_api_last_call)
            if spacing > 0:
                time.sleep(spacing)
            tr_api_last_call = time.monotonic()
        with tr_backfill_lock:
            tr_backfill_attempted.add(market_symbol)
        try:
            response = requests.get(BINANCE_TR_KLINES_URL,
                params={"symbol": market_symbol, "interval": "15m", "limit": 120}, timeout=15)
            if response.status_code in (418, 429):
                delay = retry_after_seconds(response, 900 if response.status_code == 418 else 60)
                with tr_api_lock:
                    tr_api_backoff_until = max(tr_api_backoff_until, time.monotonic() + delay)
                with tr_backfill_lock:
                    tr_backfill_attempted.discard(market_symbol)
                log.warning("Binance TR geçmiş mum doldurma HTTP %s; Retry-After gereği %s saniye bekleniyor, WebSocket biriktirmeye devam edecek.", response.status_code, delay)
                return
            response.raise_for_status()
            payload = response.json()
            if isinstance(payload, list):
                rows = payload
            elif isinstance(payload, dict):
                if payload.get("code") not in (0, "0", None):
                    raise RuntimeError("Binance TR geçmiş mum yanıt kodu başarısız")
                rows = payload.get("data") or []
            else:
                raise RuntimeError("Binance TR geçmiş mum yanıt biçimi geçersiz")
            if not isinstance(rows, list):
                raise RuntimeError("Binance TR geçmiş mum listesi geçersiz")
            validated_rows = normalize_market_klines(rows[-121:], "Binance TR", "15m")
            normalized = [
                {"row": row[:6], "closed": bool(row[6])}
                for row in validated_rows
            ]
            # Keep a valid REST snapshot in memory even if persistence is temporarily offline.
            with tr_ws_klines_lock:
                tr_ws_klines[(market_symbol, "15m")] = normalized
            persistence_error = None
            for item in normalized:
                if item["closed"]:
                    try:
                        persist_tr_candle(market_symbol, "15m", item)
                    except Exception as exc:
                        persistence_error = exc
                        break
            if persistence_error:
                log.warning("Binance TR geçmiş mumları RAM'e alındı ancak veritabanına yazılamadı: %s",
                            str(persistence_error)[:160])
            closed_count = sum(1 for item in normalized if item["closed"])
            log.info("Binance TR resmî REST geçmişi alındı: %s · %s/60 kapanmış mum.", market_symbol, closed_count)
        except Exception as exc:
            with tr_backfill_lock:
                tr_backfill_attempted.discard(market_symbol)
            log.warning("Binance TR geçmiş mum doldurma başarısız (%s): %s; sonraki normal tarama döngüsünde yeniden denenecek.", market_symbol, str(exc)[:180])


def update_tr_websocket_klines(message):
    """Maintain a rolling, exchange-native candle cache from Binance TR's official kline stream."""
    global tr_ws_kline_last_message_at, tr_ws_kline_last_message_monotonic, tr_ws_kline_total_messages
    try:
        payload = json.loads(message) if isinstance(message, str) else message
        if isinstance(payload, dict) and isinstance(payload.get("data"), dict):
            payload = payload["data"]
        if not isinstance(payload, dict) or payload.get("e") != "kline":
            return 0
        symbol = str(payload.get("s") or "").replace("_", "").upper()
        candle = payload.get("k") or {}
        interval = str(candle.get("i") or "")
        if not symbol or interval != "15m" or not candle:
            return 0
        event_ms = int(payload.get("E") or time.time() * 1000)
        row = [
            int(candle.get("t") or 0), str(candle.get("o") or "0"),
            str(candle.get("h") or "0"), str(candle.get("l") or "0"),
            str(candle.get("c") or "0"), str(candle.get("v") or "0")
        ]
        prices = [float(value) for value in row[1:5]]
        volume = float(row[5])
        if (not is_fresh_market_event(event_ms, max_age_seconds=30)
                or row[0] <= 0 or min(prices) <= 0 or volume < 0
                or prices[1] < max(prices[0], prices[3])
                or prices[2] > min(prices[0], prices[3])
                or prices[1] < prices[2]
                or row[0] > time.time() * 1000 + 5_000
                or time.time() * 1000 - row[0] > 2 * INTERVAL_MILLISECONDS["15m"]):
            return 0
        item = {"row": row, "closed": bool(candle.get("x"))}
        key = (symbol, interval)
        with tr_ws_klines_lock:
            history = tr_ws_klines.setdefault(key, [])
            if history and history[-1]["row"][0] == row[0]:
                history[-1] = item
            elif not history or history[-1]["row"][0] < row[0]:
                history.append(item)
            else:
                # Ignore out-of-order candle updates.
                return 0
            if len(history) > 121:
                del history[:-121]
            tr_ws_kline_last_message_at = now()
            tr_ws_kline_last_message_monotonic = time.monotonic()
            tr_ws_kline_symbol_last_message_monotonic[symbol] = tr_ws_kline_last_message_monotonic
            tr_ws_kline_total_messages += 1
        if item["closed"]:
            try:
                persist_tr_candle(symbol, interval, item)
            except Exception as persist_error:
                log.warning("Binance TR kapanmış mumu kalıcı veritabanına yazamadı (%s): %s", symbol, str(persist_error)[:160])
        return 1
    except Exception as exc:
        log.warning("Binance TR WebSocket mum mesajı çözümlenemedi: %s", exc)
        return 0


def rank_tr_symbols_by_volume(markets, volume_snapshot, limit=3, max_age_seconds=90, now_monotonic=None):
    """Return TR symbols ranked by fresh 24h quote volume."""
    current = time.monotonic() if now_monotonic is None else now_monotonic
    eligible = {
        str(m.get("symbol") or "").replace("_", "").upper()
        for m in markets if m.get("symbol")
    }
    ranked = []
    for symbol in eligible:
        item = volume_snapshot.get(symbol) or {}
        try:
            volume = float(item.get("quote_volume") or 0)
            received = float(item.get("received_monotonic") or 0)
        except (TypeError, ValueError):
            continue
        if volume > 0 and received > 0 and current - received <= max_age_seconds:
            ranked.append((symbol, volume))
    ranked.sort(key=lambda pair: pair[1], reverse=True)
    return [symbol.lower() for symbol, _ in ranked[:max(1, int(limit))]]


def select_tr_kline_symbols(markets, volume_snapshot, limit=20, max_age_seconds=90, now_monotonic=None):
    """Fill the kline subscription target from all enabled TR markets when mini-tickers are sparse.

    Binance TR's !miniTicker@arr stream only emits symbols whose ticker changed.
    Requiring every subscribed market to have a recent ticker therefore silently
    reduces the scanner universe (often to five symbols). Prefer fresh volume-ranked
    symbols, then fill remaining slots from the exchange's active market catalogue.
    """
    target = max(1, int(limit))
    ranked = rank_tr_symbols_by_volume(
        markets, volume_snapshot, target, max_age_seconds, now_monotonic
    )
    selected = list(ranked)
    selected_set = {symbol.upper() for symbol in selected}
    # get_binance_tr_symbols() already filters to enabled MAIN spot TRY/USDT pairs
    # and sorts TRY markets first; preserve that deterministic exchange ordering.
    for market in markets:
        symbol = str(market.get("symbol") or "").replace("_", "").upper()
        if symbol and symbol not in selected_set:
            selected.append(symbol.lower())
            selected_set.add(symbol)
            if len(selected) >= target:
                break
    return selected[:target]


def tr_kline_websocket_worker():
    """Subscribe to the most liquid TR pairs selected by the independent TR scanner."""
    global tr_ws_kline_connected
    if websocket is None:
        log.error("Binance TR mum WebSocket başlatılamadı: websocket-client paketi kurulu değil.")
        return
    delay = 10
    while True:
        try:
            markets = get_binance_tr_symbols()
            if not markets:
                raise RuntimeError("Binance TR mum akışı için aktif parite bulunamadı")
            # The first symbols in the exchange list are alphabetically sorted and may be illiquid.
            # Wait briefly for the mini-ticker feed, then subscribe to the highest 24h quote-volume pairs.
            deadline = time.monotonic() + 30
            symbols = []
            while time.monotonic() < deadline:
                with tr_ws_prices_lock:
                    volume_snapshot = {
                        str(symbol).replace("_", "").upper(): dict(item)
                        for symbol, item in tr_ws_prices.items()
                    }
                symbols = select_tr_kline_symbols(markets, volume_snapshot, TR_KLINE_SUBSCRIPTION_LIMIT)
                if len(symbols) >= min(TR_KLINE_SUBSCRIPTION_LIMIT, len(markets)):
                    break
                time.sleep(1)
            if not symbols:
                raise RuntimeError("Binance TR canlı hacim verisi gelmedi; mum aboneliği ertelendi")
            log.info("Binance TR mum akışı %s desteklenen pariteye bağlanıyor (önce güncel hacim sırası): %s", len(symbols), ",".join(symbols))
            streams = "/".join(f"{symbol}@kline_15m" for symbol in symbols)
            url = TR_WS_KLINE_BASE_URL + "?streams=" + streams
            with tr_ws_klines_lock:
                tr_ws_kline_symbols.clear()
                tr_ws_kline_symbols.update(s.upper() for s in symbols)
            load_tr_candle_history(symbols)
            backfill_tr_candles_once(symbols)

            def on_open(ws):
                nonlocal delay
                global tr_ws_kline_connected
                delay = 10
                tr_ws_kline_connected = True
                log.info("Binance TR 15 dk mum WebSocket bağlantısı kuruldu: %s parite.", len(symbols))

            def on_message(ws, message):
                update_tr_websocket_klines(message)

            def on_error(ws, error):
                log.warning("Binance TR mum WebSocket hatası: %s", str(error)[:180])

            def on_close(ws, status_code, message):
                global tr_ws_kline_connected
                tr_ws_kline_connected = False
                log.warning("Binance TR mum WebSocket kapandı: %s %s", status_code, str(message or "")[:100])

            client = websocket.WebSocketApp(url, on_open=on_open, on_message=on_message,
                                            on_error=on_error, on_close=on_close)
            client.run_forever(ping_interval=0, ping_timeout=None)
        except Exception as exc:
            tr_ws_kline_connected = False
            log.warning("Binance TR mum akışı yeniden bağlanacak: %s", str(exc)[:180])
        time.sleep(delay)
        delay = min(120, delay * 2)


def start_tr_kline_websocket():
    global tr_ws_kline_thread_started
    with tr_ws_kline_thread_lock:
        if tr_ws_kline_thread_started:
            return
        tr_ws_kline_thread_started = True
    threading.Thread(target=tr_kline_websocket_worker, daemon=True, name="binance-tr-kline-websocket").start()


TR_DATA_SERVICE_URL = os.getenv("TR_DATA_SERVICE_URL", "").rstrip("/")
TR_DATA_SERVICE_TOKEN = os.getenv("TR_DATA_SERVICE_TOKEN", "")
# Stop hammering the TR collector when its upstream explicitly rejects this server route (451).
TR_DATA_SERVICE_COOLDOWN_SECONDS = max(300, int(os.getenv("TR_DATA_SERVICE_COOLDOWN_SECONDS", "1800")))
tr_data_service_backoff_until = 0.0
tr_data_service_backoff_reason = ""
tr_data_service_backoff_lock = threading.RLock()
GLOBAL_DATA_SERVICE_URL = os.getenv("GLOBAL_DATA_SERVICE_URL", "").rstrip("/")
GLOBAL_DATA_SERVICE_TOKEN = os.getenv("GLOBAL_DATA_SERVICE_TOKEN", "")


def _market_gateway_get(url, params, token, timeout=18):
    if not url or not token:
        raise RuntimeError("Bağımsız piyasa veri servisi yapılandırılmamış.")
    response = requests.get(url, params=params,
                            headers={"Authorization": "Bearer " + token}, timeout=timeout)
    if response.status_code != 200:
        try:
            detail = response.json()
        except Exception:
            detail = (getattr(response, "text", "") or "")[:160]
        raise RuntimeError(f"Veri servisi HTTP {response.status_code}: {str(detail)[:180]}")
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        raise RuntimeError("Bağımsız piyasa veri servisi geçersiz yanıt döndürdü.")
    return payload


def get_global_collector_tickers():
    payload = _market_gateway_get(GLOBAL_DATA_SERVICE_URL + "/v1/tickers", {}, GLOBAL_DATA_SERVICE_TOKEN)
    rows = payload.get("tickers")
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("Bağımsız Global servis geçerli ticker listesi döndürmedi.")
    valid = []
    for row in rows:
        try:
            symbol = str(row.get("symbol") or "").upper()
            price = float(row.get("lastPrice") or 0)
            volume = float(row.get("quoteVolume") or 0)
            if symbol.endswith("USDT") and price > 0 and volume > 0:
                valid.append({"symbol": symbol, "lastPrice": str(price),
                              "quoteVolume": str(volume), "source": "OKX independent gateway"})
        except (TypeError, ValueError):
            continue
    if not valid:
        raise RuntimeError("Bağımsız Global ticker listesinde geçerli USDT spot paritesi yok.")
    return valid


def get_global_collector_klines(symbol, interval="15m", limit=120):
    payload = _market_gateway_get(
        GLOBAL_DATA_SERVICE_URL + "/v1/klines",
        {"symbol": str(symbol).upper(), "interval": interval, "limit": min(120, max(60, int(limit)))},
        GLOBAL_DATA_SERVICE_TOKEN,
    )
    candles = normalize_market_klines(payload.get("candles") or [], "Global OKX Collector", interval)
    if interval == "15m" and len(completed_market_klines(candles)) < 60:
        raise RuntimeError("Bağımsız Global servis 60 kapanmış mum eşiğini sağlayamadı.")
    log.info("Global mumları bağımsız OKX servisinden alındı: %s · %s mum.",
             symbol, len(completed_market_klines(candles)))
    return candles


def get_tr_collector_klines(symbol, interval="15m", limit=120):
    """Fetch exchange-native TR candles through the separately hosted collector."""
    if not TR_DATA_SERVICE_URL or not TR_DATA_SERVICE_TOKEN:
        return None
    global tr_data_service_backoff_until, tr_data_service_backoff_reason
    with tr_data_service_backoff_lock:
        remaining = tr_data_service_backoff_until - time.monotonic()
        if remaining > 0:
            raise RuntimeError(
                "Binance TR veri servisi upstream HTTP 451 nedeniyle geçici beklemede "
                f"({int(remaining)} sn); yetkili veri yolu bekleniyor."
            )
    market_symbol = str(symbol).replace("_", "").upper()
    response = requests.get(
        TR_DATA_SERVICE_URL + "/v1/tr-klines",
        params={"symbol": market_symbol, "interval": interval, "limit": min(120, max(60, int(limit)))},
        headers={"Authorization": "Bearer " + TR_DATA_SERVICE_TOKEN},
        timeout=18,
    )
    if response.status_code != 200:
        try:
            detail = response.json()
        except Exception:
            detail = (getattr(response, "text", "") or "")[:160]
        detail_text = str(detail)
        # The collector wraps upstream Binance TR errors as HTTP 503. If the
        # upstream payload contains 451, cool down the entire collector rather
        # than repeating the same doomed request for every symbol every scan.
        upstream_451 = response.status_code == 451 or (
            response.status_code == 503
            and "451" in detail_text
            and "upstream" in detail_text.lower()
        )
        if upstream_451:
            with tr_data_service_backoff_lock:
                tr_data_service_backoff_until = max(
                    tr_data_service_backoff_until,
                    time.monotonic() + TR_DATA_SERVICE_COOLDOWN_SECONDS,
                )
                tr_data_service_backoff_reason = "upstream HTTP 451"
            log.error(
                "Binance TR veri servisi upstream HTTP 451 döndürdü; "
                "aynı taramada tekrar denenmeyecek, %s saniye devre kesici etkin.",
                TR_DATA_SERVICE_COOLDOWN_SECONDS,
            )
        raise RuntimeError(f"Bağımsız TR veri servisi HTTP {response.status_code}: {detail_text[:180]}")
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        raise RuntimeError("Bağımsız TR veri servisi geçerli yanıt vermedi.")
    candles = normalize_market_klines(payload.get("candles") or [], "Binance TR Collector", interval)
    if interval == "15m" and len(completed_market_klines(candles)) < 60:
        raise RuntimeError("Bağımsız TR veri servisi 60 kapanmış mum eşiğini sağlayamadı.")
    market_data_sources[market_symbol] = "Binance TR (bağımsız veri servisi)"
    log.info("Binance TR mumları bağımsız veri servisinden alındı: %s · %s mum.",
             market_symbol, len(completed_market_klines(candles)))
    return candles


def get_btcturk_reference_klines(symbol, interval="15m", limit=120):
    """Use BtcTurk only as labelled 15m scanner reference; never as a TR position mark."""
    if interval != "15m" or not GLOBAL_DATA_SERVICE_URL or not GLOBAL_DATA_SERVICE_TOKEN:
        return None
    market_symbol = str(symbol).replace("_", "").upper()
    if not market_symbol.isalnum() or len(market_symbol) < 4:
        return None
    payload = _market_gateway_get(
        GLOBAL_DATA_SERVICE_URL + "/v1/btcturk-reference-klines",
        {"symbol": market_symbol, "interval": interval, "limit": min(120, max(60, int(limit)))},
        GLOBAL_DATA_SERVICE_TOKEN,
    )
    if payload.get("reference_only") is not True or payload.get("venue") != "BtcTurk":
        raise RuntimeError("BtcTurk referans servisi kaynak kimliğini doğrulayamadı.")
    candles = normalize_market_klines(payload.get("candles") or [], "BtcTurk reference", interval)
    if len(completed_market_klines(candles)) < 60:
        raise RuntimeError("BtcTurk referans verisi 60 kapanmış 15 dk mum eşiğini sağlayamadı.")
    market_data_sources[market_symbol] = "BtcTurk referans mumları (Binance TR verisi değildir)"
    log.info("BtcTurk referans mumları alındı: %s · %s mum; Binance TR fiyatlarıyla karıştırılmıyor.",
             market_symbol, len(completed_market_klines(candles)))
    return candles



def get_binance_tr_klines(symbol, interval="15m", limit=120):
    """Prefer fresh native candles; fall back through the collector to paced direct REST."""
    global tr_api_last_call, tr_api_backoff_until
    market_symbol = str(symbol).replace("_", "").upper()
    if not market_symbol.isalnum() or len(market_symbol) < 4:
        raise RuntimeError(f"Geçersiz Binance TR paritesi: {market_symbol or 'boş'}.")
    cache_key = (market_symbol, interval, int(limit))
    current = time.monotonic()

    def validate_15m_history(candles, source):
        closed = completed_market_klines(candles)
        if len(closed) < 60:
            raise RuntimeError(
                f"Binance TR {source} mum geçmişi hazırlanıyor: {len(closed)}/60 tamamlanmış 15 dk mum."
            )
        interval_ms = INTERVAL_MILLISECONDS["15m"]
        last_open = int(closed[-1][0])
        if (time.time() * 1000 - last_open > interval_ms * 2
                or any(int(b[0]) - int(a[0]) > interval_ms * 2
                       for a, b in zip(closed[-60:], closed[-59:]))):
            raise RuntimeError(f"Binance TR {source} mum geçmişinde boşluk var veya son mum eski.")
        return candles

    if interval == "15m":
        with tr_ws_klines_lock:
            subscribed = market_symbol in tr_ws_kline_symbols
            history = list(tr_ws_klines.get((market_symbol, interval), []))
            symbol_last_message = tr_ws_kline_symbol_last_message_monotonic.get(market_symbol)
            last_message_age = time.monotonic() - symbol_last_message if symbol_last_message else None
        if subscribed:
            closed_history = [item for item in history if item.get("closed")]
            stream_fresh = last_message_age is not None and last_message_age <= 60
            if len(closed_history) >= 60:
                recent_closed = closed_history[-60:]
                interval_ms = INTERVAL_MILLISECONDS["15m"]
                history_is_recent = (
                    time.time() * 1000 - int(recent_closed[-1]["row"][0]) <= interval_ms * 2
                    and not any(int(b["row"][0]) - int(a["row"][0]) > interval_ms * 2
                                for a, b in zip(recent_closed, recent_closed[1:]))
                )
                if history_is_recent:
                    # A validated, exchange-native closed-candle snapshot restored from
                    # Postgres remains usable during a temporary REST 418/429 cooldown.
                    # A live WS update is preferred, but must not be required every second
                    # to reuse a recent 15m history.
                    market_data_sources[market_symbol] = (
                        "Binance TR (canlı WebSocket)" if stream_fresh
                        else "Binance TR (doğrulanmış kayıtlı mum geçmişi)"
                    )
                    return [item["row"] + [True] for item in recent_closed[-min(120, max(60, int(limit))):]] + [
                        item["row"] + [False] for item in history if not item.get("closed")
                    ]

        # A stale or incomplete history must not create a signal. Try the independent
        # TR collector first, then BtcTurk reference candles; never relabel other-venue data.
        try:
            collector_candles = get_tr_collector_klines(market_symbol, interval, limit)
            if collector_candles:
                return validate_15m_history(collector_candles, "bağımsız servis")
        except Exception as collector_error:
            log.warning("Bağımsız Binance TR veri servisi kullanılamadı (%s): %s",
                        market_symbol, str(collector_error)[:160])
        try:
            reference_candles = get_btcturk_reference_klines(market_symbol, interval, limit)
            if reference_candles:
                return validate_15m_history(reference_candles, "BtcTurk referans")
        except Exception as reference_error:
            log.warning("BtcTurk referans mumları kullanılamadı (%s): %s",
                        market_symbol, str(reference_error)[:160])
    else:
        try:
            collector_candles = get_tr_collector_klines(market_symbol, interval, limit)
            if collector_candles:
                return collector_candles
        except Exception as collector_error:
            log.warning("Bağımsız Binance TR veri servisi başarısız (%s): %s",
                        market_symbol, str(collector_error)[:160])

    with tr_klines_cache_lock:
        cached = tr_klines_cache.get(cache_key)
        if cached and current - cached["ts"] < TR_KLINES_CACHE_SECONDS:
            if interval != "15m":
                return cached["data"]
            try:
                return validate_15m_history(cached["data"], "önbellek")
            except RuntimeError:
                pass

    with tr_api_lock:
        wait = tr_api_backoff_until - time.monotonic()
        if wait > 0:
            raise RuntimeError("Binance TR API hız sınırında; güvenli bekleme sürüyor.")
        spacing = TR_API_MIN_SPACING - (time.monotonic() - tr_api_last_call)
        if spacing > 0:
            time.sleep(spacing)
        tr_api_last_call = time.monotonic()
    response = requests.get(
        BINANCE_TR_KLINES_URL,
        params={"symbol": market_symbol, "interval": interval, "limit": limit},
        timeout=15
    )
    if response.status_code in (418, 429):
        delay = retry_after_seconds(response, 900 if response.status_code == 418 else 60)
        with tr_api_lock:
            tr_api_backoff_until = max(tr_api_backoff_until, time.monotonic() + delay)
        log.warning("Binance TR hız sınırı (%s); TR istekleri %s saniye durduruldu.", response.status_code, delay)
        response.raise_for_status()
    response.raise_for_status()
    payload = response.json()
    if isinstance(payload, list):
        data = payload
    elif isinstance(payload, dict):
        if payload.get("code") not in (0, "0", None):
            raise RuntimeError("Binance TR mum verisi alınamadı")
        data = payload.get("data") or []
        if not isinstance(data, list):
            raise RuntimeError("Binance TR mum verisi beklenmeyen formatta")
    else:
        raise RuntimeError("Binance TR mum verisi beklenmeyen formatta")
    data = normalize_market_klines(data, "Binance TR", interval)
    if interval == "15m":
        data = validate_15m_history(data, "doğrudan REST")
        market_data_sources[market_symbol] = "Binance TR (direct REST fallback)"
    with tr_klines_cache_lock:
        tr_klines_cache[cache_key] = {"ts": time.monotonic(), "data": data}
    return data


def scan_binance_tr_market():
    """Independent Binance TR scanner. Failures never overwrite the Global scanner state."""
    try:
        markets = get_binance_tr_symbols()
        if not markets:
            raise RuntimeError("Binance TR'de taranabilecek aktif TRY/USDT spot paritesi bulunamadı")
        # The candle stream subscription is the single source of truth for scanner pairs.
        # Do not independently rank ticker symbols here: that can race the stream worker
        # and send the scanner to a non-subscribed pair (then blocked REST fallback).
        with tr_ws_klines_lock:
            selected_symbols = set(tr_ws_kline_symbols)
        if not selected_symbols:
            raise RuntimeError("Binance TR mum WebSocket pariteleri henüz seçilmedi; güvenli tarama ertelendi.")
        available_symbols = {
            str(market.get("symbol") or "").replace("_", "").upper()
            for market in markets
        }
        selected_symbols &= available_symbols
        if not selected_symbols:
            raise RuntimeError("Binance TR mum akışı ile aktif spot pariteler eşleşmiyor; güvenli tarama ertelendi.")
        log.info("Binance TR taraması mum akışıyla aynı pariteleri kullanıyor: %s",
                 ",".join(sorted(selected_symbols)))
        # Re-attempt historical warmup only after the shared Retry-After cooldown expires.
        # A 418/429 never triggers a tight retry loop; the normal TR scan cadence governs retries.
        backfill_tr_candles_once(sorted(selected_symbols))
        selected = [
            market for market in markets
            if str(market.get("symbol") or "").replace("_", "").upper() in selected_symbols
        ]
        results = []
        last_error = None
        for market in selected:
            raw_symbol = str(market["symbol"]).replace("_", "")
            try:
                candles = get_binance_tr_klines(raw_symbol, "15m", 120)
                closed = completed_market_klines(candles)
                if len(closed) < 60:
                    continue
                data_source = market_data_sources.get(raw_symbol, "Binance TR")
                reference_only = data_source.startswith("BtcTurk referans")
                venue_label = "BtcTurk (referans)" if reference_only else "Binance TR"
                item = score_market(raw_symbol, closed, source=venue_label)
                item.update({
                    "exchange": venue_label,
                    "data_source": data_source,
                    "reference_only": reference_only,
                    "raw_symbol": raw_symbol,
                    "pair": market.get("symbol"),
                    "base_asset": market.get("baseAsset"),
                    "quote_asset": market.get("quoteAsset"),
                })
                results.append(item)
                # API pacing is enforced centrally to avoid request bursts.
            except Exception as exc:
                last_error = exc
                log.warning("Binance TR taraması atlandı %s: %s", raw_symbol, exc)
                response = getattr(exc, "response", None)
                if (response is not None and response.status_code in (418, 429)) or "hız sınırında" in str(exc).lower():
                    log.warning("Binance TR hız sınırı nedeniyle %s paritesi atlandı; diğer hazır pariteler taranmaya devam edecek.", raw_symbol)
                    continue
        results.sort(key=lambda item: item["score"], reverse=True)
        with lock:
            if results:
                state["tr_signals"] = results[:12]
                state["tr_last_scan"] = now()
                missing = sorted(selected_symbols - {str(item.get("raw_symbol") or "").upper() for item in results})
                state["tr_scan_error"] = (
                    f"Kısmi tarama: {len(results)}/{len(selected_symbols)} parite hazır. "
                    f"Mum geçmişi veya veri kaynağı bekleniyor: {', '.join(missing[:8])}"
                    if missing else None
                )
            else:
                state["tr_scan_error"] = (
                    str(last_error)[:180] if last_error and
                    ("mum geçmişi" in str(last_error).lower() or "mum akışı" in str(last_error).lower())
                    else "Binance TR mum verisi alınamadı veya hız sınırı aktif; önceki sonuçlar korunuyor."
                )
        return results
    except Exception as exc:
        with lock:
            state["tr_scan_error"] = str(exc)[:180]
        log.warning("Binance TR piyasa taraması başarısız: %s", exc)
        return []


def scan_market():
    try:
        tickers = get_24h_tickers()
        eligible = [t for t in tickers if t["symbol"].endswith("USDT")
                    and not any(q in t["symbol"] for q in ("UPUSDT","DOWNUSDT","BULLUSDT","BEARUSDT"))
                    and float(t.get("quoteVolume",0)) > 2_000_000]
        eligible.sort(key=lambda t: float(t.get("quoteVolume",0)), reverse=True)
        results = []
        for t in eligible[:12]:
            sym = t["symbol"]
            try:
                k = get_klines(sym, "15m", 120)
                # Only score completed candles; the live candle can repaint signals.
                closed = completed_market_klines(k)
                if len(closed) < 60:
                    continue
                results.append(score_market(sym, closed))
                time.sleep(0.04)
            except Exception as e:
                log.warning("Tarama atlandı %s: %s", sym, e)
                if "hız sınırında" in str(e).lower() or "rate limit" in str(e).lower():
                    break
        results.sort(key=lambda z:z["score"], reverse=True)
        with lock:
            if results:
                state["signals"] = results[:25]
                state["last_scan"] = now()
                state["scan_error"] = None
                state["market_status"] = "Piyasa verisi güncel"
            else:
                state["scan_error"] = "Binance mum verisi alınamadı veya hız sınırı aktif; önceki sonuçlar korunuyor."
                state["market_status"] = "Veri bekleniyor / hız sınırı"
        return results
    except Exception as e:
        with lock:
            state["scan_error"] = str(e)[:220]
            state["market_status"] = "Veri kaynağına erişilemiyor"
        log.error("Ana piyasa taraması veri kaynağı hatası: %s", e)
        return []


def evaluate_fast_radar(history, now_ms=None):
    """Evaluate volume, price momentum and early-opportunity stages independently."""
    now_ms = int(now_ms or time.time() * 1000)
    volume_signals, momentum_signals, early_signals = [], [], []
    for symbol, item in (history or {}).items():
        try:
            price=float(item.get("price") or 0); last_event=int(item.get("last_event_ms") or 0)
            if price<=0 or now_ms-last_event>30000: continue
            points=item.get("price_points") or []
            if len(points)<2: continue
            def change_over(ms):
                candidates=[p for p in points if int(p[0])<=now_ms-ms]
                if not candidates:return 0.0
                base=float(candidates[-1][1])
                return (price/base-1)*100 if base>0 else 0.0
            c1,c3,c5=change_over(60000),change_over(180000),change_over(300000)
            recent=[p for p in points if int(p[0])>=now_ms-180000]
            moves=[1 if float(b[1])>float(a[1]) else 0 for a,b in zip(recent,recent[1:])]
            uptick=sum(moves)/len(moves) if moves else 0.0
            buckets=item.get("volume_buckets") or []; minute=now_ms//60000
            current=float(buckets[-1][1]) if buckets and int(buckets[-1][0])==minute else 0.0
            completed=[float(b[1]) for b in buckets if int(b[0])<minute][-20:]
            baseline=sum(completed)/len(completed) if len(completed)>=5 else 0.0
            ratio=current/baseline if baseline>0 else 0.0
            common={"symbol":symbol,"price":price,"volume_ratio":round(ratio,2),
                    "quote_volume_1m":round(current,2),"change_1m":round(c1,2),
                    "change_3m":round(c3,2),"change_5m":round(c5,2),
                    "uptick_ratio":round(uptick,2)}
            if ratio>=3.0 and current>=5000 and completed:
                volume_signals.append(dict(common,score=min(100,int(35+min(ratio,8)*8)),
                    reasons=["Son dakika hacim farkı kendi geçmiş ortalamasının en az 3 katı"]))
            mscore=0; mreasons=[]
            if c1>=0.35: mscore+=35; mreasons.append("1 dk fiyat ivmesi pozitif")
            if c3>=0.75: mscore+=35; mreasons.append("3 dk fiyat ivmesi güçlü")
            if c5>=1.2: mscore+=30; mreasons.append("5 dk yükseliş devam ediyor")
            if mscore: momentum_signals.append(dict(common,score=min(100,mscore),reasons=mreasons))
            escore=0; ereasons=[]
            if ratio>=1.8 and current>=3000 and completed: escore+=35; ereasons.append("Hacim artışı teyidi")
            if max(c1,c3,c5)>=0.5: escore+=35; ereasons.append("Kısa vadeli fiyat ivmesi")
            if uptick>=0.60 and len(moves)>=3: escore+=30; ereasons.append("Yukarı yönlü fiyat adımları baskın")
            if escore>=65: early_signals.append(dict(common,score=escore,reasons=ereasons))
        except (TypeError,ValueError,IndexError,ZeroDivisionError): continue
    for group in (volume_signals,momentum_signals,early_signals):
        group.sort(key=lambda x:x["score"],reverse=True)
    combined={}
    for stage,rows in (("Hacim patlaması",volume_signals),("Fiyat ivmesi",momentum_signals),("Erken fırsat",early_signals)):
        for row in rows:
            item=combined.setdefault(row["symbol"],dict(row,stages=[]))
            item["stages"].append(stage)
            item["score"]=max(item["score"],row["score"])
    return volume_signals[:20],momentum_signals[:20],early_signals[:20],sorted(combined.values(),key=lambda x:x["score"],reverse=True)[:30]


def fast_scan_market():
    """Evaluate all observed Binance Global spot symbols without per-symbol REST fan-out."""
    try:
        with global_radar_history_lock:
            snapshot={s:{key:value for key,value in v.items() if key in {
                "price","last_event_ms","price_points","volume_buckets","bid","bid_qty",
                "ask","ask_qty","quote_volume_24h","high_24h","low_24h"
            }} for s,v in global_radar_history.items()}
            for item in snapshot.values():
                item["price_points"]=[list(p) for p in item.get("price_points",[])]
                item["volume_buckets"]=[list(b) for b in item.get("volume_buckets",[])]
        volumes,momentum,early,combined=evaluate_fast_radar(snapshot)
        opportunities=opportunity_engine.analyze_opportunities(snapshot)
        with lock:
            if snapshot:
                state["fast_volume_signals"]=volumes
                state["fast_momentum_signals"]=momentum
                state["fast_early_signals"]=early
                state["fast_signals"]=combined
                state["opportunity_signals"]=opportunities
                state["last_fast_scan"]=now()
                state["fast_scan_error"]=None
            else:
                state["fast_scan_error"]="Binance Global tüm-piyasa ticker WebSocket verisi henüz oluşmadı."
        return combined
    except Exception as exc:
        with lock: state["fast_scan_error"]=str(exc)[:220]
        log.warning("Fırsat ve risk analiz motoru başarısız: %s",exc)
        return []



def exchange():
    if not ccxt: raise RuntimeError("ccxt paketi kurulu değil")
    if not API_KEY or not API_SECRET: raise RuntimeError("Binance API anahtarları tanımlı değil")
    return ccxt.binance({"apiKey":API_KEY, "secret":API_SECRET, "enableRateLimit":True,
                         "options":{"defaultType":"spot"}})

def get_all_spot_prices(max_age=30):
    """Prefer fresh Global WebSocket marks, then shared REST/OKX snapshots."""
    now_mono = time.monotonic()
    with global_ws_prices_lock:
        ws_snapshot = {
            symbol: item["price"] for symbol, item in global_ws_prices.items()
            if now_mono - item.get("received_monotonic", 0) <= 15
        }
        ws_age = now_mono - max((item.get("received_monotonic", 0) for item in global_ws_prices.values()), default=0)
        ws_updated_at = global_ws_last_event_at
    if ws_snapshot and ws_age <= 15:
        with lock:
            price_cache["ticker_prices"] = ws_snapshot
            price_cache["ticker_ts"] = now_mono
            price_cache["ticker_updated_at"] = ws_updated_at or now()
            price_cache["ticker_source"] = "Binance Global WebSocket"
        return ws_snapshot
    with lock:
        prices = price_cache.get("ticker_prices", {})
        cached_at = price_cache.get("ticker_ts", 0)
        if prices and now_mono - cached_at < max_age:
            return prices
    try:
        try:
            tickers = public_get("/api/v3/ticker/price")
            fresh = {item["symbol"]: float(item["price"]) for item in tickers
                     if item.get("symbol") and item.get("price")}
            source = "Binance Global"
        except Exception as binance_error:
            rows = okx_public_get("/market/tickers", {"instType": "SPOT"})
            fresh = {}
            now_ms = int(time.time() * 1000)
            for item in rows:
                symbol = okx_symbol_to_binance(item.get("instId"))
                try:
                    event_ms = int(item.get("ts") or 0)
                    last_price = float(item.get("last") or 0)
                except (TypeError, ValueError):
                    continue
                if (symbol and item.get("instType", "SPOT") == "SPOT"
                        and last_price > 0 and event_ms > 0
                        and now_ms - 30_000 <= event_ms <= now_ms + 5_000):
                    fresh[symbol] = last_price
            if not fresh:
                raise RuntimeError("Binance ve OKX fiyat verisi alınamadı") from binance_error
            source = "OKX"
            log.warning("Canlı fiyatlar Binance yerine OKX public ticker kaynağından alınıyor.")
        with lock:
            price_cache["ticker_prices"] = fresh
            price_cache["ticker_ts"] = time.monotonic()
            price_cache["ticker_updated_at"] = now()
            price_cache["ticker_source"] = source
        return fresh
    except Exception as exc:
        with lock:
            stale = dict(price_cache.get("ticker_prices", {}))
            age = now_mono - price_cache.get("ticker_ts", 0)
        if stale and age <= 600:
            log.warning("Piyasa fiyatı geçici olarak eski önbellekten sunuluyor (%.0f sn).", age)
            return stale
        log.warning("Piyasa fiyatı geçici olarak alınamadı; uygulama çalışmaya devam ediyor: %s", exc)
        return stale



def get_global_symbol_price(symbol):
    """Resolve a single position mark even when the all-symbol WS snapshot omits it."""
    key = str(symbol or "").replace("_", "").upper()
    if not key:
        raise RuntimeError("Global pozisyon sembolü boş.")
    current = time.monotonic()
    with global_ws_prices_lock:
        item = global_ws_prices.get(key)
        if item and current - item.get("received_monotonic", 0) <= 15:
            return float(item["price"]), item.get("updated_at") or now(), "Binance Global WebSocket"
    errors = []
    try:
        row = public_get("/api/v3/ticker/price", {"symbol": key})
        if isinstance(row, dict) and str(row.get("symbol") or key).upper() == key:
            price = float(row.get("price") or 0)
            if price > 0:
                return price, now(), "Binance Global REST (sembol bazlı)"
        raise RuntimeError("Binance Global sembol bazlı ticker geçersiz.")
    except Exception as exc:
        errors.append(f"Binance: {str(exc)[:100]}")
    try:
        payload = _market_gateway_get(GLOBAL_DATA_SERVICE_URL + "/v1/tickers", {}, GLOBAL_DATA_SERVICE_TOKEN)
        rows = payload.get("tickers") or []
        for row in rows:
            if str(row.get("symbol") or "").replace("_", "").upper() == key:
                price = float(row.get("lastPrice") or 0)
                if price > 0:
                    return price, now(), "Bağımsız Global veri servisi"
        errors.append("Bağımsız Global servis sembolü döndürmedi")
    except Exception as exc:
        errors.append(f"Bağımsız servis: {str(exc)[:100]}")
    try:
        rows = okx_public_get("/market/tickers", {"instType": "SPOT"})
        now_ms = int(time.time() * 1000)
        for row in rows:
            if okx_symbol_to_binance(row.get("instId")) != key:
                continue
            event_ms = int(row.get("ts") or 0)
            price = float(row.get("last") or 0)
            if price > 0 and event_ms > 0 and now_ms - 30_000 <= event_ms <= now_ms + 5_000:
                return price, datetime.fromtimestamp(event_ms / 1000, tz=timezone.utc).isoformat(), "OKX spot ticker"
        errors.append("OKX spot listesinde güncel sembol bulunamadı")
    except Exception as exc:
        errors.append(f"OKX: {str(exc)[:100]}")
    raise RuntimeError("Global pozisyon için güncel sembol fiyatı alınamadı; " + " | ".join(errors))


def get_binance_tr_symbol_price(symbol, max_age=5):
    """Fetch a single Binance TR ticker as a paced fallback for quiet/missing WS symbols."""
    global tr_api_last_call, tr_api_backoff_until
    key = str(symbol or "").replace("_", "").upper()
    if not key:
        raise RuntimeError("Binance TR pozisyon sembolü boş.")
    current = time.monotonic()
    with tr_symbol_price_cache_lock:
        cached = tr_symbol_price_cache.get(key)
        if cached and current - cached["ts"] <= max_age:
            return cached["price"], cached["updated_at"], "Binance TR REST (son işlem önbelleği)"
    with tr_api_lock:
        wait = tr_api_backoff_until - time.monotonic()
        if wait > 0:
            raise RuntimeError("Binance TR API hız sınırında; sembol fiyatı güvenli beklemede.")
        spacing = TR_API_MIN_SPACING - (time.monotonic() - tr_api_last_call)
        if spacing > 0:
            time.sleep(spacing)
        tr_api_last_call = time.monotonic()
    # Binance TR documents recent trades on api.binance.me; unlike an assumed
    # ticker route, this endpoint is confirmed and carries an exchange event time.
    trades_url = BINANCE_TR_KLINES_URL.replace("/api/v1/klines", "/api/v3/trades")
    response = requests.get(trades_url, params={"symbol": key, "limit": 1}, timeout=12)
    if response.status_code in (418, 429):
        delay = retry_after_seconds(response, 900 if response.status_code == 418 else 60)
        with tr_api_lock:
            tr_api_backoff_until = max(tr_api_backoff_until, time.monotonic() + delay)
        log.warning("Binance TR sembol ticker hız sınırı (%s); %s saniye bekleniyor.",
                    response.status_code, delay)
        response.raise_for_status()
    response.raise_for_status()
    payload = response.json()
    if isinstance(payload, dict):
        if payload.get("code") not in (0, "0", None):
            raise RuntimeError("Binance TR son işlem verisi geçerli değil.")
        payload = payload.get("data") or []
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], dict):
        raise RuntimeError("Binance TR son işlem listesi boş veya beklenmeyen biçimde.")
    trade = payload[0]
    price = float(trade.get("price") or 0)
    event_ms = int(trade.get("time") or 0)
    if price <= 0 or not is_fresh_market_event(event_ms, max_age_seconds=30):
        raise RuntimeError("Binance TR son işlem fiyatı 30 saniyeden eski; güncel mark üretilmedi.")
    updated_at = datetime.fromtimestamp(event_ms / 1000, tz=timezone.utc).isoformat()
    with tr_symbol_price_cache_lock:
        tr_symbol_price_cache[key] = {"price": price, "updated_at": updated_at, "ts": time.monotonic()}
    return price, updated_at, "Binance TR REST (son işlem)"

def current_price_mark(symbol, exchange_name="global"):
    if exchange_name == "tr":
        key = str(symbol).replace("_", "").upper()
        with tr_position_book_lock:
            book = tr_position_book_prices.get(key)
            if book and time.monotonic() - book.get("received_monotonic", 0) <= 5:
                return float(book["bid"]), book["updated_at"], "Binance TR WebSocket (en iyi alış)"
        live = get_tr_websocket_price(symbol, max_age=15)
        if live:
            return float(live["price"]), live["updated_at"], "Binance TR WebSocket"
        try:
            return get_binance_tr_symbol_price(symbol)
        except Exception as ticker_error:
            log.warning("Binance TR pozisyon ticker yedeği başarısız (%s): %s",
                        str(symbol), str(ticker_error)[:150])
        candles = get_binance_tr_klines(symbol, "1m", 2)
        cache = tr_klines_cache.get((str(symbol).replace("_", ""), "1m", 2))
        if not candles or not cache or time.monotonic() - cache["ts"] > 60:
            raise RuntimeError("Binance TR canlı fiyatı güncel değil; stop/hedef kararı güvenlik için bekletildi.")
        age = max(0, time.monotonic() - cache["ts"])
        updated_at = datetime.fromtimestamp(time.time() - age, tz=timezone.utc).isoformat()
        return float(candles[-1][4]), updated_at, "Binance TR REST (1 dk mum önbelleği)"
    prices = get_all_spot_prices(max_age=5)
    with lock:
        age = time.monotonic() - price_cache.get("ticker_ts", 0)
        updated_at = price_cache.get("ticker_updated_at") or now()
    if age <= 30 and symbol in prices:
        return float(prices[symbol]), updated_at, price_cache.get("ticker_source") or "Bilinmeyen kaynak"
    # An active global WS feed can omit a quiet symbol. Resolve that position alone
    # instead of treating the entire fresh ticker snapshot as the symbol's price.
    return get_global_symbol_price(symbol)


def current_price(symbol, exchange_name="global"):
    return current_price_mark(symbol, exchange_name)[0]

def balance_key(exchange_name, quote_asset):
    return f"paper_balance_{exchange_name}_{quote_asset}"

def open_positions(exchange_name=None, quote_asset=None):
    sql = "SELECT * FROM trades WHERE status='OPEN'"
    params = []
    if exchange_name:
        sql += " AND exchange=?"; params.append(exchange_name)
    if quote_asset:
        sql += " AND quote_asset=?"; params.append(quote_asset)
    sql += " ORDER BY id DESC"
    with db() as c:
        return c.execute(sql, tuple(params)).fetchall()

def current_balance(exchange_name="global", quote_asset="USDT"):
    legacy = setting("paper_balance", PAPER_START_BALANCE) if exchange_name == "global" and quote_asset == "USDT" else PAPER_START_BALANCE
    return float(setting(balance_key(exchange_name, quote_asset), legacy))

def daily_realized_loss(exchange_name="global", quote_asset="USDT"):
    with db() as c:
        rows = c.execute("SELECT pnl FROM trades WHERE status='CLOSED' AND exchange=? AND quote_asset=? AND closed_at >= ?",
                         (exchange_name, quote_asset, datetime.now(timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).isoformat())).fetchall()
    return sum(float(r["pnl"]) for r in rows)

def portfolio_daily_pnl(exchange_name="global", quote_asset="USDT"):
    """Realized daily PnL plus fresh marked PnL; stale marks never affect risk decisions."""
    total = daily_realized_loss(exchange_name, quote_asset)
    with position_price_lock:
        marks = dict(position_price_cache)
    for trade in open_positions(exchange_name, quote_asset):
        mark = marks.get((exchange_name, trade["symbol"]), {})
        updated = mark.get("updated_at")
        try:
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(updated.replace("Z","+00:00"))).total_seconds() if updated else 999999
        except Exception:
            age = 999999
        if age > 30:
            return None
        current = float(mark["price"])
        qty = float(trade["amount"])
        total += (current-float(trade["entry"]))*qty-float(trade["entry_fee"] or 0)-current*qty*TRADING_FEE_RATE
    return total

def record_equity(exchange_name="global", quote_asset="USDT"):
    with db() as c:
        c.execute("INSERT INTO equity(ts,balance) VALUES(?,?)", (now(), current_balance(exchange_name, quote_asset)))

def risk_cooldown_active(exchange_name="global", quote_asset="USDT"):
    """Fail closed while a consecutive-loss cooldown is active."""
    value = setting(f"risk_cooldown_until_{exchange_name}_{quote_asset}")
    if not value:
        return False
    try:
        until = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if until.tzinfo is None:
            until = until.replace(tzinfo=timezone.utc)
        return until > datetime.now(timezone.utc)
    except (TypeError, ValueError):
        # A malformed persisted risk state must not silently permit new entries.
        return True


def activate_loss_cooldown(exchange_name, quote_asset, threshold=3, minutes=60):
    """Pause new entries after N consecutive realized losses in this portfolio."""
    with db() as c:
        rows = c.execute(
            "SELECT pnl FROM trades WHERE status='CLOSED' AND exchange=? AND quote_asset=? ORDER BY closed_at DESC, id DESC LIMIT ?",
            (exchange_name, quote_asset, threshold)
        ).fetchall()
    if len(rows) == threshold and all(float(row["pnl"] or 0) < 0 for row in rows):
        until = datetime.now(timezone.utc) + timedelta(minutes=minutes)
        set_setting(f"risk_cooldown_until_{exchange_name}_{quote_asset}", until.isoformat())
        log.warning("Risk cooldown activated for %s/%s after %s consecutive losses",
                    exchange_name, quote_asset, threshold)
    # A profitable close does not bypass an already active cooldown; expiry is time-based.


def market_shock_pause_active(exchange_name="global", quote_asset="USDT", now_ms=None):
    """Pause entries for 15 minutes after a >=2.5% BTC move within about one minute."""
    key = f"risk_market_shock_until_{exchange_name}_{quote_asset}"
    stored = setting(key)
    if stored:
        try:
            until = datetime.fromisoformat(str(stored).replace("Z", "+00:00"))
            if until.tzinfo is None:
                until = until.replace(tzinfo=timezone.utc)
            if until > datetime.now(timezone.utc):
                return True
        except (TypeError, ValueError):
            return True

    now_ms = int(now_ms or time.time() * 1000)
    with global_radar_history_lock:
        item = global_radar_history.get("BTCUSDT") or {}
        points = [list(point) for point in (item.get("price_points") or [])]
    if len(points) < 2:
        return False
    latest_time, latest_price = int(points[-1][0]), float(points[-1][1])
    # A stale benchmark must not be mistaken for a current market shock.
    if latest_price <= 0 or now_ms - latest_time > 20_000 or latest_time > now_ms + 5_000:
        return False
    baseline = [point for point in points[:-1]
                if int(point[0]) <= latest_time - 60_000 and float(point[1]) > 0]
    if not baseline:
        return False
    base_time, base_price = int(baseline[-1][0]), float(baseline[-1][1])
    if latest_time - base_time < 50_000:
        return False
    move_pct = abs(latest_price / base_price - 1.0)
    if move_pct < 0.025:
        return False
    until = datetime.now(timezone.utc) + timedelta(minutes=15)
    set_setting(key, until.isoformat())
    log.warning("Market shock pause activated for %s/%s: BTC moved %.2f%% in about one minute",
                exchange_name, quote_asset, move_pct * 100)
    return True


def open_paper_trade(signal, exchange_name="global"):
    if state["mode"] == "live":
        log.warning("Canlı emir engellendi: korumalı canlı emir yürütücüsü henüz etkin değil.")
        return False
    if setting("risk_emergency_stop", "0") == "1":
        return False
    quote_asset = "USDT" if exchange_name == "global" else str(signal.get("quote_asset") or "TRY").upper()
    if risk_cooldown_active(exchange_name, quote_asset):
        return False
    if market_shock_pause_active(exchange_name, quote_asset):
        return False
    if exchange_name not in ("global", "tr") or quote_asset not in ("USDT", "TRY"):
        return False
    if signal.get("price_stale") or signal.get("crash") or signal.get("score", 0) < 70:
        return False
    # New scanner decisions must explicitly agree on BUY; legacy test/manual signals
    # without this optional field retain their existing paper-only behavior.
    if signal.get("decision") not in (None, "BUY"):
        return False
    # Once a trained model is available, the paper engine requires an explicit AI BUY.
    # Before training, the existing technical-rules paper behavior remains unchanged.
    if signal.get("ai_prediction") and signal.get("ai_prediction").get("decision") != "BUY":
        return False
    balance = current_balance(exchange_name, quote_asset)
    daily_pnl = portfolio_daily_pnl(exchange_name, quote_asset)
    if daily_pnl is None or daily_pnl <= -balance*MAX_DAILY_LOSS:
        return False
    symbol = str(signal.get("symbol") or signal.get("raw_symbol") or "").replace("_", "")
    if not symbol or float(signal.get("price") or 0) <= 0:
        return False
    existing = open_positions(exchange_name, quote_asset)
    if len(existing) >= MAX_POSITIONS or any(p["symbol"] == symbol for p in existing):
        return False
    price = float(signal["price"])
    atr_pct = float((signal.get("indicators") or {}).get("atr_pct") or 1.4) / 100
    stop_pct = min(0.04, max(0.012, atr_pct*1.8))
    if balance <= 0: return False
    notional = min((balance*RISK_PER_TRADE)/stop_pct, balance*0.25)
    entry_price = price*(1+SIMULATED_SLIPPAGE)
    qty = notional/entry_price
    entry_fee = notional*TRADING_FEE_RATE
    if notional < (10 if quote_asset == "USDT" else 100) or notional+entry_fee > balance: return False
    stop, target = entry_price*(1-stop_pct), entry_price*(1+stop_pct*2)
    key = balance_key(exchange_name, quote_asset)
    with db() as c:
        row = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        cash = float(row["value"]) if row else balance
        count = c.execute("SELECT COUNT(*) AS n FROM trades WHERE status='OPEN' AND exchange=? AND quote_asset=?",
                          (exchange_name, quote_asset)).fetchone()["n"]
        duplicate = c.execute("SELECT id FROM trades WHERE status='OPEN' AND exchange=? AND quote_asset=? AND symbol=?",
                              (exchange_name, quote_asset, symbol)).fetchone()
        if cash < notional+entry_fee or count >= MAX_POSITIONS or duplicate: return False
        c.execute("UPDATE settings SET value=? WHERE key=?", (str(cash-notional-entry_fee), key))
        c.execute("""INSERT INTO trades(symbol,side,entry,amount,stop,target,status,mode,opened_at,
                     high_water,trailing_stop,entry_fee,exit_fee,last_checked_at,peak_pnl_pct,exchange,quote_asset)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (symbol,"BUY",entry_price,qty,stop,target,"OPEN","paper",now(),entry_price,None,entry_fee,0,now(),0,exchange_name,quote_asset))
    record_equity(exchange_name, quote_asset)
    return True

def close_trade(trade, price, reason):
    if trade["mode"] == "live":
        log.error("Canlı pozisyon kapatma engellendi; borsa hesabı manuel kontrol edilmeli.")
        return False
    qty, entry = float(trade["amount"]), float(trade["entry"])
    exit_price = float(price)*(1-SIMULATED_SLIPPAGE)
    exit_fee = exit_price*qty*TRADING_FEE_RATE
    entry_fee = float(trade["entry_fee"] or 0)
    pnl = (exit_price-entry)*qty-entry_fee-exit_fee
    exchange_name = trade["exchange"] or "global"
    quote_asset = trade["quote_asset"] or "USDT"
    key = balance_key(exchange_name, quote_asset)
    with db() as c:
        cur = c.execute("""UPDATE trades SET exit=?,pnl=?,status='CLOSED',closed_at=?,reason=?,
                           exit_fee=?,last_checked_at=? WHERE id=? AND status='OPEN'""",
                        (exit_price,pnl,now(),reason,exit_fee,now(),trade["id"]))
        if cur.rowcount:
            row = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            cash = float(row["value"]) if row else PAPER_START_BALANCE
            c.execute("UPDATE settings SET value=? WHERE key=?", (str(cash+exit_price*qty-exit_fee), key))
    if cur.rowcount:
        record_equity(exchange_name, quote_asset)
        activate_loss_cooldown(exchange_name, quote_asset)
    return bool(cur.rowcount)

def position_5m_crash_detected(symbol, exchange_name):
    """Return True only when fresh 5m candles confirm a sharp drop; missing data is non-fatal."""
    try:
        candles = (get_binance_tr_klines(symbol, "5m", 4) if exchange_name == "tr"
                   else get_klines(symbol, "5m", 4))
        closed = candles[:-1]
        if len(closed) >= 2:
            prev, last = float(closed[-2][4]), float(closed[-1][4])
            return prev > 0 and last / prev - 1 <= -0.025
    except Exception as exc:
        # The live mark and hard stop/target are already checked independently.
        # A rate-limited auxiliary candle request must not abort position management.
        log.warning("5 dk ani düşüş kontrolü geçici olarak atlandı (%s): %s",
                    symbol, str(exc)[:160])
    return False


def manage_positions():
    for trade in open_positions():
        try:
            exchange_name = trade["exchange"] or "global"
            price, price_updated_at, price_source = current_price_mark(trade["symbol"], exchange_name)
            entry, initial_stop = float(trade["entry"]), float(trade["stop"])
            risk_unit = max(entry-initial_stop, entry*0.005)
            high_water = max(float(trade["high_water"] or entry), price)
            peak_pct = max(float(trade["peak_pnl_pct"] or 0), (high_water/entry-1)*100)
            trailing = float(trade["trailing_stop"] or 0)
            if TRAILING_STOP_ENABLED and high_water >= entry+risk_unit:
                trailing = max(trailing, entry+entry*TRADING_FEE_RATE*2, high_water-risk_unit)
            effective_stop = max(initial_stop, trailing)
            with position_price_lock:
                position_price_cache[(exchange_name, trade["symbol"])] = {
                    "price":price, "updated_at":price_updated_at, "source":price_source
                }
            with db() as c:
                c.execute("""UPDATE trades SET high_water=?,trailing_stop=?,peak_pnl_pct=?,last_checked_at=?
                             WHERE id=? AND status='OPEN'""",
                          (high_water,trailing if trailing else None,peak_pct,now(),trade["id"]))
            if price <= effective_stop:
                close_trade(trade,price,"İz süren stop" if trailing and effective_stop==trailing else "Zarar durdur")
                continue
            if price >= float(trade["target"]):
                close_trade(trade,price,"Kâr hedefi")
                continue
            candle_key = (exchange_name, trade["symbol"])
            last_candle_check = position_candle_check.get(candle_key, 0)
            if time.monotonic()-last_candle_check >= 300:
                # Set before request: blocked REST calls must not be retried every position cycle.
                position_candle_check[candle_key] = time.monotonic()
                if position_5m_crash_detected(trade["symbol"], exchange_name):
                    close_trade(trade,price,"5 dk ani düşüş koruması")
                    continue
            opened = datetime.fromisoformat(str(trade["opened_at"]).replace("Z","+00:00"))
            age_hours = (datetime.now(timezone.utc)-opened).total_seconds()/3600
            if age_hours>=MAX_HOLD_HOURS and price<entry*1.005:
                close_trade(trade,price,"Maksimum elde tutma süresi")
        except RuntimeError as exc:
            # Expected while market data is rate-limited; avoid traceback spam.
            if "fiyat" not in str(exc).lower() and "hız sınırında" not in str(exc).lower():
                log.warning("Pozisyon fiyatı geçici olarak kontrol edilemedi (%s): %s", trade["symbol"], exc)
        except Exception:
            log.exception("Pozisyon yönetimi hatası: %s",trade["symbol"])

def ai_training_worker():
    try:
        candle_sets = []
        tickers = get_24h_tickers()
        eligible = [t for t in tickers if str(t.get("symbol","")).endswith("USDT")
                    and float(t.get("quoteVolume",0) or 0) > 2_000_000]
        eligible.sort(key=lambda item: float(item.get("quoteVolume",0) or 0), reverse=True)
        for ticker in eligible[:8]:
            symbol = ticker["symbol"]
            try:
                candles = get_klines(symbol, "15m", 1000)[:-1]
                if len(candles) >= 100:
                    candle_sets.append((symbol, candles))
            except Exception as exc:
                log.warning("AI Global eğitim verisi atlandı %s: %s", symbol, exc)
        try:
            for market in get_binance_tr_symbols()[:6]:
                symbol = str(market.get("symbol") or "").replace("_", "")
                try:
                    candles = get_binance_tr_klines(symbol, "15m", 1000)[:-1]
                    if len(candles) >= 100:
                        candle_sets.append(("TR:" + symbol, candles))
                except Exception as exc:
                    log.warning("AI TR eğitim verisi atlandı %s: %s", symbol, exc)
        except Exception as exc:
            log.warning("AI TR eğitim verisi alınamadı: %s", exc)
        samples = ai_engine.build_training_rows(candle_sets, horizon=4, step=3)
        result = ai_engine.train_model(samples)
        with ai_training_lock:
            ai_training_state.update({"result": result, "error": None, "finished_at": now()})
    except Exception as exc:
        log.exception("AI model eğitimi başarısız")
        with ai_training_lock:
            ai_training_state.update({"error": str(exc)[:400], "finished_at": now()})
    finally:
        with ai_training_lock:
            ai_training_state["running"] = False


def start_ai_training():
    with ai_training_lock:
        if ai_training_state["running"]:
            return False
        ai_training_state.update({"running": True, "started_at": now(), "finished_at": None,
                                  "result": None, "error": None})
    threading.Thread(target=ai_training_worker, daemon=True, name="ai-model-training").start()
    return True


def worker():
    # Separate clocks keep the slower trend scan independent from the fast radar.
    next_main_scan = 0
    next_fast_scan = 0
    next_tr_scan = 0
    next_position_check = 0
    while True:
        current = time.monotonic()
        if current >= next_main_scan:
            try:
                results = scan_market()
                if setting("bot_enabled", "0") == "1" and setting("trade_exchange", "global") == "global":
                    for signal in results[:15]:
                        open_paper_trade(signal)
                elif setting("bot_enabled", "0") == "1":
                    log.info("Binance TR seçili: TR uyumlu sanal pozisyon yöneticisi doğrulanana kadar otomatik işlem açılmıyor.")
            except Exception:
                log.exception("Ana piyasa taraması başarısız")
            next_main_scan = time.monotonic() + SCAN_INTERVAL
        if current >= next_fast_scan:
            try:
                fast_scan_market()
            except Exception:
                log.exception("Hızlı fırsat taraması döngüsü başarısız")
            next_fast_scan = time.monotonic() + FAST_SCAN_INTERVAL
        if current >= next_tr_scan:
            try:
                tr_results = scan_binance_tr_market()
                if setting("bot_enabled", "0") == "1" and setting("trade_exchange", "global") == "tr":
                    for signal in tr_results[:12]:
                        open_paper_trade(signal, "tr")
            except Exception:
                log.exception("Binance TR piyasa taraması döngüsü başarısız")
            next_tr_scan = max(time.monotonic() + max(SCAN_INTERVAL, 300), tr_api_backoff_until + 2)
        if current >= next_position_check:
            try:
                # Stop/target monitoring continues even when new entries are stopped.
                manage_positions()
            except Exception:
                log.exception("Pozisyon kontrolü başarısız")
            next_position_check = time.monotonic() + POSITION_CHECK_INTERVAL
        time.sleep(1)

def ensure_worker():
    # Flask may serve simultaneous requests; start exactly one background worker.
    with lock:
        if state["thread_started"]:
            return
        state["thread_started"] = True
    start_global_websocket()
    start_tr_websocket()
    start_tr_position_book_websocket()
    whale_tracker.start()
    threading.Thread(target=worker, daemon=True, name="market-worker").start()

@app.route("/")
def index():
    ensure_worker()
    selected_exchange = setting("trade_exchange", "global")
    selected_quote = "USDT" if selected_exchange == "global" else "TRY"
    with db() as c:
        trades = c.execute("SELECT * FROM trades ORDER BY id DESC LIMIT 30").fetchall()
        stats = c.execute("""SELECT COUNT(*) total, SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END) wins,
                            COALESCE(SUM(pnl),0) pnl FROM trades
                            WHERE status='CLOSED' AND exchange=? AND quote_asset=?""",
                          (selected_exchange, selected_quote)).fetchone()
    with ai_training_lock:
        training_snapshot = dict(ai_training_state)
    return render_template("index.html", state=state, trades=trades, stats=stats,
                           balance=current_balance(selected_exchange, selected_quote), positions=open_positions(),
                           portfolio_exchange=selected_exchange, portfolio_quote=selected_quote,
                           trade_exchange=setting("trade_exchange", "global"),
                           bot_enabled=setting("bot_enabled","0")=="1",
                           risk_emergency_stop=setting("risk_emergency_stop","0")=="1",
                           risk_per_trade=RISK_PER_TRADE, max_daily_loss=MAX_DAILY_LOSS,
                           max_positions=MAX_POSITIONS,
                           ai_status=ai_engine.model_status(), ai_training=training_snapshot,
                           live_allowed=ALLOW_LIVE and bool(API_KEY and API_SECRET))

@app.post("/control")
def control():
    action = request.form.get("action")
    if action == "exchange":
        requested_exchange = request.form.get("trade_exchange", "global")
        if requested_exchange in ("global", "tr"):
            set_setting("trade_exchange", requested_exchange)
            flash("Seçilen işlem borsası: " + ("Binance Global" if requested_exchange == "global" else "Binance TR") + ". Gerçek emirler kapalı; sanal işlem yönlendirmesi ayrıca doğrulanıyor.")
    elif action == "start":
        if state["mode"] == "live":
            flash("Gerçek emir gönderimi güvenlik nedeniyle kapalı. Korumalı canlı emir altyapısı tamamlanmalı.")
        else:
            set_setting("bot_enabled","1")
            flash("Bot başlatıldı.")
    elif action == "stop":
        set_setting("bot_enabled","0")
        flash("Yeni işlemler durduruldu. Açık pozisyonların stop/hedef takibi devam eder.")
    elif action == "emergency_stop":
        set_setting("risk_emergency_stop", "1")
        set_setting("bot_enabled", "0")
        flash("ACİL DURDURMA AKTİF: Yeni sanal pozisyon girişleri engellendi. Açık pozisyonların stop/hedef takibi devam eder.")
    elif action == "emergency_resume":
        set_setting("risk_emergency_stop", "0")
        flash("Acil durdurma kaldırıldı. Bot ayrıca Başlat düğmesiyle çalıştırılabilir.")
    elif action == "mode":
        requested = request.form.get("mode","paper")
        if requested == "live":
            flash("Gerçek işlem modu henüz etkinleştirilemez. Binance bağlantısı salt-okunur test modundadır.")
        else:
            state["mode"] = requested
            flash("Çalışma modu: " + ("Gerçek işlem" if requested=="live" else "Sanal işlem"))
    return redirect(url_for("index"))

@app.post("/scan")
def scan():
    results = scan_market()
    if results:
        flash("Piyasa taraması tamamlandı: %s coin analiz edildi." % len(results))
    else:
        with lock:
            reason = state.get("scan_error") or "Henüz kullanılabilir piyasa verisi yok."
        flash("Piyasa taraması tamamlanamadı: " + str(reason)[:180])
    return redirect(url_for("index"))

@app.get("/api/klines")
def api_klines():
    """Return exchange-specific historical candles for the dashboard chart."""
    exchange_name = str(request.args.get("exchange") or "global").lower()
    symbol = str(request.args.get("symbol") or "").replace("_", "").upper().strip()
    interval = str(request.args.get("interval") or "15m")
    allowed_intervals = {"1m", "5m", "15m", "30m", "1h", "2h", "4h", "1d", "1w"}
    try:
        limit = min(500, max(20, int(request.args.get("limit") or 200)))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "Geçersiz mum sayısı."}), 400
    if exchange_name not in ("global", "tr") or interval not in allowed_intervals:
        return jsonify({"ok": False, "error": "Borsa veya zaman aralığı desteklenmiyor."}), 400
    if not symbol or len(symbol) > 30 or not symbol.isalnum():
        return jsonify({"ok": False, "error": "Geçerli bir coin paritesi gir."}), 400
    try:
        source = "Binance Global"
        if exchange_name == "global":
            if not symbol.endswith("USDT"):
                return jsonify({"ok": False, "error": "Global pariteleri USDT ile bitmelidir."}), 400
            candles = get_klines(symbol, interval, limit)
            source = market_data_sources.get(symbol, "Binance Global")
        else:
            # For the subscribed TR 15m pairs, charts can display the accumulating
            # native history immediately; signal generation still independently
            # requires 60 completed candles.
            if interval == "15m":
                with tr_ws_klines_lock:
                    subscribed = symbol in tr_ws_kline_symbols
                    history = list(tr_ws_klines.get((symbol, interval), []))
                    symbol_last_message = tr_ws_kline_symbol_last_message_monotonic.get(symbol)
                    age = time.monotonic() - symbol_last_message if symbol_last_message else None
                if subscribed and age is not None and age <= 60:
                    candles = [item["row"] for item in history[-limit:]]
                    source = "Binance TR WebSocket"
                else:
                    candles = get_binance_tr_klines(symbol, interval, limit)
                    source = "Binance TR"
            else:
                candles = get_binance_tr_klines(symbol, interval, limit)
                source = "Binance TR"
        normalized = []
        for row in candles[-limit:]:
            if not isinstance(row, (list, tuple)) or len(row) < 6:
                continue
            try:
                normalized.append({
                    "time": int(row[0]), "open": float(row[1]), "high": float(row[2]),
                    "low": float(row[3]), "close": float(row[4]), "volume": float(row[5])
                })
            except (TypeError, ValueError, OverflowError):
                continue
        if not normalized:
            return jsonify({"ok": False, "error": "Bu parite ve zaman aralığı için geçmiş mum verisi henüz bulunamadı.",
                            "source": source, "candles": []}), 503
        return jsonify({"ok": True, "exchange": exchange_name, "symbol": symbol,
                        "interval": interval, "source": source, "count": len(normalized),
                        "candles": normalized})
    except Exception as exc:
        return jsonify({"ok": False, "error": str(exc)[:220], "candles": []}), 503


@app.get("/api/prices")
def api_prices():
    # Serve displayed coins from one shared ticker snapshot, not one request per coin.
    with lock:
        symbols = [s["symbol"] for s in state["signals"][:25]]
    prices = get_all_spot_prices(max_age=15)
    selected = {symbol: prices[symbol] for symbol in symbols if symbol in prices}
    with lock:
        updated = price_cache.get("ticker_updated_at") or price_cache.get("updated_at")
        stale = time.monotonic() - price_cache.get("ticker_ts", 0) > 30
        source = price_cache.get("ticker_source") or "Bilinmeyen kaynak"
    return jsonify({"prices": selected, "updated_at": updated or now(), "source": source, "stale": stale})

@app.get("/api/status")
def api_status():
    with global_ws_prices_lock:
        global_cached_symbols = list(global_ws_prices.keys())
        global_message_at = global_ws_last_message_at
        global_event_at = global_ws_last_event_at
        global_message_count = global_ws_total_messages
    try:
        global_message_age = max(0, (datetime.now(timezone.utc) - datetime.fromisoformat(global_message_at.replace("Z","+00:00"))).total_seconds()) if global_message_at else None
    except Exception:
        global_message_age = None
    with tr_ws_klines_lock:
        tr_kline_symbols_snapshot = sorted(tr_ws_kline_symbols)
        tr_kline_closed_counts = {
            symbol: sum(1 for item in tr_ws_klines.get((symbol, "15m"), []) if item.get("closed"))
            for symbol in tr_kline_symbols_snapshot
        }
        tr_kline_last_message_snapshot = tr_ws_kline_last_message_at
        tr_kline_message_age_snapshot = (
            round(max(0, time.monotonic() - tr_ws_kline_last_message_monotonic), 1)
            if tr_ws_kline_last_message_monotonic else None
        )
        tr_kline_total_messages_snapshot = tr_ws_kline_total_messages
        tr_kline_symbol_ages = {
            symbol: (
                round(max(0, time.monotonic() - tr_ws_kline_symbol_last_message_monotonic[symbol]), 1)
                if symbol in tr_ws_kline_symbol_last_message_monotonic else None
            )
            for symbol in tr_kline_symbols_snapshot
        }
        tr_kline_connected_snapshot = tr_ws_kline_connected
    with tr_ws_prices_lock:
        tr_cached_symbols = list(tr_ws_prices.keys())
        tr_message_at = tr_ws_last_message_at
        tr_event_at = tr_ws_last_event_at
        tr_message_count = tr_ws_total_messages
        tr_last_message_symbol_count = tr_ws_last_message_symbol_count
    try:
        tr_message_age = max(0, (datetime.now(timezone.utc) - datetime.fromisoformat(tr_message_at.replace("Z","+00:00"))).total_seconds()) if tr_message_at else None
    except Exception:
        tr_message_age = None
    with lock:
        global_price_age = max(0, time.monotonic() - price_cache.get("ticker_ts", 0)) if price_cache.get("ticker_ts") else None
        global_price_source = price_cache.get("ticker_source") or "Bilinmeyen kaynak"
        global_price_updated_at = price_cache.get("ticker_updated_at")
        return jsonify({"running":setting("bot_enabled","0")=="1","mode":state["mode"],
                        "last_scan":state["last_scan"],"last_fast_scan":state["last_fast_scan"],
                        "status":state["market_status"],"error":state["scan_error"],
                        "signals":state["signals"][:15],"fast_signals":state["fast_signals"],
                        "fast_volume_signals":state["fast_volume_signals"],
                        "fast_momentum_signals":state["fast_momentum_signals"],
                        "fast_early_signals":state["fast_early_signals"],
                        "opportunity_signals":state["opportunity_signals"],
                        "opportunity_ai_status":state["opportunity_ai_status"],
                        "fast_scan_error":state["fast_scan_error"],
                        "tr_signals":state["tr_signals"], "tr_last_scan":state["tr_last_scan"],
                        "tr_scan_error":state["tr_scan_error"],
                        "trade_exchange":setting("trade_exchange", "global"),
                        "tr_api_cooldown_active": time.monotonic() < tr_api_backoff_until,
                        "tr_api_cooldown_remaining_seconds": round(max(0, tr_api_backoff_until - time.monotonic()), 1),
                        "okx_api_cooldown_active": time.monotonic() < okx_backoff_until,
                        "okx_api_cooldown_remaining_seconds": round(max(0, okx_backoff_until - time.monotonic()), 1),
                        "okx_cached_market_data_snapshots": len(okx_response_cache),
                        "global_candle_data_sources": dict(sorted(market_data_sources.items())[:30]),
                        "global_websocket_connected": global_ws_connected,
                        "global_websocket_last_message_at": global_message_at,
                        "global_websocket_last_event_at": global_event_at,
                        "global_websocket_message_age_seconds": round(global_message_age, 1) if global_message_age is not None else None,
                        "global_websocket_stream_healthy": bool(global_ws_connected and global_message_age is not None and global_message_age <= 30),
                        "global_websocket_total_messages": global_message_count,
                        "global_websocket_symbols_cached": len(global_cached_symbols),

                        "tr_websocket_connected": tr_ws_connected,
                        "tr_kline_websocket_connected": tr_kline_connected_snapshot,
                        "tr_kline_websocket_last_message_at": tr_kline_last_message_snapshot,
                        "tr_kline_websocket_message_age_seconds": tr_kline_message_age_snapshot,
                        "tr_kline_websocket_total_messages": tr_kline_total_messages_snapshot,
                        "tr_kline_websocket_symbols": tr_kline_symbols_snapshot,
                        "tr_kline_websocket_symbol_message_age_seconds": tr_kline_symbol_ages,
                        "tr_kline_websocket_closed_candles": tr_kline_closed_counts,
                        "tr_websocket_last_message_at": tr_message_at,
                        "tr_websocket_last_event_at": tr_event_at,
                        "tr_websocket_message_age_seconds": round(tr_message_age, 1) if tr_message_age is not None else None,
                        "tr_websocket_stream_healthy": bool(tr_ws_connected and tr_message_age is not None and tr_message_age <= 30),
                        "tr_websocket_total_messages": tr_message_count,
                        "tr_websocket_last_message_symbol_count": tr_last_message_symbol_count,
                        "tr_websocket_symbols_cached": len(tr_cached_symbols),
                        "tr_websocket_cached_symbols": tr_cached_symbols[:20],
                        "global_price_source": global_price_source,
                        "global_price_updated_at": global_price_updated_at,
                        "global_price_age_seconds": round(global_price_age, 1) if global_price_age is not None else None})

@app.get("/api/whales")
def api_whales():
    """Return public large-taker-trade events and rolling one-minute flow."""
    return jsonify(whale_tracker.snapshot())

@app.get("/api/ai/status")
def api_ai_status():
    with ai_training_lock:
        training_snapshot = dict(ai_training_state)
    return jsonify({"model": ai_engine.model_status(), "training": training_snapshot})


@app.post("/ai/train")
def start_ai_training_route():
    if start_ai_training():
        flash("Yapay zekâ modeli için Global ve TR geçmiş mum verileri toplanıyor. Eğitim arka planda sürüyor.")
    else:
        flash("AI model eğitimi zaten devam ediyor.")
    return redirect(url_for("index"))


@app.post("/ai/explain")
def ai_explain_route():
    symbol = str(request.form.get("symbol") or "").upper().strip()
    candidates = list(state.get("signals") or []) + list(state.get("tr_signals") or [])
    selected = next((item for item in candidates if item.get("symbol") == symbol), None)
    if not selected:
        flash("Açıklama için tarama listesindeki bir sembolü gir.")
    else:
        result = ai_engine.ollama_explain(selected)
        if result.get("available"):
            flash("Llama açıklaması (" + result.get("model", "Ollama") + "): " + result.get("explanation", ""))
        else:
            flash("Llama bağlantısı hazır değil: " + result.get("reason", "Ollama erişilemiyor"))
    return redirect(url_for("index"))


@app.get("/api/positions")
def api_positions():
    with position_price_lock:
        marks = dict(position_price_cache)
    result = []
    for row in open_positions():
        item = dict(row)
        exchange_name = item.get("exchange") or "global"
        mark = marks.get((exchange_name, item["symbol"]), {})
        current, entry, qty = float(mark.get("price") or item["entry"]), float(item["entry"]), float(item["amount"])
        item["effective_stop"] = max(float(item["stop"]),float(item.get("trailing_stop") or 0))
        item["price_updated_at"] = mark.get("updated_at")
        item["price_source"] = mark.get("source")
        updated = mark.get("updated_at")
        try:
            age = (datetime.now(timezone.utc)-datetime.fromisoformat(updated.replace("Z","+00:00"))).total_seconds() if updated else 999999
        except Exception:
            age = 999999
        item["price_stale"] = age > 30
        # Never present the entry price as if it were a live mark when no fresh quote exists.
        item["current_price"] = None if item["price_stale"] else current
        item["unrealized_pnl"] = None if item["price_stale"] else (
            (current-entry)*qty-float(item.get("entry_fee") or 0)-current*qty*TRADING_FEE_RATE
        )
        item["unrealized_pct"] = None if item["price_stale"] else (((current/entry)-1)*100 if entry else 0)
        item["exchange"] = exchange_name
        item["quote_asset"] = item.get("quote_asset") or "USDT"
        result.append(item)
    return jsonify(result)

@app.get("/api/portfolios")
def api_portfolios():
    result = []
    for exchange_name, quote in (("global","USDT"),("tr","USDT"),("tr","TRY")):
        with db() as c:
            row = c.execute("SELECT COUNT(*) n FROM trades WHERE status='OPEN' AND exchange=? AND quote_asset=?",
                            (exchange_name, quote)).fetchone()
        result.append({"exchange":exchange_name,"quote_asset":quote,
                       "balance":current_balance(exchange_name,quote),"open_positions":int(row["n"])})
    return jsonify(result)

@app.get("/api/trades")
def api_trades():
    with db() as c: rows=c.execute("SELECT * FROM trades ORDER BY id DESC LIMIT 100").fetchall()
    return jsonify([dict(r) for r in rows])

def binance_global_api_key_permissions():
    """Read API-key scopes from Binance; signed USER_DATA request only."""
    params = {"timestamp": int(time.time() * 1000), "recvWindow": 5000}
    query = urlencode(params)
    signature = hmac.new(API_SECRET.encode("utf-8"), query.encode("utf-8"), hashlib.sha256).hexdigest()
    response = requests.get(
        "https://api.binance.com/sapi/v1/account/apiRestrictions",
        params={**params, "signature": signature},
        headers={"X-MBX-APIKEY": API_KEY},
        timeout=10,
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise RuntimeError("Binance API key permission response is invalid.")
    return payload


@app.get("/api/binance/account")
def binance_account_readonly():
    """Read-only account check; reject trading/withdrawal scopes and missing IP allowlist."""
    if not API_KEY or not API_SECRET:
        return jsonify({"ok": False, "message": "Binance API anahtarları sunucu ortamına eklenmemiş."}), 409
    try:
        permissions = binance_global_api_key_permissions()
        key_reading = permissions.get("enableReading") is True
        key_trading = permissions.get("enableSpotAndMarginTrading") is True
        key_withdrawals = permissions.get("enableWithdrawals") is True
        ip_restricted = permissions.get("ipRestrict") is True
        if not key_reading:
            return jsonify({"ok": False, "message": "API anahtarında okuma izni etkin değil."}), 403
        if key_trading or key_withdrawals:
            return jsonify({
                "ok": False,
                "message": "Güvenlik kontrolü başarısız: API anahtarında alım-satım veya para çekme izni açık. Bu anahtarla bağlantı reddedildi.",
                "api_key_permissions": {"trading": key_trading, "withdrawals": key_withdrawals},
                "live_orders_enabled": False,
            }), 403
        if not ip_restricted:
            return jsonify({
                "ok": False,
                "message": "Güvenlik kontrolü başarısız: Binance API anahtarında IP izin listesi etkin değil.",
                "live_orders_enabled": False,
            }), 403
        balance = exchange().fetch_balance()
        usdt = balance.get("USDT") or {}
        return jsonify({
            "ok": True,
            "exchange": "Binance Global Spot",
            "permissions_test": "read-only API-key scope + IP restriction + balance query",
            "api_key_permissions": {
                "reading": key_reading, "trading": key_trading,
                "withdrawals": key_withdrawals, "ip_restricted": ip_restricted,
            },
            "usdt_free": float(usdt.get("free") or 0),
            "usdt_used": float(usdt.get("used") or 0),
            "usdt_total": float(usdt.get("total") or 0),
            "account_connected": True,
            "live_orders_enabled": False,
            "note": "Okuma izni ve IP kısıtlaması doğrulandı; alım-satım ve para çekme izinleri kapalı."
        })
    except Exception:
        log.exception("Binance salt-okunur hesap kontrolü başarısız")
        return jsonify({"ok": False, "message": "Binance bağlantısı veya API izin doğrulaması başarısız. Anahtar izinlerini, IP listesini ve sunucu saatini kontrol edin."}), 502

@app.get("/api/binance-tr/account")
def binance_tr_account_readonly():
    """Read-only Binance TR account check; this route never submits orders."""
    if not BINANCE_TR_API_KEY or not BINANCE_TR_API_SECRET:
        return jsonify({"ok": False, "message": "Binance TR API anahtarları sunucu ortamına eklenmemiş."}), 409
    if not BINANCE_TR_READ_ONLY_CONFIRMED:
        return jsonify({
            "ok": False,
            "message": "Önce Binance TR API Yönetimi bölümünde yalnızca okuma iznini açık bırakıp alım-satım ve para çekme izinlerini kapat; IP izin listesini etkinleştir. Ardından Render ortamına BINANCE_TR_READ_ONLY_CONFIRMED=true ekle.",
            "live_orders_enabled": False,
        }), 428
    try:
        params = {"timestamp": int(time.time() * 1000), "recvWindow": 5000}
        query = urlencode(params)
        signature = hmac.new(BINANCE_TR_API_SECRET.encode("utf-8"), query.encode("utf-8"), hashlib.sha256).hexdigest()
        response = requests.get(
            "https://www.binance.tr/open/v1/account/spot",
            params={**params, "signature": signature},
            headers={"X-MBX-APIKEY": BINANCE_TR_API_KEY},
            timeout=15
        )
        response.raise_for_status()
        payload = response.json()
        if payload.get("code") != 0:
            raise RuntimeError("Binance TR API isteği başarısız")
        account = payload.get("data") or {}
        assets = account.get("accountAssets") or []
        usdt = next((a for a in assets if a.get("asset") == "USDT"), {})
        try_asset = next((a for a in assets if a.get("asset") == "TRY"), {})
        usdt_free, usdt_locked = float(usdt.get("free") or 0), float(usdt.get("locked") or 0)
        try_free, try_locked = float(try_asset.get("free") or 0), float(try_asset.get("locked") or 0)
        return jsonify({
            "ok": True, "exchange": "Binance TR", "permissions_test": "read-only account query after operator attestation",
            "api_key_permissions_verified_by_api": False,
            "read_only_attestation": True,
            "usdt_free": usdt_free, "usdt_used": usdt_locked, "usdt_total": usdt_free + usdt_locked,
            "try_free": try_free, "try_used": try_locked, "try_total": try_free + try_locked,
            "account_connected": True, "live_orders_enabled": False,
            "note": "Yalnızca hesap bilgisi okundu; emir gönderme özelliği kapalıdır."
        })
    except Exception:
        log.exception("Binance TR salt-okunur hesap kontrolü başarısız")
        return jsonify({"ok": False, "message": "Binance TR bağlantısı doğrulanamadı. API anahtarını ve okuma iznini kontrol edin."}), 502


@app.post("/api/test-orders/simulate")
def simulate_test_order():
    """Create an in-memory simulated order only; this route cannot call an exchange."""
    try:
        filters = json.loads(request.form.get("filters", "{}"))
        order = simulated_order_engine.engine.submit(
            client_order_id=request.form.get("client_order_id", ""),
            symbol=request.form.get("symbol", ""),
            side=request.form.get("side", ""),
            quantity=request.form.get("quantity", ""),
            price=request.form.get("price", ""),
            filters=filters,
            fill_ratio=request.form.get("fill_ratio", "1"),
        )
        return jsonify({"ok": True, "order": order,
                        "message": "Yalnızca bellek içi simülasyon; borsaya istek gönderilmedi."})
    except simulated_order_engine.IdempotencyConflict as exc:
        return jsonify({"ok": False, "message": str(exc), "simulated": True}), 409
    except (simulated_order_engine.OrderValidationError, TypeError, json.JSONDecodeError) as exc:
        return jsonify({"ok": False, "message": str(exc), "simulated": True}), 400


@app.get("/api/test-orders/<order_id>")
def get_test_order(order_id):
    order = simulated_order_engine.engine.get(order_id)
    if not order:
        return jsonify({"ok": False, "message": "Simülasyon emri bulunamadı."}), 404
    return jsonify({"ok": True, "order": order, "simulated": True})


@app.post("/api/test-orders/<order_id>/cancel")
def cancel_test_order(order_id):
    try:
        order = simulated_order_engine.engine.cancel(order_id)
        return jsonify({"ok": True, "order": order,
                        "message": "Simülasyon emri iptal edildi; borsaya istek gönderilmedi."})
    except simulated_order_engine.OrderValidationError as exc:
        return jsonify({"ok": False, "message": str(exc), "simulated": True}), 409



@app.post("/api/test-orders/<order_id>/fills")
def add_test_order_fill(order_id):
    """Append one idempotent simulated fill; never contacts an exchange."""
    try:
        fill = simulated_order_engine.engine.apply_fill(
            order_id, request.form.get("fill_id", ""),
            request.form.get("quantity", ""), request.form.get("price", ""),
        )
        return jsonify({"ok": True, "order": fill, "simulated": True,
                        "message": "Simülasyon gerçekleşmesi kaydedildi; borsaya istek gönderilmedi."})
    except simulated_order_engine.IdempotencyConflict as exc:
        return jsonify({"ok": False, "message": str(exc), "simulated": True}), 409
    except simulated_order_engine.OrderValidationError as exc:
        return jsonify({"ok": False, "message": str(exc), "simulated": True}), 400


@app.post("/api/test-orders/<order_id>/reconcile")
def reconcile_test_order(order_id):
    """Compare supplied fill snapshot with local simulated fills; no exchange API."""
    try:
        observed = json.loads(request.form.get("fills", "[]"))
        report = simulated_order_engine.engine.reconcile_fills(order_id, observed)
        return jsonify({"ok": True, "reconciliation": report, "simulated": True})
    except (simulated_order_engine.OrderValidationError, TypeError, json.JSONDecodeError) as exc:
        return jsonify({"ok": False, "message": str(exc), "simulated": True}), 400


@app.get("/manifest.webmanifest")
def pwa_manifest():
    return jsonify({
        "id": "/",
        "name": "Kripto AI Trader",
        "short_name": "Kripto Trader",
        "lang": "tr",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "display_override": ["standalone"],
        "background_color": "#0b1220",
        "theme_color": "#0b1220",
        "icons": [
            {"src": "/app-icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
            {"src": "/app-icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
            {"src": "/app-icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any"}
        ]
    })

def _pwa_icon_png(size):
    # Small dependency-free RGB PNG generator for crisp iOS/Android home-screen icons.
    points = [(0.22,0.67),(0.43,0.20),(0.56,0.47),(0.67,0.31),(0.82,0.68),
              (0.66,0.68),(0.59,0.55),(0.50,0.73),(0.42,0.57),(0.34,0.72)]
    def in_polygon(x, y):
        inside = False
        j = len(points) - 1
        for i, (xi, yi) in enumerate(points):
            xj, yj = points[j]
            if ((yi > y) != (yj > y)) and x < (xj - xi) * (y - yi) / ((yj - yi) or 1e-12) + xi:
                inside = not inside
            j = i
        return inside
    rows = bytearray()
    for py in range(size):
        rows.append(0)
        y = (py + 0.5) / size
        for px in range(size):
            x = (px + 0.5) / size
            if (x - 0.73) ** 2 + (y - 0.73) ** 2 <= 0.075 ** 2:
                rows.extend((37, 197, 138))
            elif in_polygon(x, y):
                rows.extend((107, 168, 255))
            else:
                rows.extend((11, 18, 32))
    def chunk(kind, data):
        payload = kind + data
        return struct.pack(">I", len(data)) + payload + struct.pack(">I", zlib.crc32(payload) & 0xffffffff)
    png = b"\x89PNG\\r\\n\\x1a\\n"
    png += chunk(b"IHDR", struct.pack(">2I5B", size, size, 8, 2, 0, 0, 0))
    png += chunk(b"IDAT", zlib.compress(bytes(rows), 9))
    png += chunk(b"IEND", b"")
    return png

@app.get("/app-icon-<int:size>.png")
def pwa_icon_png(size):
    if size not in (180, 192, 512):
        return ("Not found", 404)
    return Response(_pwa_icon_png(size), mimetype="image/png",
                    headers={"Cache-Control": "public, max-age=31536000, immutable"})

@app.get("/app-icon.svg")
def pwa_icon():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512"><rect width="512" height="512" rx="112" fill="#0b1220"/><path d="M110 330 220 105l68 132 42-80 72 173h-78l-30-70-40 78-43-83-35 75z" fill="#6ba8ff"/><circle cx="365" cy="365" r="38" fill="#25c58a"/></svg>"""
    return Response(svg, mimetype="image/svg+xml")

@app.get("/sw.js")
def service_worker():
    js = """self.addEventListener('install', event => self.skipWaiting());
self.addEventListener('activate', event => event.waitUntil(self.clients.claim()));
// Network-only: authenticated trading data is deliberately never cached on a device.
self.addEventListener('fetch', event => { if (event.request.method !== 'GET') return; });"""
    return Response(js, mimetype="application/javascript",
                    headers={"Service-Worker-Allowed": "/", "Cache-Control": "no-cache"})

@app.get("/health")
def health():
    try:
        with db() as c: c.execute("SELECT 1").fetchone()
        return jsonify({"ok":True,"service":"Kripto AI Trader","database":"ok","live_orders_enabled":False})
    except Exception:
        log.exception("Health check database failure")
        return jsonify({"ok":False,"service":"Kripto AI Trader","database":"error"}),503

init_db()

# Reuse the existing settings key/value table: no database schema changes.
# The ledger is restored on startup and committed after every state transition.
def _load_simulated_order_state():
    raw = setting("simulated_order_ledger_v1", "{}")
    try:
        state = json.loads(raw)
        if not isinstance(state, dict):
            raise ValueError("ledger root must be an object")
        return state
    except (TypeError, ValueError, json.JSONDecodeError):
        log.exception("Simulated order ledger is corrupt; refusing to overwrite it.")
        raise


def _save_simulated_order_state(state):
    set_setting("simulated_order_ledger_v1", json.dumps(state, separators=(",", ":")))


simulated_order_engine.engine.configure_persistence(
    _load_simulated_order_state, _save_simulated_order_state
)

if __name__ == "__main__":
    ensure_worker()
    app.run(host="0.0.0.0",port=int(os.getenv("PORT","5000")))
