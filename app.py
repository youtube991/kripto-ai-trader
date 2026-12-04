import os, time, threading, sqlite3, logging, secrets, json
from datetime import datetime, timezone
from functools import wraps
from flask import Flask, jsonify, request, render_template, redirect, url_for, session, flash, Response
import requests

try:
    import ccxt
except Exception:
    ccxt = None

APP_SECRET = os.getenv("APP_SECRET", "change-this-secret")
DB_PATH = os.getenv("DB_PATH", "trader.db")
DATABASE_URL = os.getenv("DATABASE_URL", "").replace("postgres://", "postgresql://", 1)
SCAN_INTERVAL = max(60, int(os.getenv("SCAN_INTERVAL_SECONDS", "300")))
FAST_SCAN_INTERVAL = max(15, int(os.getenv("FAST_SCAN_INTERVAL_SECONDS", "30")))
POSITION_CHECK_INTERVAL = max(5, int(os.getenv("POSITION_CHECK_INTERVAL_SECONDS", "10")))
MAX_POSITIONS = int(os.getenv("MAX_POSITIONS", "3"))
RISK_PER_TRADE = float(os.getenv("RISK_PER_TRADE", "0.01"))
MAX_DAILY_LOSS = float(os.getenv("MAX_DAILY_LOSS", "0.03"))
PAPER_START_BALANCE = float(os.getenv("PAPER_START_BALANCE", "1000"))
ALLOW_LIVE = os.getenv("ALLOW_LIVE_TRADING", "false").lower() == "true"
API_KEY = os.getenv("BINANCE_API_KEY", "")
API_SECRET = os.getenv("BINANCE_API_SECRET", "")
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "")
BASE_URL = os.getenv("BINANCE_BASE_URL", "https://api.binance.com")

app = Flask(__name__)
app.secret_key = APP_SECRET

@app.before_request
def protect_dashboard():
    if request.path == "/health":
        return None
    if not DASHBOARD_PASSWORD:
        return ("Dashboard password is not configured. Set DASHBOARD_PASSWORD in server environment.", 503)
    auth = request.authorization
    if not auth or not secrets.compare_digest(auth.password or "", DASHBOARD_PASSWORD):
        return ("Giriş gerekli", 401, {"WWW-Authenticate": 'Basic realm="Kripto AI Trader"'})

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("kripto-ai-trader")

state = {"running": False, "mode": "paper", "last_scan": None, "market_status": "Hazır",
         "signals": [], "fast_signals": [], "last_fast_scan": None, "fast_scan_error": None, "scan_error": None, "thread_started": False}
lock = threading.RLock()
price_cache = {"ts": 0.0, "prices": {}, "updated_at": None}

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
    if not setting("paper_balance"):
        set_setting("paper_balance", str(PAPER_START_BALANCE))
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

def public_get(path, params=None):
    r = requests.get(BASE_URL + path, params=params, timeout=15)
    r.raise_for_status()
    return r.json()

def get_klines(symbol, interval="15m", limit=120):
    return public_get("/api/v3/klines", {"symbol": symbol, "interval": interval, "limit": limit})

def indicators(klines):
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
        ag = sum(gains[-period:])/period; al = sum(losses[-period:])/period
        if al == 0: return 100.0
        return 100 - 100/(1+ag/al)
    e9, e21, e50 = ema(closes,9), ema(closes,21), ema(closes,50)
    macd_line = ema(closes,12)[-1] - ema(closes,26)[-1]
    signal_line = (ema([ema(closes,12)[i]-ema(closes,26)[i] for i in range(len(closes))],9)[-1])
    avg_vol = sum(volumes[-21:-1])/max(1,len(volumes[-21:-1]))
    vol_ratio = volumes[-1]/avg_vol if avg_vol else 1
    change_5m = (closes[-1]/closes[-2]-1)*100 if len(closes)>1 else 0
    return {"price":closes[-1], "rsi":rsi(closes), "ema9":e9[-1], "ema21":e21[-1],
            "ema50":e50[-1], "macd":macd_line, "macd_signal":signal_line,
            "volume_ratio":vol_ratio, "change_pct":change_5m,
            "high":max(highs[-20:]), "low":min(lows[-20:])}

def score_market(symbol, k15, k5=None):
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
    return {"symbol":symbol, "price":x["price"], "score":max(0,min(100,score)),
            "rsi":round(x["rsi"],1), "volume_ratio":round(x["volume_ratio"],2),
            "trend":"Yükseliş" if x["ema9"]>x["ema21"] else "Yatay / Zayıf",
            "reasons":reasons, "crash":crash, "indicators":x}

def scan_market():
    try:
        tickers = public_get("/api/v3/ticker/24hr")
        eligible = [t for t in tickers if t["symbol"].endswith("USDT")
                    and not any(q in t["symbol"] for q in ("UPUSDT","DOWNUSDT","BULLUSDT","BEARUSDT"))
                    and float(t.get("quoteVolume",0)) > 2_000_000]
        eligible.sort(key=lambda t: float(t.get("quoteVolume",0)), reverse=True)
        results = []
        for t in eligible[:35]:
            sym = t["symbol"]
            try:
                k = get_klines(sym, "15m", 120)
                # Only score completed candles; the live candle can repaint signals.
                closed = k[:-1]
                if len(closed) < 60:
                    continue
                results.append(score_market(sym, closed))
                time.sleep(0.04)
            except Exception as e:
                log.warning("Tarama atlandı %s: %s", sym, e)
        results.sort(key=lambda z:z["score"], reverse=True)
        with lock:
            state["signals"] = results[:25]
            state["last_scan"] = now()
            state["scan_error"] = None
            state["market_status"] = "Piyasa verisi güncel"
        return results
    except Exception as e:
        with lock:
            state["scan_error"] = str(e)
            state["market_status"] = "Veri bağlantısı hatası"
        raise


def fast_scan_market():
    """Fast 1-minute momentum/volume radar; informational only, never opens trades."""
    try:
        tickers = public_get("/api/v3/ticker/24hr")
        eligible = [t for t in tickers if t["symbol"].endswith("USDT")
                    and not any(q in t["symbol"] for q in ("UPUSDT","DOWNUSDT","BULLUSDT","BEARUSDT"))
                    and float(t.get("quoteVolume", 0)) > 2_000_000]
        eligible.sort(key=lambda t: float(t.get("quoteVolume", 0)), reverse=True)
        results = []
        for ticker in eligible[:12]:
            symbol = ticker["symbol"]
            try:
                candles = get_klines(symbol, "1m", 35)
                # Ignore the still-forming candle to avoid unstable readings.
                closed = candles[:-1]
                if len(closed) < 25:
                    continue
                x = indicators(closed)
                closes = [float(k[4]) for k in closed]
                volumes = [float(k[5]) for k in closed]
                change_5m = (closes[-1] / closes[-6] - 1) * 100
                baseline = sum(volumes[-25:-5]) / 20
                volume_ratio = (sum(volumes[-5:]) / (baseline * 5)) if baseline else 0
                score, reasons = 0, []
                if x["ema9"] > x["ema21"]:
                    score += 25; reasons.append("1 dk EMA momentumu pozitif")
                if 45 <= x["rsi"] <= 72:
                    score += 20; reasons.append("RSI uygun bölgede")
                if volume_ratio >= 1.5:
                    score += 25; reasons.append("Son 5 dk hacmi belirgin arttı")
                elif volume_ratio >= 1.2:
                    score += 12; reasons.append("Hacim yükseliyor")
                if change_5m >= 0.4:
                    score += 20; reasons.append("5 dk fiyat momentumu pozitif")
                elif change_5m >= 0.15:
                    score += 10; reasons.append("Fiyat hareketi hızlanıyor")
                if x["price"] > x["ema9"]:
                    score += 10; reasons.append("Fiyat kısa EMA üzerinde")
                if x["rsi"] > 78:
                    score -= 20; reasons.append("Aşırı alım riski")
                if change_5m <= -1.5:
                    score -= 30; reasons.append("Kısa vadeli düşüş filtresi")
                results.append({
                    "symbol": symbol, "price": x["price"],
                    "score": max(0, min(100, score)),
                    "rsi": round(x["rsi"], 1),
                    "volume_ratio": round(volume_ratio, 2),
                    "change_5m": round(change_5m, 2),
                    "trend": "Yükseliş" if x["ema9"] > x["ema21"] else "Zayıf",
                    "reasons": reasons
                })
                time.sleep(0.05)
            except Exception as e:
                log.warning("Hızlı tarama atlandı %s: %s", symbol, e)
        results.sort(key=lambda item: item["score"], reverse=True)
        with lock:
            state["fast_signals"] = results[:10]
            state["last_fast_scan"] = now()
            state["fast_scan_error"] = None
        return results
    except Exception as e:
        with lock:
            state["fast_scan_error"] = str(e)
        log.warning("Hızlı fırsat taraması başarısız: %s", e)
        return []

def exchange():
    if not ccxt: raise RuntimeError("ccxt paketi kurulu değil")
    if not API_KEY or not API_SECRET: raise RuntimeError("Binance API anahtarları tanımlı değil")
    return ccxt.binance({"apiKey":API_KEY, "secret":API_SECRET, "enableRateLimit":True,
                         "options":{"defaultType":"spot"}})

def current_price(symbol):
    return float(public_get("/api/v3/ticker/price", {"symbol":symbol})["price"])

def open_positions():
    with db() as c:
        return c.execute("SELECT * FROM trades WHERE status='OPEN' ORDER BY id DESC").fetchall()

def current_balance():
    return float(setting("paper_balance", PAPER_START_BALANCE))

def daily_realized_loss():
    with db() as c:
        rows = c.execute("SELECT pnl FROM trades WHERE status='CLOSED' AND closed_at >= ?",
                         (datetime.now(timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).isoformat(),)).fetchall()
    return sum(float(r["pnl"]) for r in rows)

def record_equity():
    with db() as c:
        c.execute("INSERT INTO equity(ts,balance) VALUES(?,?)", (now(), current_balance()))

def open_paper_trade(signal):
    balance = current_balance()
    if balance <= 0 or daily_realized_loss() <= -PAPER_START_BALANCE*MAX_DAILY_LOSS: return
    if len(open_positions()) >= MAX_POSITIONS: return
    if signal["score"] < 70 or signal["crash"]: return
    if any(p["symbol"] == signal["symbol"] for p in open_positions()): return
    price = signal["price"]
    # ATR-like volatility estimate from recent candle range; conservative fallback.
    stop_pct = 0.025
    risk_cash = balance * RISK_PER_TRADE
    qty = risk_cash/(price*stop_pct)
    notional = min(qty*price, balance*0.25)
    qty = notional/price
    stop, target = price*(1-stop_pct), price*(1+stop_pct*2)
    if state["mode"] == "live":
        if not ALLOW_LIVE: return
        ex = exchange()
        market = ex.market(signal["symbol"])
        qty = float(ex.amount_to_precision(signal["symbol"], qty))
        order = ex.create_market_buy_order(signal["symbol"], qty)
        price = float(order.get("average") or price)
        stop, target = price*(1-stop_pct), price*(1+stop_pct*2)
    else:
        if notional > balance: return
        set_setting("paper_balance", balance-notional)
    with db() as c:
        c.execute("""INSERT INTO trades(symbol,side,entry,amount,stop,target,status,mode,opened_at)
                     VALUES(?,?,?,?,?,?,?,?,?)""",
                  (signal["symbol"],"BUY",price,qty,stop,target,"OPEN",state["mode"],now()))
    record_equity()

def close_trade(trade, price, reason):
    qty = float(trade["amount"])
    entry = float(trade["entry"])
    pnl = (price-entry)*qty
    if trade["mode"] == "live":
        if not ALLOW_LIVE: return
        ex = exchange()
        qty = float(ex.amount_to_precision(trade["symbol"], qty))
        order = ex.create_market_sell_order(trade["symbol"], qty)
        price = float(order.get("average") or price)
        pnl = (price-entry)*qty
    else:
        set_setting("paper_balance", current_balance()+price*qty)
    with db() as c:
        c.execute("""UPDATE trades SET exit=?,pnl=?,status='CLOSED',closed_at=?,reason=? WHERE id=?""",
                  (price,pnl,now(),reason,trade["id"]))
    record_equity()

def manage_positions():
    for trade in open_positions():
        try:
            price = current_price(trade["symbol"])
            if price <= float(trade["stop"]): close_trade(trade,price,"Zarar durdur")
            elif price >= float(trade["target"]): close_trade(trade,price,"Kâr hedefi")
            else:
                # Emergency protection: fast 5-minute candle drop.
                k = get_klines(trade["symbol"],"5m",3)
                if len(k)>=2:
                    prev, last = float(k[-2][4]), float(k[-1][4])
                    if last/prev-1 <= -0.025: close_trade(trade,price,"Ani düşüş koruması")
        except Exception as e: log.exception("Pozisyon yönetimi hatası: %s",e)

def worker():
    # Separate clocks keep the slower trend scan independent from the fast radar.
    next_main_scan = 0
    next_fast_scan = 0
    next_position_check = 0
    while True:
        current = time.monotonic()
        if current >= next_main_scan:
            try:
                results = scan_market()
                if setting("bot_enabled", "0") == "1":
                    for signal in results[:15]:
                        open_paper_trade(signal)
            except Exception:
                log.exception("Ana piyasa taraması başarısız")
            next_main_scan = time.monotonic() + SCAN_INTERVAL
        if current >= next_fast_scan:
            try:
                fast_scan_market()
            except Exception:
                log.exception("Hızlı fırsat taraması döngüsü başarısız")
            next_fast_scan = time.monotonic() + FAST_SCAN_INTERVAL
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
    threading.Thread(target=worker, daemon=True, name="market-worker").start()

@app.route("/")
def index():
    ensure_worker()
    with db() as c:
        trades = c.execute("SELECT * FROM trades ORDER BY id DESC LIMIT 30").fetchall()
        stats = c.execute("""SELECT COUNT(*) total, SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END) wins,
                            COALESCE(SUM(pnl),0) pnl FROM trades WHERE status='CLOSED'""").fetchone()
    return render_template("index.html", state=state, trades=trades, stats=stats,
                           balance=current_balance(), positions=open_positions(),
                           bot_enabled=setting("bot_enabled","0")=="1",
                           live_allowed=ALLOW_LIVE and bool(API_KEY and API_SECRET))

@app.post("/control")
def control():
    action = request.form.get("action")
    if action == "start":
        if state["mode"] == "live" and not (ALLOW_LIVE and API_KEY and API_SECRET):
            flash("Gerçek işlem için sunucu tarafında izin ve API anahtarları eksik.")
        else:
            set_setting("bot_enabled","1")
            flash("Bot başlatıldı.")
    elif action == "stop":
        set_setting("bot_enabled","0")
        flash("Yeni işlemler durduruldu. Açık pozisyonların stop/hedef takibi devam eder.")
    elif action == "mode":
        requested = request.form.get("mode","paper")
        if requested == "live" and not (ALLOW_LIVE and API_KEY and API_SECRET):
            flash("Gerçek işlem modu etkin değil. Sunucu güvenlik ayarlarını kontrol edin.")
        else:
            state["mode"] = requested
            flash("Çalışma modu: " + ("Gerçek işlem" if requested=="live" else "Sanal işlem"))
    return redirect(url_for("index"))

@app.post("/scan")
def scan():
    try: scan_market(); flash("Piyasa taraması tamamlandı.")
    except Exception as e: flash("Tarama başarısız: " + str(e)[:150])
    return redirect(url_for("index"))

@app.get("/api/prices")
def api_prices():
    # Browser polling is served from a short cache; request only the displayed symbols.
    with lock:
        symbols = [s["symbol"] for s in state["signals"][:20]]
        if time.time() - price_cache["ts"] < 5 and price_cache["prices"]:
            return jsonify({"prices": price_cache["prices"], "updated_at": price_cache["updated_at"]})
    if not symbols:
        return jsonify({"prices": {}, "updated_at": now()})
    try:
        tickers = public_get("/api/v3/ticker/price", {"symbols": json.dumps(symbols)})
        prices = {t["symbol"]: float(t["price"]) for t in tickers if t.get("symbol") in symbols}
        updated = now()
        with lock:
            price_cache.update({"ts": time.time(), "prices": prices, "updated_at": updated})
        return jsonify({"prices": prices, "updated_at": updated})
    except Exception as e:
        log.warning("Canlı fiyat güncellemesi başarısız: %s", e)
        with lock:
            cached = dict(price_cache["prices"])
            updated = price_cache["updated_at"]
        if cached:
            return jsonify({"prices": cached, "updated_at": updated, "stale": True})
        return jsonify({"prices": {}, "error": "Fiyat verisi şu anda alınamadı."}), 503

@app.get("/api/status")
def api_status():
    with lock:
        return jsonify({"running":setting("bot_enabled","0")=="1","mode":state["mode"],
                        "last_scan":state["last_scan"],"last_fast_scan":state["last_fast_scan"],
                        "status":state["market_status"],"error":state["scan_error"],
                        "signals":state["signals"][:15],"fast_signals":state["fast_signals"]})

@app.get("/api/trades")
def api_trades():
    with db() as c: rows=c.execute("SELECT * FROM trades ORDER BY id DESC LIMIT 100").fetchall()
    return jsonify([dict(r) for r in rows])

@app.get("/api/binance/account")
def binance_account_readonly():
    """Read-only account connectivity check; never submits an order."""
    if not API_KEY or not API_SECRET:
        return jsonify({"ok": False, "message": "Binance API anahtarları sunucu ortamına eklenmemiş."}), 409
    try:
        balance = exchange().fetch_balance()
        usdt = balance.get("USDT") or {}
        return jsonify({
            "ok": True,
            "exchange": "Binance Spot",
            "permissions_test": "read",
            "usdt_free": float(usdt.get("free") or 0),
            "usdt_used": float(usdt.get("used") or 0),
            "usdt_total": float(usdt.get("total") or 0),
            "live_orders_enabled": bool(ALLOW_LIVE)
        })
    except Exception:
        log.exception("Binance salt-okunur hesap kontrolü başarısız")
        return jsonify({"ok": False, "message": "Binance bağlantısı doğrulanamadı. API izinlerini ve IP kısıtlamasını kontrol edin."}), 502

@app.get("/manifest.webmanifest")
def pwa_manifest():
    return jsonify({
        "name": "Kripto AI Trader",
        "short_name": "Kripto Trader",
        "lang": "tr",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "background_color": "#0b1220",
        "theme_color": "#0b1220",
        "icons": [{"src": "/app-icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any maskable"}]
    })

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
    return Response(js, mimetype="application/javascript", headers={"Service-Worker-Allowed": "/"})

@app.get("/health")
def health(): return jsonify({"ok":True,"service":"Kripto AI Trader"})

init_db()
if __name__ == "__main__":
    ensure_worker()
    app.run(host="0.0.0.0",port=int(os.getenv("PORT","5000")))
