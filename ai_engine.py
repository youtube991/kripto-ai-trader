"""Hybrid market decision engine: LightGBM probabilities + optional Ollama explanation.

The model is deliberately conservative: it only produces research signals. The
existing independent risk manager remains authoritative for every paper entry.
"""
import os
import threading
import time
from datetime import datetime, timezone

FEATURE_NAMES = (
    "ret_1", "ret_3", "ret_6", "ret_12",
    "rsi_14", "ema9_21_pct", "ema21_50_pct", "macd_pct",
    "volume_ratio", "atr_pct", "range_pct", "body_pct",
)
LABEL_NAMES = {0: "DOWN", 1: "SIDEWAYS", 2: "UP"}
LABEL_THRESHOLDS = ( -0.005, 0.005 )  # 1h forward return; leaves room for fees/slippage
MODEL_PATH = os.getenv("AI_MODEL_PATH", "/tmp/kripto_ai_lightgbm.txt")
_MODEL = None
_MODEL_MTIME = None
_MODEL_LOCK = threading.RLock()


def _ema(values, period):
    alpha = 2.0 / (period + 1.0)
    result = values[0]
    for value in values[1:]:
        result = alpha * value + (1.0 - alpha) * result
    return result



def validate_candles(candles, min_rows=55):
    """Reject malformed OHLCV history before indicators or ML features are calculated."""
    import math
    if not isinstance(candles, (list, tuple)) or len(candles) < min_rows:
        raise ValueError(f"En az {min_rows} kapanmış mum gerekli")
    previous_timestamp = None
    validated = []
    for row in candles:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            raise ValueError("OHLCV mum satırı geçersiz")
        try:
            timestamp = int(row[0])
            open_price, high, low, close, volume = (float(row[i]) for i in range(1, 6))
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("OHLCV mumunda sayısal olmayan alan var") from exc
        values = (open_price, high, low, close, volume)
        if not all(math.isfinite(value) for value in values):
            raise ValueError("OHLCV mumunda sonlu olmayan değer var")
        if min(open_price, high, low, close) <= 0 or volume < 0:
            raise ValueError("OHLCV fiyatı veya hacmi geçersiz")
        if high < max(open_price, close, low) or low > min(open_price, close, high):
            raise ValueError("OHLCV mumunun high/low sınırları tutarsız")
        if previous_timestamp is not None and timestamp <= previous_timestamp:
            raise ValueError("Mum zamanları artan sırada ve benzersiz olmalı")
        previous_timestamp = timestamp
        validated.append(row)
    return validated

def feature_vector(candles, end_index=None):
    """Create features using candles available at the decision timestamp only."""
    end = len(candles) if end_index is None else min(len(candles), end_index + 1)
    rows = validate_candles(candles[:end], min_rows=55)
    closes = [float(row[4]) for row in rows]
    highs = [float(row[2]) for row in rows]
    lows = [float(row[3]) for row in rows]
    volumes = [float(row[5]) for row in rows]
    last = closes[-1]
    if last <= 0:
        raise ValueError("Geçersiz kapanış fiyatı")

    def ret(period):
        return (last / closes[-1-period] - 1.0) * 100.0

    gains, losses = [], []
    for before, after in zip(closes[:-1], closes[1:]):
        delta = after - before
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))
    avg_gain = sum(gains[:14]) / 14.0
    avg_loss = sum(losses[:14]) / 14.0
    for gain, loss in zip(gains[14:], losses[14:]):
        avg_gain = (13.0 * avg_gain + gain) / 14.0
        avg_loss = (13.0 * avg_loss + loss) / 14.0
    rsi = 100.0 if avg_loss == 0 and avg_gain else (50.0 if avg_loss == 0 else 100.0 - 100.0/(1.0 + avg_gain/avg_loss))

    ema9 = _ema(closes, 9)
    ema21 = _ema(closes, 21)
    ema50 = _ema(closes, 50)
    fast_series = []
    slow_series = []
    for i in range(len(closes)):
        window = closes[:i+1]
        fast_series.append(_ema(window, 12))
        slow_series.append(_ema(window, 26))
    macd_values = [a-b for a, b in zip(fast_series, slow_series)]
    macd_signal = _ema(macd_values, 9)
    avg_volume = sum(volumes[-21:-1]) / 20.0
    volume_ratio = volumes[-1] / avg_volume if avg_volume > 0 else 1.0
    true_ranges = []
    for i in range(max(1, len(rows)-14), len(rows)):
        true_ranges.append(max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1])))
    atr_pct = (sum(true_ranges)/max(1, len(true_ranges))) / last * 100.0
    return [
        ret(1), ret(3), ret(6), ret(12), rsi,
        (ema9/ema21-1.0)*100.0 if ema21 else 0.0,
        (ema21/ema50-1.0)*100.0 if ema50 else 0.0,
        (macd_values[-1]-macd_signal)/last*100.0,
        min(10.0, max(0.0, volume_ratio)),
        atr_pct,
        (highs[-1]-lows[-1])/last*100.0,
        (closes[-1]-float(rows[-1][1]))/last*100.0,
    ]


def build_training_rows(candle_sets, horizon=4, step=3, evaluation_horizons=(4, 16, 32, 96)):
    """Build 1h labels plus independent 1h/4h/8h/24h forward returns for holdout analysis."""
    samples = []
    horizons = sorted({int(horizon), *(int(value) for value in evaluation_horizons if int(value) > 0)})
    max_horizon = max(horizons)
    horizon_names = {4: "1h", 16: "4h", 32: "8h", 96: "24h"}
    for symbol, candles in candle_sets:
        try:
            candles = validate_candles(candles, min_rows=100)
        except ValueError:
            continue
        for index in range(55, len(candles)-max_horizon, step):
            try:
                features = feature_vector(candles, index)
                current = float(candles[index][4])
                if current <= 0:
                    continue
                forward_returns = {}
                for bars in horizons:
                    future = float(candles[index+bars][4])
                    forward_returns[horizon_names.get(bars, f"{bars}x15m")] = future/current - 1.0
                forward_return = forward_returns[horizon_names.get(int(horizon), f"{int(horizon)}x15m")]
                label = 2 if forward_return >= LABEL_THRESHOLDS[1] else (0 if forward_return <= LABEL_THRESHOLDS[0] else 1)
                timestamp = int(candles[index][0]) if candles[index][0] is not None else index
                samples.append((timestamp, features, label, forward_return, symbol, forward_returns))
            except (ValueError, TypeError, IndexError, ZeroDivisionError):
                continue
    samples.sort(key=lambda item: item[0])
    return samples


def _load_model():
    global _MODEL, _MODEL_MTIME
    try:
        mtime = os.path.getmtime(MODEL_PATH)
    except OSError:
        return None
    with _MODEL_LOCK:
        if _MODEL is None or _MODEL_MTIME != mtime:
            try:
                import lightgbm as lgb
                _MODEL = lgb.Booster(model_file=MODEL_PATH)
                _MODEL_MTIME = mtime
            except Exception:
                _MODEL = None
                _MODEL_MTIME = None
    return _MODEL


def model_status():
    model = _load_model()
    trained_at = datetime.fromtimestamp(os.path.getmtime(MODEL_PATH), timezone.utc) if model else None
    age_hours = max(0.0, (datetime.now(timezone.utc) - trained_at).total_seconds() / 3600.0) if trained_at else None
    max_age_hours = max(1.0, float(os.getenv("AI_MODEL_MAX_AGE_HOURS", "168")))
    stale = bool(model and age_hours is not None and age_hours > max_age_hours)
    return {
        "ready": model is not None,
        "model": "LightGBM",
        "model_path": MODEL_PATH,
        "trained_at": trained_at.isoformat() if trained_at else None,
        "age_hours": round(age_hours, 1) if age_hours is not None else None,
        "max_age_hours": max_age_hours,
        "stale": stale,
        "freshness": "STALE" if stale else ("FRESH" if model else "NOT_TRAINED"),
        "llama_configured": bool(os.getenv("OLLAMA_BASE_URL")),
        "llama_model": os.getenv("OLLAMA_MODEL", "llama3.2:3b"),
        "min_up_confidence": float(os.getenv("AI_MIN_UP_CONFIDENCE", "0.60")),
        "min_up_margin": float(os.getenv("AI_MIN_UP_MARGIN", "0.25")),
        "backtest_round_trip_cost_pct": float(os.getenv("AI_ROUND_TRIP_COST_PCT", "0.30")),
        "persistence_note": "Model dosyası bu sunucunun geçici diskinde; yeniden başlatmada kaybolabilir." if model else "Henüz eğitilmiş model yok.",
    }


def predict_market(candles):
    model = _load_model()
    if model is None:
        return None
    try:
        status = model_status()
        if status["stale"]:
            return None
        vector = feature_vector(candles)
        raw = model.predict([vector])
        values = [float(value) for value in raw[0]] if len(raw) else []
        if len(values) != 3 or not all(__import__("math").isfinite(value) and 0.0 <= value <= 1.0 for value in values):
            return None
        total = sum(values)
        if total <= 0 or abs(total - 1.0) > 0.05:
            return None
        values = [value / total for value in values]
        probs = {LABEL_NAMES[i]: round(values[i], 4) for i in range(3)}
        up, sideways, down = values[2], values[1], values[0]
        confidence = max(values)
        min_confidence = float(os.getenv("AI_MIN_UP_CONFIDENCE", "0.60"))
        min_margin = max(0.0, min(1.0, float(os.getenv("AI_MIN_UP_MARGIN", "0.25"))))
        decision = (
            "BUY" if up >= min_confidence and up - max(down, sideways) >= min_margin
            else ("AVOID" if down >= 0.60 and down - max(up, sideways) >= min_margin
                  else "WAIT")
        )
        return {
            "decision": decision,
            "class": LABEL_NAMES[max(range(3), key=lambda i: values[i])],
            "confidence": round(confidence, 4),
            "probabilities": probs,
            "margin": round(sorted(values)[-1] - sorted(values)[-2], 4),
            "model_freshness": status["freshness"],
            "horizon": "1 saat",
            "model": "LightGBM",
        }
    except Exception:
        return None


def train_model(samples, model_path=None):
    """Train chronologically with a one-hour purge; keep the previous model unless holdout passes."""
    global _MODEL, _MODEL_MTIME
    if len(samples) < 600:
        raise ValueError("Eğitim için en az 600 etiketli örnek gerekli")
    ordered = sorted(samples, key=lambda item: item[0])
    timestamps = sorted(set(int(row[0]) for row in ordered))
    if len(timestamps) < 20:
        raise ValueError("Zaman bazlı eğitim/test ayrımı için yeterli farklı mum zamanı yok")
    train_cut = timestamps[int(len(timestamps) * 0.70)]
    test_cut = timestamps[int(len(timestamps) * 0.85)]
    purge_ms = 60 * 60 * 1000
    train = [row for row in ordered if int(row[0]) < train_cut]
    valid = [row for row in ordered if train_cut + purge_ms <= int(row[0]) < test_cut]
    test = [row for row in ordered if int(row[0]) >= test_cut + purge_ms]
    if min(len(train), len(valid), len(test)) < 60:
        raise ValueError("Zaman bazlı ayırım sonrası eğitim, doğrulama veya test örneği yetersiz")
    counts = {label: sum(1 for row in train if int(row[2]) == label) for label in (0, 1, 2)}
    if min(counts.values()) < 25:
        raise ValueError("Üç piyasa sınıfının her biri için en az 25 eğitim örneği gerekli")
    try:
        import lightgbm as lgb
        from ai_evaluation import evaluate_predictions, summarize_dataset
    except ImportError as exc:
        raise RuntimeError("LightGBM veya AI değerlendirme modülü kurulu değil") from exc
    x_train, y_train = [row[1] for row in train], [int(row[2]) for row in train]
    x_valid, y_valid = [row[1] for row in valid], [int(row[2]) for row in valid]
    x_test = [row[1] for row in test]
    train_set = lgb.Dataset(x_train, label=y_train, feature_name=list(FEATURE_NAMES))
    valid_set = lgb.Dataset(x_valid, label=y_valid, reference=train_set, feature_name=list(FEATURE_NAMES))
    model = lgb.train(
        {"objective": "multiclass", "num_class": 3, "metric": "multi_logloss",
         "learning_rate": 0.04, "num_leaves": 15, "max_depth": 5,
         "min_data_in_leaf": 25, "lambda_l2": 2.0, "feature_fraction": 0.9,
         "verbosity": -1, "num_threads": 2, "seed": 42},
        train_set, num_boost_round=240, valid_sets=[valid_set],
        callbacks=[lgb.early_stopping(25, verbose=False), lgb.log_evaluation(0)]
    )
    predictions = model.predict(x_test, num_iteration=model.best_iteration)
    cost_pct = float(os.getenv("AI_ROUND_TRIP_COST_PCT", "0.30"))
    min_confidence = float(os.getenv("AI_MIN_UP_CONFIDENCE", "0.60"))
    min_up_margin = float(os.getenv("AI_MIN_UP_MARGIN", "0.25"))
    metrics = evaluate_predictions(test, predictions, cost_pct, min_confidence, min_up_margin)
    backtest = metrics["backtest"]
    if not backtest["qualified"]:
        raise ValueError(
            "Model test kapısından geçemedi; mevcut model korundu. "
            + "Test işlem=" + str(backtest["trades"]) + ", net=" + str(backtest["net_return_pct"]) + "%"
            + ", PF=" + str(backtest["profit_factor"]) + ", max düşüş=" + str(backtest["max_drawdown_pct"]) + "%"
        )
    path = model_path or MODEL_PATH
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    temp_path = path + ".tmp"
    model.save_model(temp_path)
    os.replace(temp_path, path)
    with _MODEL_LOCK:
        _MODEL = model
        _MODEL_MTIME = os.path.getmtime(path)
    dataset_audit = summarize_dataset(ordered, {
        "train": train, "validation": valid, "test": test,
    })
    return {
        "ready": True, "model": "LightGBM", "samples": len(ordered),
        "train_samples": len(train), "validation_samples": len(valid), "test_samples": len(test),
        "class_counts_train": counts, "dataset_audit": dataset_audit,
        "best_iteration": int(model.best_iteration or 0),
        "trained_at": datetime.now(timezone.utc).isoformat(), **metrics,
    }

def ollama_explain(signal, timeout=18):
    """Optional local/private Ollama bridge. No endpoint is called unless configured."""
    import requests
    base_url = os.getenv("OLLAMA_BASE_URL", "").rstrip("/")
    if not base_url:
        return {"available": False, "reason": "OLLAMA_BASE_URL yapılandırılmamış"}
    model = os.getenv("OLLAMA_MODEL", "llama3.2:3b")
    prompt = (
        "Türkçe ve kısa cevap ver. Aşağıdaki kripto piyasa verisini yorumla. "
        "Kesinlik veya kâr garantisi verme; eksik veri varsa belirt. "
        "Sadece BUY, WAIT veya AVOID önerilerinden birini seç ve gerekçelendir. "
        "Bu çıktı tek başına emir yetkisi değildir. Veri: " + str(signal)[:5000]
    )
    try:
        response = requests.post(
            base_url + "/api/generate",
            json={"model": model, "prompt": prompt, "stream": False},
            timeout=timeout,
        )
        response.raise_for_status()
        payload = response.json()
        return {"available": True, "model": model, "explanation": str(payload.get("response", ""))[:3000]}
    except Exception as exc:
        return {"available": False, "reason": str(exc)[:240]}
