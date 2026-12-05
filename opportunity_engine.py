"""Multi-factor opportunity discovery and risk analysis.

This is a deterministic, explainable scoring layer. It does not claim to be a
trained ML prediction model and never submits orders.
"""
from __future__ import annotations

import math
import time


def _number(value, default=0.0):
    try:
        result = float(value)
        return result if math.isfinite(result) else default
    except (TypeError, ValueError):
        return default


def _change(price, points, lookback_ms, now_ms):
    eligible = [p for p in points if int(p[0]) <= now_ms - lookback_ms]
    if not eligible:
        return 0.0
    base = _number(eligible[-1][1])
    return (price / base - 1.0) * 100.0 if base > 0 else 0.0


def analyze_opportunities(history, now_ms=None, min_score=48):
    """Score all fresh observations and return ranked, explainable opportunity plans."""
    now_ms = int(now_ms or time.time() * 1000)
    results = []
    for symbol, item in (history or {}).items():
        try:
            price = _number(item.get("price"))
            event_ms = int(item.get("last_event_ms") or 0)
            age_ms = now_ms - event_ms
            points = item.get("price_points") or []
            if price <= 0 or age_ms < -5000 or age_ms > 20000 or len(points) < 6:
                continue

            c1 = _change(price, points, 60_000, now_ms)
            c3 = _change(price, points, 180_000, now_ms)
            c5 = _change(price, points, 300_000, now_ms)
            prior_points = [p for p in points if now_ms - 300_000 <= int(p[0]) < now_ms - 5_000]
            prior_prices = [_number(p[1]) for p in prior_points if _number(p[1]) > 0]
            if len(prior_prices) < 5:
                continue
            prior_high = max(prior_prices)
            recent_low = min(prior_prices)
            breakout = price > prior_high * 1.001

            buckets = item.get("volume_buckets") or []
            minute = now_ms // 60_000
            current_volume = _number(buckets[-1][1]) if buckets and int(buckets[-1][0]) == minute else 0.0
            baseline_rows = [_number(b[1]) for b in buckets if int(b[0]) < minute][-20:]
            baseline = sum(baseline_rows) / len(baseline_rows) if len(baseline_rows) >= 5 else 0.0
            volume_ratio = current_volume / baseline if baseline > 0 else 0.0

            bid = _number(item.get("bid"))
            ask = _number(item.get("ask"))
            bid_qty = _number(item.get("bid_qty"))
            ask_qty = _number(item.get("ask_qty"))
            book_available = bid > 0 and ask > 0 and ask >= bid and (bid_qty + ask_qty) > 0
            spread_pct = ((ask - bid) / price * 100.0) if book_available else None
            bid_notional = bid * bid_qty
            ask_notional = ask * ask_qty
            depth_total = bid_notional + ask_notional
            bid_depth_ratio = bid_notional / depth_total if depth_total > 0 else 0.5
            quote_volume_24h = _number(item.get("quote_volume_24h"))

            components = {}
            reasons = []
            volume_score = min(100.0, max(0.0, (volume_ratio - 1.0) * 22.0)) if baseline > 0 else 0.0
            if volume_ratio >= 1.8 and current_volume >= 3000 and baseline > 0:
                reasons.append("Hacim kendi 5+ dakikalık tabanına göre belirgin artıyor")
            components["hacim"] = round(volume_score)

            momentum_score = min(100.0, max(0.0,
                max(0.0, c1) * 22.0 + max(0.0, c3) * 11.0 + max(0.0, c5) * 6.0))
            if c1 >= 0.25 or c3 >= 0.55 or c5 >= 0.9:
                reasons.append("1/3/5 dakikalık fiyat ivmesi pozitif")
            components["momentum"] = round(momentum_score)

            buy_score = max(0.0, min(100.0, (bid_depth_ratio - 0.45) * 250.0))
            if depth_total > 0 and bid_depth_ratio >= 0.56:
                reasons.append("En iyi alış kademesinde satış kademesine göre daha fazla görünen miktar var")
            components["alim_baskisi"] = round(buy_score)

            breakout_score = 85.0 if breakout else (25.0 if price >= prior_high * 0.997 else 0.0)
            if breakout:
                reasons.append("Son 5 dakikanın gözlenen tepe seviyesi yukarı kırıldı")
            components["kirilim"] = round(breakout_score)

            # The all-market mini-ticker is the reliable broad-universe feed. It
            # has 24h turnover but no bid/ask; require materially higher turnover
            # when live book confirmation is unavailable and penalize that risk.
            if book_available:
                liquidity_ok = (quote_volume_24h >= 1_000_000 and spread_pct <= 0.25
                                and depth_total >= 2_000)
            else:
                liquidity_ok = quote_volume_24h >= 10_000_000
            liquidity_score = 0.0
            if quote_volume_24h > 0:
                liquidity_score += min(45.0, quote_volume_24h / 1_000_000 * 4.5)
            if book_available and spread_pct < 0.5:
                liquidity_score += max(0.0, 35.0 * (1.0 - spread_pct / 0.5))
            if book_available and depth_total > 0:
                liquidity_score += min(20.0, depth_total / 10_000 * 2.0)
            components["likidite"] = round(min(100.0, liquidity_score))
            if liquidity_ok and book_available:
                reasons.append("24 saatlik hacim, alış-satış farkı ve ilk kademe derinliği yeterli")
            elif liquidity_ok:
                reasons.append("24 saatlik işlem hacmi yüksek; anlık emir defteri teyidi henüz yok")

            weights = {"hacim": 0.25, "momentum": 0.20, "alim_baskisi": 0.20,
                       "kirilim": 0.20, "likidite": 0.15}
            score = round(sum(components[key] * weight for key, weight in weights.items()))
            active = sum(1 for key in ("hacim", "momentum", "alim_baskisi", "kirilim")
                         if components[key] >= 35)
            if score < min_score or active < 2 or not liquidity_ok:
                continue

            # Entry is a narrow pullback/confirmation zone; stop is below local structure.
            entry_low = price * 0.9985
            entry_high = price * 1.0015
            stop = min(recent_low * 0.997, price * 0.985)
            risk_pct = (entry_high - stop) / entry_high * 100.0
            if risk_pct <= 0 or risk_pct > 4.0:
                continue
            risk_per_unit = entry_high - stop
            targets = [round(entry_high + risk_per_unit * multiple, 12) for multiple in (1.5, 2.5, 3.5)]
            reward_pct = [(target / entry_high - 1.0) * 100.0 for target in targets]

            fake_risk = 0
            fake_reasons = []
            if not book_available:
                fake_risk += 25; fake_reasons.append("Anlık alış-satış kademesi doğrulanamadı")
            if volume_score < 25:
                fake_risk += 25; fake_reasons.append("Hacim teyidi zayıf")
            if buy_score < 25:
                fake_risk += 20; fake_reasons.append("Alış kademesi üstünlüğü görünmüyor")
            if spread_pct is not None and spread_pct > 0.20:
                fake_risk += 20; fake_reasons.append("Alış-satış farkı geniş")
            if c5 > 3.0:
                fake_risk += 20; fake_reasons.append("Fiyat kısa sürede aşırı uzamış olabilir")
            if not breakout and momentum_score > 45:
                fake_risk += 15; fake_reasons.append("Momentum var ancak tepe kırılımı teyit edilmedi")
            fake_risk = min(100, fake_risk)
            reliability = max(5, min(95, round(score * 0.72 + (100 - fake_risk) * 0.28)))
            if age_ms > 10_000:
                reliability = max(5, reliability - 15)

            results.append({
                "symbol": symbol, "exchange": "Binance Global", "price": round(price, 12),
                "opportunity_score": score, "components": components,
                "signals": reasons, "entry_zone": [round(entry_low, 12), round(entry_high, 12)],
                "stop": round(stop, 12), "targets": targets,
                "risk_pct": round(risk_pct, 2), "target_returns_pct": [round(x, 2) for x in reward_pct],
                "reliability": reliability, "fake_move_risk": fake_risk,
                "fake_move_risk_label": "Yüksek" if fake_risk >= 60 else ("Orta" if fake_risk >= 30 else "Düşük"),
                "risk_reasons": fake_reasons, "volume_ratio": round(volume_ratio, 2),
                "change_1m": round(c1, 2), "change_3m": round(c3, 2), "change_5m": round(c5, 2),
                "spread_pct": round(spread_pct, 3) if spread_pct is not None else None,
                "bid_depth_ratio": round(bid_depth_ratio, 3) if book_available else None,
                "order_book_confirmed": book_available,
                "quote_volume_24h": round(quote_volume_24h, 2), "top_book_depth": round(depth_total, 2),
                "data_age_seconds": round(max(0, age_ms) / 1000, 1),
                "analysis_model": "Açıklanabilir çok faktörlü skor; eğitilmiş LightGBM olasılığı bu akışta henüz yok",
                "live_orders_enabled": False,
            })
        except (TypeError, ValueError, IndexError, ZeroDivisionError):
            continue
    results.sort(key=lambda row: (row["opportunity_score"], row["reliability"]), reverse=True)
    return results[:30]
