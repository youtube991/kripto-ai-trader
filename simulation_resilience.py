"""Simulation resilience diagnostics; deliberately isolated from live exchange execution."""
from __future__ import annotations

import threading
import time
from datetime import datetime, timezone
from typing import Any


PORTFOLIOS = (("global", "USDT"), ("tr", "USDT"), ("tr", "TRY"))


def execution_cost(exchange: str, fee_rate: float, slippage: float) -> dict[str, float]:
    """Return validated venue-specific rates; caller supplies safe defaults."""
    venue = str(exchange or "").lower()
    if venue not in {"global", "tr"}:
        raise ValueError("Unsupported simulation venue")
    fee = float(fee_rate)
    slip = float(slippage)
    if not (0 <= fee <= 0.02 and 0 <= slip <= 0.02):
        raise ValueError("Fee and slippage must be between 0 and 2 percent")
    return {"fee_rate": fee, "slippage": slip}


def simulate_round_trip(side: str, reference_price: float, quantity: float,
                        fee_rate: float, slippage: float) -> dict[str, float]:
    """Calculate conservative simulated BUY/SELL execution and fees."""
    side = str(side).upper()
    price, qty = float(reference_price), float(quantity)
    if side not in {"BUY", "SELL"} or price <= 0 or qty <= 0:
        raise ValueError("Side, price or quantity is invalid")
    costs = execution_cost("global", fee_rate, slippage)
    fill = price * (1 + costs["slippage"] if side == "BUY" else 1 - costs["slippage"])
    notional = fill * qty
    fee = notional * costs["fee_rate"]
    return {"reference_price": price, "fill_price": fill, "quantity": qty,
            "notional": notional, "fee": fee,
            "cash_delta": -(notional + fee) if side == "BUY" else notional - fee}


def audit_portfolio_isolation(settings: dict[str, Any], trades: list[dict[str, Any]]) -> dict[str, Any]:
    """Check the three existing virtual portfolios without changing any balances."""
    balances = {}
    errors = []
    for exchange, quote in PORTFOLIOS:
        key = f"paper_balance_{exchange}_{quote}"
        try:
            value = float(settings.get(key))
            if value < 0:
                raise ValueError()
            balances[f"{exchange}:{quote}"] = value
        except (TypeError, ValueError):
            errors.append(f"missing_or_invalid_balance:{exchange}:{quote}")
    counts = {f"{exchange}:{quote}": 0 for exchange, quote in PORTFOLIOS}
    for trade in trades:
        exchange = str(trade.get("exchange") or "global").lower()
        quote = str(trade.get("quote_asset") or "USDT").upper()
        portfolio = f"{exchange}:{quote}"
        if portfolio not in counts:
            errors.append(f"invalid_trade_portfolio:{portfolio}")
        else:
            counts[portfolio] += 1
    return {"ok": not errors, "balances": balances, "trade_counts": counts,
            "errors": errors, "read_only": True}


class ResilienceMonitor:
    """Thread-safe in-process uptime and feed fault counters; no worker threads."""
    def __init__(self):
        self._lock = threading.RLock()
        self.started_monotonic = time.monotonic()
        self.started_at = datetime.now(timezone.utc).isoformat()
        self.feeds: dict[str, dict[str, Any]] = {}
        self.events = {"disconnects": 0, "reconnects": 0, "errors": 0, "stale_events": 0}

    def record(self, feed: str, event: str, detail: str | None = None):
        if feed not in {"global", "tr", "tr_klines", "tr_position_book"}:
            raise ValueError("Unknown market-data feed")
        if event not in {"connected", "message", "disconnected", "reconnected", "error"}:
            raise ValueError("Unknown feed event")
        now_mono = time.monotonic()
        with self._lock:
            item = self.feeds.setdefault(feed, {"connected": False, "last_message_monotonic": None,
                                                "last_event_at": None, "last_error": None,
                                                "messages": 0, "disconnects": 0, "reconnects": 0})
            previously_seen = item["last_event_at"] is not None
            previously_connected = item["connected"]
            item["last_event_at"] = datetime.now(timezone.utc).isoformat()
            if event in {"connected", "reconnected"}:
                item["connected"] = True
                if event == "reconnected" or (event == "connected" and previously_seen and not previously_connected):
                    item["reconnects"] += 1
                    self.events["reconnects"] += 1
            elif event == "disconnected":
                item["connected"] = False
                item["disconnects"] += 1
                self.events["disconnects"] += 1
            elif event == "message":
                item["last_message_monotonic"] = now_mono
                item["messages"] += 1
            elif event == "error":
                item["last_error"] = str(detail or "unspecified")[:240]
                self.events["errors"] += 1

    def snapshot(self, stale_after_seconds: int = 60) -> dict[str, Any]:
        now_mono = time.monotonic()
        with self._lock:
            feeds = {}
            for name, raw in self.feeds.items():
                item = dict(raw)
                last = item.pop("last_message_monotonic", None)
                age = max(0.0, now_mono - last) if last is not None else None
                item["message_age_seconds"] = round(age, 2) if age is not None else None
                item["stale"] = age is None or age > stale_after_seconds
                feeds[name] = item
            return {"started_at": self.started_at,
                    "uptime_seconds": int(now_mono - self.started_monotonic),
                    "feeds": feeds, "events": dict(self.events),
                    "stale_after_seconds": stale_after_seconds}

    def report(self, portfolio_audit: dict[str, Any]) -> dict[str, Any]:
        snapshot = self.snapshot()
        stale = [name for name, feed in snapshot["feeds"].items() if feed["stale"]]
        return {"generated_at": datetime.now(timezone.utc).isoformat(),
                "simulation_only": True, "exchange_orders_sent": False,
                "uptime": snapshot, "portfolio_audit": portfolio_audit,
                "health": "warning" if stale or not portfolio_audit.get("ok") else "ok",
                "stale_feeds": stale}


monitor = ResilienceMonitor()
