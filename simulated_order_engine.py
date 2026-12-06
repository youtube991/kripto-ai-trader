"""Deterministic, in-memory simulated spot order engine.

This module never connects to an exchange and never sends real orders.
It is intentionally isolated from the live trading/account code.
"""
from __future__ import annotations

import threading
import uuid
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
from typing import Any


class OrderValidationError(ValueError):
    pass


class IdempotencyConflict(OrderValidationError):
    pass


def _decimal(value: Any, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise OrderValidationError(f"{field} sayısal olmalı.")
    if not result.is_finite():
        raise OrderValidationError(f"{field} sonlu bir sayı olmalı.")
    return result


def _floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise OrderValidationError("stepSize/tickSize sıfırdan büyük olmalı.")
    units = (value / step).to_integral_value(rounding=ROUND_FLOOR)
    return units * step


def _ceil_to_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise OrderValidationError("tickSize sıfırdan büyük olmalı.")
    units = (value / step).to_integral_value(rounding=ROUND_CEILING)
    return units * step


def normalize_limit_order(symbol: str, side: str, quantity: Any, price: Any,
                          filters: dict[str, Any]) -> dict[str, str]:
    """Validate and normalize a LIMIT order using Binance-style symbol filters."""
    symbol = str(symbol or "").strip().upper()
    side = str(side or "").strip().upper()
    if not symbol or not symbol.isalnum():
        raise OrderValidationError("Geçerli bir sembol gerekli.")
    if side not in {"BUY", "SELL"}:
        raise OrderValidationError("Yön BUY veya SELL olmalı.")
    if not isinstance(filters, dict):
        raise OrderValidationError("Sembol filtreleri eksik veya geçersiz.")

    qty = _decimal(quantity, "Miktar")
    raw_price = _decimal(price, "Fiyat")
    min_qty = _decimal(filters.get("minQty", "0"), "minQty")
    step = _decimal(filters.get("stepSize", "0"), "stepSize")
    min_notional = _decimal(filters.get("minNotional", "0"), "minNotional")
    tick = _decimal(filters.get("tickSize", "0"), "tickSize")
    max_qty = _decimal(filters.get("maxQty", "0"), "maxQty")

    if qty <= 0 or raw_price <= 0:
        raise OrderValidationError("Miktar ve fiyat sıfırdan büyük olmalı.")
    normalized_qty = _floor_to_step(qty, step)
    # BUY rounds down to avoid paying more; SELL rounds up to avoid accepting less.
    normalized_price = (_floor_to_step(raw_price, tick) if side == "BUY"
                        else _ceil_to_step(raw_price, tick))
    if normalized_qty < min_qty:
        raise OrderValidationError("Yuvarlanmış miktar minimum miktarın altında.")
    if max_qty > 0 and normalized_qty > max_qty:
        raise OrderValidationError("Miktar maksimum emir miktarını aşıyor.")
    notional = normalized_qty * normalized_price
    if notional < min_notional:
        raise OrderValidationError("Emir tutarı minimum notional değerinin altında.")
    return {
        "symbol": symbol,
        "side": side,
        "quantity": format(normalized_qty, "f"),
        "price": format(normalized_price, "f"),
        "notional": format(notional, "f"),
    }


class SimulatedOrderEngine:
    """Thread-safe in-memory order lifecycle simulator; no exchange adapter."""

    def __init__(self):
        self._lock = threading.RLock()
        self._orders: dict[str, dict[str, Any]] = {}
        self._idempotency: dict[str, str] = {}

    def submit(self, client_order_id: str, symbol: str, side: str,
               quantity: Any, price: Any, filters: dict[str, Any],
               fill_ratio: Any = 1) -> dict[str, Any]:
        client_order_id = str(client_order_id or "").strip()
        if not client_order_id or len(client_order_id) > 64:
            raise OrderValidationError("1-64 karakterlik client_order_id gerekli.")
        normalized = normalize_limit_order(symbol, side, quantity, price, filters)
        ratio = _decimal(fill_ratio, "fill_ratio")
        if ratio < 0 or ratio > 1:
            raise OrderValidationError("fill_ratio 0 ile 1 arasında olmalı.")

        with self._lock:
            existing_id = self._idempotency.get(client_order_id)
            if existing_id:
                existing = self._orders[existing_id]
                comparable = {k: existing[k] for k in normalized}
                if comparable != normalized:
                    raise IdempotencyConflict("Aynı client_order_id farklı emir içeriğiyle tekrar kullanılamaz.")
                return dict(existing)

            order_id = str(uuid.uuid4())
            qty = Decimal(normalized["quantity"])
            filled = _floor_to_step(qty * ratio, _decimal(filters["stepSize"], "stepSize"))
            if filled > qty:
                filled = qty
            remaining = qty - filled
            status = "NEW" if filled == 0 else ("FILLED" if remaining == 0 else "PARTIALLY_FILLED")
            order = {
                "order_id": order_id,
                "client_order_id": client_order_id,
                **normalized,
                "status": status,
                "executed_quantity": format(filled, "f"),
                "remaining_quantity": format(remaining, "f"),
                "average_fill_price": normalized["price"] if filled > 0 else None,
                "simulated": True,
                "exchange_request_sent": False,
            }
            self._orders[order_id] = order
            self._idempotency[client_order_id] = order_id
            return dict(order)

    def get(self, order_id: str) -> dict[str, Any] | None:
        with self._lock:
            order = self._orders.get(str(order_id or ""))
            return dict(order) if order else None

    def cancel(self, order_id: str) -> dict[str, Any]:
        with self._lock:
            order = self._orders.get(str(order_id or ""))
            if not order:
                raise OrderValidationError("Simülasyon emri bulunamadı.")
            if order["status"] in {"FILLED", "CANCELED"}:
                raise OrderValidationError("Tamamlanmış veya iptal edilmiş emir iptal edilemez.")
            order["status"] = "CANCELED"
            return dict(order)


engine = SimulatedOrderEngine()
