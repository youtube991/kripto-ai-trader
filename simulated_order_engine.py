"""Deterministic, in-memory simulated spot order engine.

This module never connects to an exchange and never sends real orders.
It is intentionally isolated from the live trading/account code.
"""
from __future__ import annotations

import threading
import uuid
import copy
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
        self._save_state = None

    def configure_persistence(self, load_state, save_state):
        """Attach durable application storage; never contacts an exchange."""
        with self._lock:
            self._save_state = save_state
            state = load_state() or {}
            if not isinstance(state, dict):
                raise OrderValidationError("Kalıcı emir defteri geçersiz; işlem durduruldu.")
            orders = state.get("orders", {})
            idempotency = state.get("idempotency", {})
            if not isinstance(orders, dict) or not isinstance(idempotency, dict):
                raise OrderValidationError("Kalıcı emir defteri yapısı geçersiz; işlem durduruldu.")
            for order_id, order in orders.items():
                if not isinstance(order, dict) or order.get("order_id") != order_id:
                    raise OrderValidationError("Kalıcı emir kaydı geçersiz; işlem durduruldu.")
                if order.get("status") not in {"NEW", "PARTIALLY_FILLED", "FILLED", "CANCELED"}:
                    raise OrderValidationError("Kalıcı emir durumu geçersiz; işlem durduruldu.")
                try:
                    total = _decimal(order["quantity"], "quantity")
                    executed = _decimal(order["executed_quantity"], "executed_quantity")
                    remaining = _decimal(order["remaining_quantity"], "remaining_quantity")
                    step = _decimal(order["step_size"], "step_size")
                    tick = _decimal(order["tick_size"], "tick_size")
                    fills = order["fills"]
                    if (total <= 0 or executed < 0 or remaining < 0 or
                            executed + remaining != total or step <= 0 or tick <= 0 or
                            not isinstance(fills, list)):
                        raise ValueError("invalid order totals")
                    fill_total = Decimal("0")
                    fill_ids = set()
                    for fill in fills:
                        fid = fill["fill_id"]
                        fq = _decimal(fill["quantity"], "fill quantity")
                        fp = _decimal(fill["price"], "fill price")
                        if not fid or fid in fill_ids or fq <= 0 or fp <= 0:
                            raise ValueError("invalid fill")
                        fill_ids.add(fid)
                        fill_total += fq
                    if fill_total != executed:
                        raise ValueError("fill total mismatch")
                except (KeyError, TypeError, ValueError, InvalidOperation):
                    raise OrderValidationError("Kalıcı emir kaydı tutarsız; işlem durduruldu.")
            for client_id, order_id in idempotency.items():
                if (not isinstance(client_id, str) or order_id not in orders or
                        orders[order_id].get("client_order_id") != client_id):
                    raise OrderValidationError("Kalıcı idempotency kaydı tutarsız; işlem durduruldu.")
            if len(idempotency) != len(orders):
                raise OrderValidationError("Kalıcı emir/idempotency sayıları uyuşmuyor; işlem durduruldu.")
            self._orders = copy.deepcopy(orders)
            self._idempotency = dict(idempotency)

    def _persist(self):
        if self._save_state:
            self._save_state({
                "orders": copy.deepcopy(self._orders),
                "idempotency": dict(self._idempotency),
            })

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
                return copy.deepcopy(existing)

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
                "step_size": format(_decimal(filters["stepSize"], "stepSize"), "f"),
                "tick_size": format(_decimal(filters["tickSize"], "tickSize"), "f"),
                "status": status,
                "executed_quantity": format(filled, "f"),
                "remaining_quantity": format(remaining, "f"),
                "average_fill_price": normalized["price"] if filled > 0 else None,
                "fills": ([{"fill_id": "initial:" + client_order_id,
                            "quantity": format(filled, "f"),
                            "price": normalized["price"]}] if filled > 0 else []),
                "simulated": True,
                "exchange_request_sent": False,
            }
            self._orders[order_id] = order
            self._idempotency[client_order_id] = order_id
            try:
                self._persist()
            except Exception:
                self._orders.pop(order_id, None)
                self._idempotency.pop(client_order_id, None)
                raise
            return copy.deepcopy(order)

    def get(self, order_id: str) -> dict[str, Any] | None:
        with self._lock:
            order = self._orders.get(str(order_id or ""))
            return copy.deepcopy(order) if order else None

    def apply_fill(self, order_id: str, fill_id: str, quantity: Any,
                   price: Any) -> dict[str, Any]:
        fill_id = str(fill_id or "").strip()
        if not fill_id or len(fill_id) > 128:
            raise OrderValidationError("1-128 karakterlik fill_id gerekli.")
        qty = _decimal(quantity, "Gerçekleşen mikt")
        fill_price = _decimal(price, "Gerçekleşme fiyatı")
        if qty <= 0 or fill_price <= 0:
            raise OrderValidationError("Gerçekleşen miktar ve fiyat sıfırdan büyük olmalı.")
        with self._lock:
            order = self._orders.get(str(order_id or ""))
            if not order:
                raise OrderValidationError("Simülasyon emri bulunamadı.")
            for previous in order.get("fills", []):
                if previous["fill_id"] == fill_id:
                    if previous["quantity"] != format(qty, "f") or previous["price"] != format(fill_price, "f"):
                        raise IdempotencyConflict("Aynı fill_id farklı gerçekleşme verisiyle kullanılamaz.")
                    return copy.deepcopy(order)
            if order["status"] in {"FILLED", "CANCELED"}:
                raise OrderValidationError("Tamamlanmış/iptal edilmiş emre yeni gerçekleşme eklenemez.")
            step = _decimal(order["step_size"], "step_size")
            tick = _decimal(order["tick_size"], "tick_size")
            if _floor_to_step(qty, step) != qty:
                raise OrderValidationError("Gerçekleşen miktar stepSize adımına uymuyor.")
            if _floor_to_step(fill_price, tick) != fill_price:
                raise OrderValidationError("Gerçekleşme fiyatı tickSize adımına uymuyor.")
            remaining = _decimal(order["remaining_quantity"], "Kalan miktar")
            if qty > remaining:
                raise OrderValidationError("Gerçekleşen miktar kalan miktarı aşamaz.")
            old_filled = _decimal(order["executed_quantity"], "Gerçekleşen miktar")
            old_avg = (_decimal(order["average_fill_price"], "Ortalama fiyat")
                       if old_filled > 0 else Decimal("0"))
            new_filled = old_filled + qty
            avg = ((old_filled * old_avg) + (qty * fill_price)) / new_filled
            new_remaining = remaining - qty
            previous = copy.deepcopy(order)
            order.setdefault("fills", []).append({
                "fill_id": fill_id, "quantity": format(qty, "f"),
                "price": format(fill_price, "f"),
            })
            order["executed_quantity"] = format(new_filled, "f")
            order["remaining_quantity"] = format(new_remaining, "f")
            order["average_fill_price"] = format(avg, "f")
            order["status"] = "FILLED" if new_remaining == 0 else "PARTIALLY_FILLED"
            try:
                self._persist()
            except Exception:
                self._orders[order["order_id"]] = previous
                raise
            return copy.deepcopy(order)

    def reconcile_fills(self, order_id: str, observed_fills: list[dict[str, Any]]) -> dict[str, Any]:
        """Compare supplied fill records; performs no exchange or network calls."""
        if not isinstance(observed_fills, list):
            raise OrderValidationError("Gerçekleşme listesi dizi olmalı.")
        with self._lock:
            order = self._orders.get(str(order_id or ""))
            if not order:
                raise OrderValidationError("Simülasyon emri bulunamadı.")
            local = {f["fill_id"]: f for f in order.get("fills", [])}
            observed = {}
            for fill in observed_fills:
                if not isinstance(fill, dict):
                    raise OrderValidationError("Gerçekleşme kaydı nesne olmalı.")
                fill_id = str(fill.get("fill_id") or "").strip()
                qty = _decimal(fill.get("quantity"), "Gerçekleşen mikt")
                price = _decimal(fill.get("price"), "Gerçekleşme fiyatı")
                if not fill_id or qty <= 0 or price <= 0 or fill_id in observed:
                    raise OrderValidationError("Gerçekleşme kaydı geçersiz veya yinelenmiş.")
                observed[fill_id] = {"fill_id": fill_id, "quantity": format(qty, "f"),
                                     "price": format(price, "f")}
            missing = sorted(set(local) - set(observed))
            unexpected = sorted(set(observed) - set(local))
            changed = sorted(k for k in set(local) & set(observed) if local[k] != observed[k])
            return {
                "order_id": order["order_id"], "simulated": True,
                "network_request_sent": False, "matched": not (missing or unexpected or changed),
                "local_fill_count": len(local), "observed_fill_count": len(observed),
                "missing_fill_ids": missing, "unexpected_fill_ids": unexpected,
                "changed_fill_ids": changed,
            }

    def cancel(self, order_id: str) -> dict[str, Any]:
        with self._lock:
            order = self._orders.get(str(order_id or ""))
            if not order:
                raise OrderValidationError("Simülasyon emri bulunamadı.")
            if order["status"] in {"FILLED", "CANCELED"}:
                raise OrderValidationError("Tamamlanmış veya iptal edilmiş emir iptal edilemez.")
            previous = copy.deepcopy(order)
            order["status"] = "CANCELED"
            try:
                self._persist()
            except Exception:
                self._orders[order["order_id"]] = previous
                raise
            return copy.deepcopy(order)


engine = SimulatedOrderEngine()
