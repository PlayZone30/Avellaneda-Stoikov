"""
Real-time in-memory inventory tracker.

Tracks:
  - Paper maker balances (BTC + USDT), updated on every fill
  - Net BTC imbalance (sum of BUY fills - SELL fills) for hedge sizing
  - Open maker orders (for cancel/re-place logic)
  - Simulated hedge position (updated by paper_hedge.py)
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Dict, Optional

import config as cfg


@dataclass
class OpenOrder:
    order_id: int
    client_order_id: str
    side: str          # "BUY" or "SELL"
    price: float
    amount: float
    placed_at: float   # time.time()


class Inventory:
    """Thread-safe in-memory state for the maker + hedge."""

    def __init__(
        self,
        initial_btc:  float = cfg.INITIAL_BTC,
        initial_usdt: float = cfg.INITIAL_USDT,
    ):
        self._lock = threading.Lock()

        # Paper balances — updated on every maker fill
        self._btc  = Decimal(str(initial_btc))
        self._usdt = Decimal(str(initial_usdt))

        # Running fill imbalance: buy fills increase, sell fills decrease
        # This is the "inventory accumulated from market activity" the hedge must offset
        self._net_btc = Decimal("0")

        # Simulated open hedge position (positive = long, negative = short on perp)
        self._hedge_position = Decimal("0")

        # Active maker orders: order_id → OpenOrder
        self._open_orders: Dict[int, OpenOrder] = {}

        # Track last fill time per side (for filled_order_delay)
        self._last_fill_time: Dict[str, float] = {"BUY": 0.0, "SELL": 0.0}

    # ─────────────────────────────────────────────────────────
    # Fill handlers
    # ─────────────────────────────────────────────────────────

    def on_maker_fill(
        self,
        side: str,
        price: float,
        amount: float,
        fee_usdt: float = 0.0,
    ) -> Decimal:
        """
        Called when a maker limit order is filled (fully or partially).
        Updates paper balances and net_btc. Returns new net_btc.
        """
        with self._lock:
            price_d  = Decimal(str(price))
            amount_d = Decimal(str(amount))
            fee_d    = Decimal(str(fee_usdt))

            if side == "BUY":
                self._btc  += amount_d
                self._usdt -= price_d * amount_d + fee_d
                self._net_btc += amount_d
            else:  # SELL
                self._btc  -= amount_d
                self._usdt += price_d * amount_d - fee_d
                self._net_btc -= amount_d

            self._last_fill_time[side] = time.time()
            return self._net_btc

    def on_hedge_simulated(self, side: str, amount: float, fill_price: float, fee_usdt: float = 0.0):
        """
        Called by paper_hedge when a simulated hedge is recorded.
        Updates hedge_position AND adjusts paper USDT balance for the notional + fee.
        (Fix #1: fee must be deducted so the AS model sees the correct portfolio value)
        """
        with self._lock:
            amount_d   = Decimal(str(amount))
            notional_d = Decimal(str(fill_price)) * amount_d
            fee_d      = Decimal(str(fee_usdt))
            if side == "BUY":
                self._hedge_position += amount_d
                self._usdt -= notional_d + fee_d   # paid to buy
            else:  # SELL short on perp: receive notional, pay fee
                self._hedge_position -= amount_d
                self._usdt += notional_d - fee_d   # proceeds minus fee

    def apply_funding(self, amount_usdt: float):
        """
        Called by the funding accrual loop to credit/debit funding P&L
        into the paper USDT balance so the AS model always sees the correct
        total portfolio value.

        Positive amount_usdt = short receives funding (USDT increases).
        Negative amount_usdt = short pays funding (USDT decreases).
        """
        with self._lock:
            self._usdt += Decimal(str(amount_usdt))

    # ─────────────────────────────────────────────────────────
    # Order tracking
    # ─────────────────────────────────────────────────────────

    def add_order(self, order: OpenOrder):
        with self._lock:
            self._open_orders[order.order_id] = order

    def remove_order(self, order_id: int) -> Optional[OpenOrder]:
        with self._lock:
            return self._open_orders.pop(order_id, None)

    def clear_orders(self):
        with self._lock:
            self._open_orders.clear()

    def get_open_orders(self) -> list[OpenOrder]:
        with self._lock:
            return list(self._open_orders.values())

    def is_order_stale(self, order: OpenOrder) -> bool:
        return (time.time() - order.placed_at) > cfg.MAX_ORDER_AGE

    def is_side_delayed(self, side: str) -> bool:
        """Returns True if we should skip re-quoting this side (filled_order_delay)."""
        with self._lock:  # Fix #2: hold lock on dict read
            return (time.time() - self._last_fill_time[side]) < cfg.FILLED_ORDER_DELAY_SECS

    # ─────────────────────────────────────────────────────────
    # Hedge sizing
    # ─────────────────────────────────────────────────────────

    def required_hedge_delta(self) -> Decimal:
        """
        How much we need to adjust the hedge position by.

        required_hedge = -(net_btc * HEDGE_RATIO)
        delta = required_hedge - current_hedge_position

        A positive delta means we need to go more long on the perp (buy).
        A negative delta means we need to go more short (sell).

        Example: maker accumulated +0.002 BTC (net_btc=+0.002)
          required_hedge = -0.002  (need -0.002 short)
          if hedge_position = 0:  delta = -0.002  → SELL 0.002 on perp
        """
        with self._lock:
            required = -(self._net_btc * Decimal(str(cfg.HEDGE_RATIO)))
            return required - self._hedge_position

    # ─────────────────────────────────────────────────────────
    # Read-only properties (copies — safe to read outside lock for display)
    # ─────────────────────────────────────────────────────────

    @property
    def btc_balance(self) -> float:
        return float(self._btc)

    @property
    def usdt_balance(self) -> float:
        return float(self._usdt)

    @property
    def net_btc(self) -> float:
        return float(self._net_btc)

    @property
    def hedge_position(self) -> float:
        return float(self._hedge_position)

    @property
    def net_delta(self) -> float:
        """Net exposure: maker_net_btc + hedge_position (should be ~0 when hedged)."""
        return float(self._net_btc + self._hedge_position)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "btc_balance":    float(self._btc),
                "usdt_balance":   float(self._usdt),
                "net_btc":        float(self._net_btc),
                "hedge_position": float(self._hedge_position),
                "net_delta":      float(self._net_btc + self._hedge_position),
                "open_orders":    len(self._open_orders),
            }
