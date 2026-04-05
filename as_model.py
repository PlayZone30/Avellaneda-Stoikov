"""
Port of Hummingbot's Avellaneda-Stoikov reservation price and optimal spread
calculation from avellaneda_market_making.pyx lines 713–807.

All formulas are identical to the Hummingbot source — including the exact
inventory skew normalisation and the infinite-timespan T=1 fix.
Uses Python Decimal arithmetic throughout (same as Hummingbot).
"""

from __future__ import annotations

import math
from decimal import Decimal, InvalidOperation
from typing import Optional

import config as cfg


# ─────────────────────────────────────────────────────────────
# Core AS formula
# ─────────────────────────────────────────────────────────────

def compute_quotes(
    btc_balance: float,
    usdt_balance: float,
    mid: float,
    sigma: float,        # σ — absolute price volatility from InstantVolatility
    kappa: float,        # κ — order book depth factor from TradingIntensity
    *,
    gamma: float = cfg.RISK_FACTOR,
    inventory_target_base: float = cfg.INVENTORY_TARGET_PCT / 100.0,
    min_spread_pct: float = cfg.MIN_SPREAD_PCT,
    order_amount: float = cfg.ORDER_AMOUNT,
    n_levels: int = cfg.ORDER_LEVELS,
    level_distance_pct: float = cfg.LEVEL_DISTANCE_PCT,
) -> Optional[dict]:
    """
    Compute reservation price, optimal spread, and all bid/ask quote levels.

    Returns None during warmup (σ=0 or κ=0 — model not ready yet).

    Exact port of c_calculate_reservation_price_and_optimal_spread() +
    c_calculate_target_inventory() + c_calculate_inventory():

    Formulas:
        inventory  = (btc * mid + usdt) / mid          [total portfolio in BTC]
        q_target   = inventory * inventory_target_base  [target BTC amount]
        q          = (btc - q_target) / inventory       [normalised inventory skew]

        T          = 1   (infinite timespan — fixed constant, not time-varying)

        r          = mid  - q * γ * σ * T
        δ          = γ * σ * T  +  2/γ * ln(1 + γ/κ)
        δ          = max(δ, min_spread)

        optimal_bid = min(r - δ/2,  mid - min_spread/2)
        optimal_ask = max(r + δ/2,  mid + min_spread/2)

        level_step  = δ/2 * level_distance_pct/100
        bid_i       = optimal_bid - i * level_step
        ask_i       = optimal_ask + i * level_step
    """
    if sigma == 0.0 or kappa == 0.0:
        return None

    try:
        price = Decimal(str(mid))

        # ── Inventory calculations (c_calculate_inventory + c_calculate_target_inventory) ──
        btc_d  = Decimal(str(btc_balance))
        usdt_d = Decimal(str(usdt_balance))

        base_value       = btc_d * price                 # BTC value in USDT
        inventory_quote  = base_value + usdt_d           # total portfolio in USDT
        inventory_base   = inventory_quote / price        # total portfolio in BTC units

        if inventory_base == 0:
            return None

        q_target = inventory_base * Decimal(str(inventory_target_base))
        # Normalised inventory skew (positive = long, negative = short)
        q = (btc_d - q_target) / inventory_base

        # ── AS model ──
        gamma_d = Decimal(str(gamma))
        sigma_d = Decimal(str(sigma))
        kappa_d = Decimal(str(kappa))
        T       = Decimal("1")   # infinite mode — exactly as in Hummingbot

        reservation_price = price - (q * gamma_d * sigma_d * T)

        # δ = γσT + (2/γ) * ln(1 + γ/κ)
        # Fix #4: Decimal has no .ln() — use math.log on the float value
        log_term = Decimal(str(math.log(float(1 + gamma_d / kappa_d))))
        optimal_spread = gamma_d * sigma_d * T + 2 * log_term / gamma_d

        # Clamp to minimum spread
        min_spread = price / 100 * Decimal(str(min_spread_pct))
        optimal_spread = max(optimal_spread, min_spread)

        # Clamp bid/ask to min_spread distance from mid
        max_limit_bid = price - min_spread / 2
        min_limit_ask = price + min_spread / 2

        optimal_bid = min(reservation_price - optimal_spread / 2, max_limit_bid)
        optimal_ask = max(reservation_price + optimal_spread / 2, min_limit_ask)

        # ── Multi-level order placement ──
        # level_step = optimal_spread/2 * level_distance_pct/100
        level_step = optimal_spread / 2 * Decimal(str(level_distance_pct)) / 100
        amount_d   = Decimal(str(order_amount))

        quotes = []
        for i in range(n_levels):
            bid_price = optimal_bid - i * level_step
            ask_price = optimal_ask + i * level_step
            if bid_price > 0:
                quotes.append({"side": "BUY",  "price": float(bid_price), "amount": float(amount_d)})
            if ask_price > 0:
                quotes.append({"side": "SELL", "price": float(ask_price), "amount": float(amount_d)})

        return {
            "reservation_price": float(reservation_price),
            "optimal_spread":    float(optimal_spread),
            "optimal_spread_pct": float(optimal_spread / price * 100),
            "optimal_bid":       float(optimal_bid),
            "optimal_ask":       float(optimal_ask),
            "q":                 float(q),
            "quotes":            quotes,
        }

    except (InvalidOperation, ZeroDivisionError):
        return None


# ─────────────────────────────────────────────────────────────
# Order refresh logic
# ─────────────────────────────────────────────────────────────

def should_refresh(
    current_quotes: list[dict],
    new_quotes: list[dict],
    tolerance_pct: float = cfg.ORDER_REFRESH_TOLERANCE_PCT,
) -> bool:
    """
    Returns True if any existing order's price has moved more than
    tolerance_pct away from the newly computed price.
    Mirrors Hummingbot's order_refresh_tolerance_pct logic.
    """
    if len(current_quotes) != len(new_quotes):
        return True
    for cur, new in zip(current_quotes, new_quotes):
        if cur["side"] != new["side"]:
            return True
        drift = abs(cur["price"] - new["price"]) / cur["price"] * 100
        if drift > tolerance_pct:
            return True
    return False
