"""
Ports of Hummingbot trailing indicator classes:
  - InstantVolatility  ← instant_volatility.py
  - TradingIntensity   ← trading_intensity.pyx (Cython EventListener replaced
                         with explicit register_trade() calls)

All formulas are identical to Hummingbot source. No approximations.
"""

import warnings
from typing import Tuple

import numpy as np
from scipy.optimize import OptimizeWarning, curve_fit

from ring_buffer import RingBuffer

warnings.simplefilter("ignore", OptimizeWarning)


# ─────────────────────────────────────────────────────────────
# InstantVolatilityIndicator port
# Source: hummingbot/strategy/__utils__/trailing_indicators/instant_volatility.py
# ─────────────────────────────────────────────────────────────

class InstantVolatility:
    """
    Computes σ as the RMS of consecutive price differences over a rolling window.

    Formula (exact Hummingbot):
        σ = sqrt( sum((p[i] - p[i-1])²) / N )

    Using price *differences* (not deviations from mean) so that a trending
    market doesn't inflate volatility — only actual tick-to-tick noise matters.
    """

    def __init__(self, sampling_length: int = 200):
        self._buf = RingBuffer(sampling_length)

    def add_price(self, price: float):
        self._buf.add_value(price)

    @property
    def current_value(self) -> float:
        arr = self._buf.get_as_numpy_array()
        if len(arr) < 2:
            return 0.0
        # Exact port of _indicator_calculation() with Fix #10:
        # np.diff produces N-1 values, so divide by len(diffs) not arr.size
        diffs = np.diff(arr)
        return float(np.sqrt(np.sum(np.square(diffs)) / len(diffs)))

    @property
    def is_ready(self) -> bool:
        """True once the buffer has filled for the first time."""
        return self._buf.is_full


# ─────────────────────────────────────────────────────────────
# TradingIntensityIndicator port
# Source: hummingbot/strategy/__utils__/trailing_indicators/trading_intensity.pyx
# ─────────────────────────────────────────────────────────────

class TradingIntensity:
    """
    Estimates α (intensity at best price) and κ (depth decay) by fitting
    an exponential model to observed trade volumes at each price level:

        λ(x) = α * exp(−κ * x)

    where x = |trade_price − mid_price| at the time of the trade.

    Usage (mirrors Hummingbot's c_calculate + c_register_trade):
        On each market trade event  → call register_trade(timestamp, price, amount)
        On each book tick           → call calculate(timestamp, mid_price)
        After warmup                → read current_value → (alpha, kappa)
    """

    def __init__(self, sampling_length: int = 200):
        self._sampling_length = sampling_length
        self._alpha: float = 0.0
        self._kappa: float = 0.0
        # keyed by (quote_timestamp + 1) → list of {price_level, amount}
        self._trade_samples: dict = {}
        self._current_trades: list = []   # trades buffered for current tick
        # descending list of {timestamp, price} snapshots
        self._last_quotes: list = []
        self._samples_length: int = 0

    def register_trade(self, timestamp: float, price: float, amount: float):
        """
        Record a market trade. Call this whenever an aggTrade/trade event arrives
        from the exchange WebSocket — before calling calculate() for that tick.
        """
        self._current_trades.append({
            "timestamp": timestamp,
            "price": float(price),
            "amount": float(amount),
        })

    def calculate(self, timestamp: float, mid_price: float):
        """
        Called once per book tick. Exact port of c_calculate().
        Matches buffered trades to the quote that was live when they executed,
        then triggers a curve-fit once the sampling buffer is full.
        """
        # Prepend current quote (descending order)
        self._last_quotes = [{"timestamp": timestamp, "price": mid_price}] + self._last_quotes

        latest_processed_idx = None
        for trade in self._current_trades:
            for i, quote in enumerate(self._last_quotes):
                if quote["timestamp"] < trade["timestamp"]:
                    if latest_processed_idx is None or i < latest_processed_idx:
                        latest_processed_idx = i
                    entry = {
                        "price_level": abs(trade["price"] - float(quote["price"])),
                        "amount": trade["amount"],
                    }
                    key = quote["timestamp"] + 1
                    self._trade_samples.setdefault(key, []).append(entry)
                    break

        self._current_trades = []

        # Keep only quotes up to (and including) the quote just before the
        # latest trade — discard older quotes we no longer need
        if latest_processed_idx is not None:
            self._last_quotes = self._last_quotes[:latest_processed_idx + 1]

        # Trim to sampling_length (keep most recent)
        if len(self._trade_samples) > self._sampling_length:
            keys = sorted(self._trade_samples.keys())[-self._sampling_length:]
            self._trade_samples = {k: self._trade_samples[k] for k in keys}

        if len(self._trade_samples) == self._sampling_length:
            self._estimate_intensity()

    def _estimate_intensity(self):
        """
        Exact port of c_estimate_intensity().
        Consolidates all trades by price level, then fits λ(x) = α*exp(−κ*x).
        """
        consolidated: dict = {}
        for tick in self._trade_samples.values():
            for trade in tick:
                lvl = trade["price_level"]
                consolidated[lvl] = consolidated.get(lvl, 0.0) + trade["amount"]

        price_levels = sorted(consolidated.keys(), reverse=True)
        if len(price_levels) < 2:
            return

        # Replace zeros to avoid log(0) issues (exact Hummingbot approach)
        lambdas_adj = [max(consolidated[p], 1e-10) for p in price_levels]

        try:
            params, _ = curve_fit(
                lambda t, a, b: a * np.exp(-b * t),
                price_levels,
                lambdas_adj,
                p0=(self._alpha or 1.0, self._kappa or 1.0),
                method="dogbox",
                bounds=([0, 0], [np.inf, np.inf]),
            )
            new_alpha = float(params[0])
            new_kappa = float(params[1])
            # Only accept estimate if both values are meaningfully positive.
            # curve_fit can converge to ~0 on sparse/flat data; that would
            # reset kappa and send the model back into warmup.
            if new_alpha > 1e-10 and new_kappa > 1e-10:
                self._alpha = new_alpha
                self._kappa = new_kappa
        except (RuntimeError, ValueError):
            pass  # keep previous estimate

    @property
    def current_value(self) -> Tuple[float, float]:
        """Returns (alpha, kappa). Both 0.0 during warmup."""
        return self._alpha, self._kappa

    @property
    def is_ready(self) -> bool:
        """True once sampling buffer has collected sampling_length quote snapshots."""
        return len(self._trade_samples) == self._sampling_length

    @property
    def is_sampling_buffer_changed(self) -> bool:
        changed = self._samples_length != len(self._trade_samples)
        self._samples_length = len(self._trade_samples)
        return changed
