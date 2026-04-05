"""
Realistic paper hedge simulator.

When a hedge fires, we:
  1. Fetch real Binance live orderbook (bid/ask) — true taker fill price
  2. Compute slippage = |hedge_fill_price - maker_fill_price| × amount
     (i.e. the actual price difference between where our maker order filled
      and where the hedge taker order executes — exactly what the user means
      by slippage)
  3. Apply taker fee (0.04%) on the hedge fill price
  4. Fetch current funding rate
  5. Record the simulated fill to SQLite as if it were real
  6. Update inventory.hedge_position

Funding accrual runs as a background loop — every FUNDING_ACCRUAL_INTERVAL_SECS
it computes the P&L that would accrue on the open hedge position and writes it
to the funding_payments table.
"""

from __future__ import annotations

import asyncio
import logging
import time
from decimal import Decimal

import config as cfg
from inventory import Inventory

log = logging.getLogger(__name__)


class PaperHedge:
    def __init__(self, client, inventory: Inventory, db):
        self._client = client
        self._inv    = inventory
        self._db     = db

    async def simulate(self, side: str, amount: float, maker_fill_price: float):
        """
        Simulate a hedge fill with realistic slippage.

        Slippage is calculated the correct way:
          - Fetch the live orderbook from Binance
          - SELL hedge fills at the current best BID  (taker crosses the bid)
          - BUY  hedge fills at the current best ASK  (taker crosses the ask)
          - slippage_per_btc = |fill_price - maker_fill_price|
            i.e. the actual price difference between where OUR maker order
            filled and where the hedge taker order executes.

        Example:
          Our ASK filled at $99.00  (maker_fill_price)
          5ms later best BID = $98.97
          → hedge SELL fill_price = $98.97
          → slippage_per_btc     = $99.00 - $98.97 = $0.03
          → slippage_usdt        = $0.03 × amount

        Args:
            side:             "BUY" or "SELL" hedge direction
            amount:           BTC quantity to hedge (always positive)
            maker_fill_price: price at which our maker order was filled
        """
        try:
            orderbook    = await self._client.get_orderbook(cfg.SYMBOL, limit=5)
            funding_rate = await self._client.get_funding_rate(cfg.SYMBOL)
        except Exception as e:
            log.error(f"Paper hedge: could not fetch market data: {e}")
            return

        mark_price = orderbook["mid"]   # mid = (best_bid + best_ask) / 2

        # ── True taker fill price: cross the live spread ──────────────────────
        # A taker SELL crosses into bids  → fills at best bid (below mid)
        # A taker BUY  crosses into asks  → fills at best ask (above mid)
        if side == "SELL":
            fill_price = orderbook["bid"]   # we sell into the best bid
        else:
            fill_price = orderbook["ask"]   # we buy  out of the best ask

        # ── Slippage: actual price difference vs our maker fill price ─────────
        # For a SELL hedge after a BUY maker fill:
        #   maker bought at $99.00 → hedge fills at bid $98.97 → slip = $0.03
        # For a BUY hedge after a SELL maker fill:
        #   maker sold at $99.00 → hedge fills at ask $99.04 → slip = $0.04
        slippage_per_btc = abs(fill_price - maker_fill_price)
        slippage_usdt    = slippage_per_btc * amount
        slippage_pct     = (slippage_per_btc / maker_fill_price * 100) if maker_fill_price else 0.0

        taker_fee = fill_price * amount * cfg.TAKER_FEE_RATE
        notional  = fill_price * amount

        log.info(
            f"[HEDGE] Paper {side} {amount:.6f} BTC"
            f"  maker_filled_at={maker_fill_price:.2f}"
            f"  hedge_fill={fill_price:.2f} ({'bid' if side == 'SELL' else 'ask'})"
            f"  mark={mark_price:.2f}"
            f"  slip={slippage_per_btc:.4f} USDT/BTC ({slippage_pct:.4f}%)"
            f"  slip_total={slippage_usdt:.4f} USDT"
            f"  fee={taker_fee:.4f} USDT"
            f"  funding_rate={funding_rate:.6f}"
        )

        # Update in-memory position (Fix #1: pass fee so USDT balance is debited)
        self._inv.on_hedge_simulated(side, amount, fill_price, fee_usdt=taker_fee)

        # Write to DB for dashboard
        await self._db.write_hedge_fill({
            "timestamp":        time.time(),
            "side":             side,
            "amount":           amount,
            "fill_price":       fill_price,
            "mark_price":       mark_price,
            "maker_fill_price": maker_fill_price,
            "slippage_usdt":    slippage_usdt,
            "taker_fee":        taker_fee,
            "notional":         notional,
            "funding_rate":     funding_rate,
            "status":           "FILLED",
        })

    async def run_funding_accrual_loop(self):
        """
        Background loop that accrues funding P&L on the open hedge position.
        Funding is paid/received every 8 hours; we accrue proportionally each minute.

        If we are SHORT and funding_rate > 0: we receive funding (positive P&L).
        If we are SHORT and funding_rate < 0: we pay funding (negative P&L).
        """
        funding_interval_secs = cfg.FUNDING_INTERVAL_HRS * 3600
        log.info("Funding accrual loop started.")

        while True:
            await asyncio.sleep(cfg.FUNDING_ACCRUAL_INTERVAL_SECS)
            try:
                hedge_pos = self._inv.hedge_position
                if abs(hedge_pos) < 1e-9:
                    continue  # no position — nothing to accrue

                mark_price   = await self._client.get_mark_price(cfg.SYMBOL)
                funding_rate = await self._client.get_funding_rate(cfg.SYMBOL)

                # Proportional accrual for this interval
                interval_fraction = cfg.FUNDING_ACCRUAL_INTERVAL_SECS / funding_interval_secs
                # Positive hedge_pos = long → pay if funding_rate > 0
                # Negative hedge_pos = short → receive if funding_rate > 0
                funding_pnl = -hedge_pos * mark_price * funding_rate * interval_fraction

                if abs(funding_pnl) < 1e-6:
                    continue

                log.debug(
                    f"[FUNDING] pos={hedge_pos:.6f} BTC, rate={funding_rate:.6f}, "
                    f"accrual={funding_pnl:.4f} USDT"
                )

                # Apply funding to in-memory USDT so AS model sees correct portfolio value
                self._inv.apply_funding(funding_pnl)

                await self._db.write_funding_payment({
                    "timestamp":     time.time(),
                    "amount_usdt":   funding_pnl,
                    "position_size": hedge_pos,
                    "mark_price":    mark_price,
                    "rate":          funding_rate,
                })

            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.error(f"Funding accrual error: {e}")
