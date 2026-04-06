"""
Entry point — single async event loop running:
  1. WebSocket book ticker  → AS model → place/cancel maker orders
  2. WebSocket aggTrade     → TradingIntensity.register_trade()
  3. WebSocket user stream  → fill handler → 5ms hedge timer
  4. Funding accrual loop   → runs every FUNDING_ACCRUAL_INTERVAL_SECS

Run:
    cp .env.example .env
    # fill in your Binance Perpetual Testnet keys
    python main.py
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
import uuid
from typing import Optional

from dotenv import load_dotenv

import as_model
import config as cfg
from binance_client import BinanceClient
from db import Database
from indicators import InstantVolatility, TradingIntensity
from inventory import Inventory, OpenOrder
from paper_hedge import PaperHedge

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("main")


# ─────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────

def _client_order_id(side: str, level: int) -> str:
    return f"pmm_{side[:1]}{level}_{uuid.uuid4().hex[:8]}"


async def cancel_all_maker_orders(client: BinanceClient, inv: Inventory) -> bool:
    """Returns True if cancels succeeded (safe to place new orders)."""
    inv.clear_orders()
    log.debug("Simulated: Cancelled all maker orders.")
    return True


async def place_maker_orders(
    client: BinanceClient,
    inv: Inventory,
    quotes: list[dict],
):
    """Place all quotes from AS model as simulated offline orders."""
    for i, q in enumerate(quotes):
        side   = q["side"]
        price  = round(q["price"], cfg.PRICE_DECIMALS)

        raw_amount = max(q["amount"], cfg.MIN_NOTIONAL / price)
        amount = round(raw_amount, cfg.AMOUNT_DECIMALS)

        if inv.is_side_delayed(side):
            log.debug(f"Skipping {side} — filled_order_delay active.")
            continue
        if price <= 0 or amount <= 0:
            continue

        coid = _client_order_id(side, i)
        # Fake a Binance order ID for local tracking
        fake_order_id = int(time.time() * 1000) + i
        
        inv.add_order(OpenOrder(
            order_id=fake_order_id,
            client_order_id=coid,
            side=side,
            price=price,
            amount=amount,
            placed_at=time.time(),
        ))
        log.debug(f"Simulated Order placed: {side} {amount} @ {price}  id={fake_order_id}")


# ─────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────

async def main():
    api_key    = os.getenv("BINANCE_TESTNET_API_KEY",    "")
    api_secret = os.getenv("BINANCE_TESTNET_API_SECRET", "")
    if not api_key or not api_secret:
        raise RuntimeError("Set BINANCE_TESTNET_API_KEY and BINANCE_TESTNET_API_SECRET in .env")

    client = BinanceClient(api_key, api_secret)
    db     = Database()
    await db.init()

    inv    = Inventory()
    hedge  = PaperHedge(client, inv, db)

    vol_ind = InstantVolatility(cfg.VOL_WINDOW)
    ti_ind  = TradingIntensity(cfg.KAPPA_WINDOW)

    # One-time setup (Skipped for simulated paper trader)
    log.info("Exchange setup complete. (Pure local paper trader)")

    # State shared across callbacks (no lock needed — single event loop)
    last_refresh    = 0.0
    last_db_write   = 0.0
    last_indicator_update = 0.0
    last_fill_price = 0.0   # price of the most recent maker fill (used for slippage calc)
    current_quotes: list[dict] = []
    pending_hedge:  Optional[asyncio.Task] = None
    sigma           = 0.0
    alpha           = 0.0
    kappa           = 0.0
    last_valid_kappa = 0.0  # sticky: never rolls back to 0 once estimated

    # ── Book ticker callback ──────────────────────────────────
    async def on_book_tick(tick: dict):
        nonlocal last_refresh, last_db_write, last_indicator_update, current_quotes, sigma, alpha, kappa, last_valid_kappa

        mid = tick["mid"]
        now = time.time()

        # Hummingbot's indicators are built on a 1.0s strict tick loop.
        # Since bookTicker arrives 50+ times per second on mainnet, we
        # MUST throttle these updates, otherwise a 300-tick window spans
        # just 6 seconds instead of 5 minutes!
        if now - last_indicator_update >= 1.0:
            vol_ind.add_price(mid)
            ti_ind.calculate(now, mid)
            sigma        = vol_ind.current_value
            alpha, kappa = ti_ind.current_value
            last_indicator_update = now

            if current_quotes:
                log.info(
                    f"mid={mid:.2f}  r={current_quotes[0]['price'] if len(current_quotes) > 0 else 0:.2f}  "
                    f"δ={ti_ind.current_value[0]:.3f}%  "
                    f"bid={current_quotes[0]['price'] if len(current_quotes) > 0 else 0:.2f}  ask={current_quotes[1]['price'] if len(current_quotes) > 1 else 0:.2f}  "
                    f"net_btc={inv.net_btc:.6f}  hedge={inv.hedge_position:.6f}"
                )

        # Sticky kappa: once estimated, never roll back to 0 on a bad tick.
        # A single failed curve_fit (returning kappa≈0) would otherwise drop
        # the model back into warmup even though a good estimate exists.
        if kappa > 1e-10:
            last_valid_kappa = kappa
        effective_kappa = last_valid_kappa  # use last known good value

        # Compute AS quotes
        result = as_model.compute_quotes(
            btc_balance=inv.btc_balance,
            usdt_balance=inv.usdt_balance,
            mid=mid,
            sigma=sigma,
            kappa=effective_kappa,
        )

        if result is None:
            n_samples = len(ti_ind._trade_samples)
            if n_samples < cfg.KAPPA_WINDOW:
                warmup_pct = n_samples / cfg.KAPPA_WINDOW * 100
                log.info(f"Warming up... mid={mid:.2f}  σ={sigma:.4f}  κ samples={n_samples}/{cfg.KAPPA_WINDOW} ({warmup_pct:.1f}%)")
            else:
                log.info(f"Warming up... mid={mid:.2f}  σ={sigma:.4f}  κ buffer full — awaiting first valid curve fit")
            return

        new_quotes = result["quotes"]

        # Refresh orders if: interval elapsed OR prices drifted OR stale orders exist
        stale = any(inv.is_order_stale(o) for o in inv.get_open_orders())
        drift = as_model.should_refresh(current_quotes, new_quotes) if current_quotes else True
        if now - last_refresh > cfg.ORDER_REFRESH_SECS or drift or stale:
            # Fix #11: only place new orders if cancel succeeded (avoids position doubling)
            if await cancel_all_maker_orders(client, inv):
                await place_maker_orders(client, inv, new_quotes)
                current_quotes = new_quotes
                last_refresh = now

        if now - last_db_write > 5.0:
            await db.write_as_state({
                "timestamp":         now,
                "mid":               mid,
                "sigma":             sigma,
                "kappa":             kappa,
                "alpha":             alpha,
                "q":                 result["q"],
                "reservation_price": result["reservation_price"],
                "optimal_spread":    result["optimal_spread"],
                "optimal_spread_pct": result["optimal_spread_pct"],
                "optimal_bid":       result["optimal_bid"],
                "optimal_ask":       result["optimal_ask"],
                "btc_balance":       inv.btc_balance,
                "usdt_balance":      inv.usdt_balance,
                "net_btc":           inv.net_btc,
                "hedge_position":    inv.hedge_position,
            })
            last_db_write = now

    # ── aggTrade callback ─────────────────────────────────────
    async def on_trade(trade: dict):
        ti_ind.register_trade(trade["timestamp"], trade["price"], trade["amount"])
        
        # Local Match Engine: Cross live trades against our open simulated quotes
        trade_price = trade["price"]
        trade_side  = trade["side"]   # 'SELL' means market sold into bids, 'BUY' means market bought from asks
        
        for order in list(inv.get_open_orders()):
            # If trade_side is SELL, it pushes price down. If it drops past our BUY order, it fills us.
            if trade_side == "SELL" and order.side == "BUY" and trade_price <= order.price:
                log.info(f"Mainnet SELL executed at {trade_price:.2f} — crossing our BUY limit of {order.price:.2f}!")
                fill_dict = {
                    "order_id": order.order_id,
                    "client_order_id": order.client_order_id,
                    "side": order.side,
                    "price": order.price,  # we get filled at our limit price
                    "quantity": order.amount,
                    "cumulative_qty": order.amount,
                    "status": "FILLED",
                    "timestamp": trade["timestamp"],
                    "symbol": cfg.SYMBOL
                }
                await on_fill(fill_dict)
                
            # If trade_side is BUY, it pushes price up. If it climbs past our SELL order, it fills us.
            elif trade_side == "BUY" and order.side == "SELL" and trade_price >= order.price:
                log.info(f"Mainnet BUY executed at {trade_price:.2f} — crossing our SELL limit of {order.price:.2f}!")
                fill_dict = {
                    "order_id": order.order_id,
                    "client_order_id": order.client_order_id,
                    "side": order.side,
                    "price": order.price,  # we get filled at our limit price
                    "quantity": order.amount,
                    "cumulative_qty": order.amount,
                    "status": "FILLED",
                    "timestamp": trade["timestamp"],
                    "symbol": cfg.SYMBOL
                }
                await on_fill(fill_dict)

    # ── User stream fill callback ─────────────────────────────
    async def on_fill(fill: dict):
        nonlocal pending_hedge, last_fill_price

        side     = fill["side"]
        price    = fill["price"]
        quantity = fill["quantity"]
        fee_usdt = price * quantity * cfg.MAKER_FEE_RATE

        new_net = inv.on_maker_fill(side, price, quantity, fee_usdt)
        inv.remove_order(fill["order_id"])  # Fix #6: remove filled order from open orders
        fill["fee_usdt"] = fee_usdt
        await db.write_maker_fill(fill)

        # Remember this fill price — it becomes the slippage reference for the hedge
        last_fill_price = price

        log.info(
            f"[FILL] {side} {quantity:.6f} BTC @ {price:.2f}  "
            f"fee={fee_usdt:.4f} USDT  net_btc={float(new_net):.6f}"
        )

        delta = inv.required_hedge_delta()

        if abs(float(delta)) < cfg.HEDGE_THRESHOLD_BTC:
            log.debug(f"Hedge delta {float(delta):.6f} BTC below threshold — skipping.")
            return

        # Cancel any pending hedge timer (new fill may change the picture)
        if pending_hedge and not pending_hedge.done():
            pending_hedge.cancel()
            log.debug("Pending hedge timer cancelled (new fill arrived).")

        # Capture the fill price NOW (before the 5ms sleep, during which it won't change
        # for THIS fill — subsequent fills will update last_fill_price via their own
        # on_fill invocation and will reset the timer, so we snapshot here)
        fill_price_snapshot = last_fill_price

        # Start 5ms paired-fill window
        async def fire_after_wait():
            await asyncio.sleep(cfg.PAIRED_FILL_WAIT_MS / 1000.0)
            delta_now = inv.required_hedge_delta()
            if abs(float(delta_now)) < cfg.HEDGE_THRESHOLD_BTC:
                log.debug("Hedge cancelled — inventory netted out within 5ms window.")
                return
            hedge_side = "BUY" if float(delta_now) > 0 else "SELL"
            amount     = abs(float(delta_now))
            log.info(
                f"[HEDGE] Firing after {cfg.PAIRED_FILL_WAIT_MS}ms: {hedge_side} {amount:.6f} BTC"
                f"  (maker ref price={fill_price_snapshot:.2f})"
            )
            await hedge.simulate(hedge_side, amount, maker_fill_price=fill_price_snapshot)

        pending_hedge = asyncio.create_task(fire_after_wait())

    # ── Run all streams concurrently ──────────────────────────
    log.info("Starting PMM + Pure Paper Hedge system (Mainnet feed)...")
    await asyncio.gather(
        client.subscribe_book_ticker(cfg.SYMBOL, on_book_tick),
        client.subscribe_agg_trade(cfg.SYMBOL, on_trade),
        # subscribe_user_stream is removed because Maker tracking is now local
        hedge.run_funding_accrual_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())
