"""
SQLite schema and async write helpers.

Written by main.py, read by dashboard.py.
The hedge decision loop NEVER reads from this DB — it uses in-memory state only.

Tables:
  maker_fills      — every maker limit order fill
  hedge_fills      — every simulated hedge fill (with fees + funding rate)
  funding_payments — periodic funding accrual on open hedge position
  as_state         — AS model state snapshot every tick
"""

from __future__ import annotations

import asyncio
import logging
import os

import aiosqlite

log = logging.getLogger(__name__)

DB_PATH = os.path.join(os.path.dirname(__file__), "data", "trades.db")

# ─────────────────────────────────────────────────────────────
# Schema
# ─────────────────────────────────────────────────────────────

_CREATE_TABLES = """
CREATE TABLE IF NOT EXISTS maker_fills (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   REAL    NOT NULL,
    side        TEXT    NOT NULL,       -- 'BUY' or 'SELL'
    price       REAL    NOT NULL,
    amount      REAL    NOT NULL,
    fee_usdt    REAL    NOT NULL DEFAULT 0.0,
    order_id    TEXT,
    notional    REAL    NOT NULL
);

CREATE TABLE IF NOT EXISTS hedge_fills (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp        REAL    NOT NULL,
    side             TEXT    NOT NULL,
    amount           REAL    NOT NULL,
    fill_price       REAL    NOT NULL,   -- actual taker fill (bid or ask crossed)
    mark_price       REAL    NOT NULL,   -- Binance mark price at hedge time
    maker_fill_price REAL    NOT NULL DEFAULT 0.0,  -- price at which our maker order filled
    slippage_usdt    REAL    NOT NULL DEFAULT 0.0,  -- |fill_price - maker_fill_price| * amount
    taker_fee        REAL    NOT NULL,
    notional         REAL    NOT NULL,
    funding_rate     REAL    NOT NULL DEFAULT 0.0,
    status           TEXT    NOT NULL DEFAULT 'FILLED'
);

CREATE TABLE IF NOT EXISTS funding_payments (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp     REAL    NOT NULL,
    amount_usdt   REAL    NOT NULL,      -- positive = received, negative = paid
    position_size REAL    NOT NULL,
    mark_price    REAL    NOT NULL,
    rate          REAL    NOT NULL
);

CREATE TABLE IF NOT EXISTS as_state (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp         REAL    NOT NULL,
    mid               REAL    NOT NULL,
    sigma             REAL    NOT NULL,
    kappa             REAL    NOT NULL,
    alpha             REAL    NOT NULL,
    q                 REAL    NOT NULL,
    reservation_price REAL    NOT NULL,
    optimal_spread    REAL    NOT NULL,
    optimal_spread_pct REAL   NOT NULL,
    optimal_bid       REAL    NOT NULL,
    optimal_ask       REAL    NOT NULL,
    btc_balance       REAL    NOT NULL,
    usdt_balance      REAL    NOT NULL,
    net_btc           REAL    NOT NULL,
    hedge_position    REAL    NOT NULL
);
"""


# ─────────────────────────────────────────────────────────────
# DB class
# ─────────────────────────────────────────────────────────────

class Database:
    def __init__(self, path: str = DB_PATH):
        self._path = path
        self._conn: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    async def init(self):
        os.makedirs(os.path.dirname(self._path), exist_ok=True)
        self._conn = await aiosqlite.connect(self._path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.executescript(_CREATE_TABLES)
        await self._conn.commit()
        log.info(f"Database ready: {self._path}")

    async def close(self):
        if self._conn:
            await self._conn.close()

    # ─────────────────────────────────────────────────────────
    # Write helpers (called by main.py)
    # ─────────────────────────────────────────────────────────

    async def write_maker_fill(self, fill: dict):
        async with self._lock:
            await self._conn.execute(
                """INSERT INTO maker_fills
                   (timestamp, side, price, amount, fee_usdt, order_id, notional)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    fill["timestamp"],
                    fill["side"],
                    fill["price"],
                    fill["quantity"],
                    fill.get("fee_usdt", 0.0),
                    str(fill.get("order_id", "")),
                    fill["price"] * fill["quantity"],
                ),
            )
            await self._conn.commit()

    async def write_hedge_fill(self, hedge: dict):
        async with self._lock:
            await self._conn.execute(
                """INSERT INTO hedge_fills
                   (timestamp, side, amount, fill_price, mark_price,
                    maker_fill_price, slippage_usdt,
                    taker_fee, notional, funding_rate, status)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    hedge["timestamp"],
                    hedge["side"],
                    hedge["amount"],
                    hedge["fill_price"],
                    hedge["mark_price"],
                    hedge.get("maker_fill_price", 0.0),
                    hedge.get("slippage_usdt", 0.0),
                    hedge["taker_fee"],
                    hedge["notional"],
                    hedge.get("funding_rate", 0.0),
                    hedge.get("status", "FILLED"),
                ),
            )
            await self._conn.commit()

    async def write_funding_payment(self, payment: dict):
        async with self._lock:
            await self._conn.execute(
                """INSERT INTO funding_payments
                   (timestamp, amount_usdt, position_size, mark_price, rate)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    payment["timestamp"],
                    payment["amount_usdt"],
                    payment["position_size"],
                    payment["mark_price"],
                    payment["rate"],
                ),
            )
            await self._conn.commit()

    async def write_as_state(self, state: dict):
        async with self._lock:
            await self._conn.execute(
                """INSERT INTO as_state
                   (timestamp, mid, sigma, kappa, alpha, q,
                    reservation_price, optimal_spread, optimal_spread_pct,
                    optimal_bid, optimal_ask,
                    btc_balance, usdt_balance, net_btc, hedge_position)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    state["timestamp"],
                    state["mid"],
                    state["sigma"],
                    state["kappa"],
                    state["alpha"],
                    state["q"],
                    state["reservation_price"],
                    state["optimal_spread"],
                    state["optimal_spread_pct"],
                    state["optimal_bid"],
                    state["optimal_ask"],
                    state["btc_balance"],
                    state["usdt_balance"],
                    state["net_btc"],
                    state["hedge_position"],
                ),
            )
            await self._conn.commit()

    # ─────────────────────────────────────────────────────────
    # Read helpers (called by dashboard.py — synchronous)
    # ─────────────────────────────────────────────────────────

    @staticmethod
    def read_sync(query: str, params: tuple = (), db_path: str = DB_PATH):
        """Synchronous read for Streamlit dashboard."""
        import sqlite3
        import pandas as pd
        if not os.path.exists(db_path):
            return pd.DataFrame()
        con = sqlite3.connect(db_path)
        try:
            df = pd.read_sql_query(query, con, params=params)
        except Exception:
            df = pd.DataFrame()
        finally:
            con.close()
        return df
