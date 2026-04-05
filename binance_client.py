"""
Binance Perpetual Testnet REST + WebSocket client.

REST base:  https://testnet.binancefuture.com/fapi/
WS base:    wss://stream.binancefuture.com

Auth pattern from binance_perpetual_auth.py:
  - Add timestamp (ms) to params
  - urlencode all params → HMAC-SHA256 with secret → append signature
  - Header: X-MBX-APIKEY
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from typing import Any, Callable, Dict, Optional
from urllib.parse import urlencode

import aiohttp

import config as cfg

log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
# Constants
# ─────────────────────────────────────────────────────────────
REST_BASE = cfg.TESTNET_REST          # e.g. https://testnet.binancefuture.com/fapi
WS_BASE   = cfg.TESTNET_WS           # e.g. wss://stream.binancefuture.com
LISTEN_KEY_REFRESH_SECS = 1800       # refresh every 30 min


class BinanceClient:
    def __init__(self, api_key: str, api_secret: str):
        self._api_key    = api_key
        self._api_secret = api_secret
        self._secret_bytes = api_secret.encode("utf-8")
        self._session: Optional[aiohttp.ClientSession] = None
        self._listen_key: Optional[str] = None

    # ─────────────────────────────────────────────────────────
    # Session management
    # ─────────────────────────────────────────────────────────

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers={"X-MBX-APIKEY": self._api_key}
            )
        return self._session

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    # ─────────────────────────────────────────────────────────
    # Signing (from binance_perpetual_auth.py)
    # ─────────────────────────────────────────────────────────

    def _sign(self, params: dict) -> dict:
        params["timestamp"] = int(time.time() * 1000)
        query = urlencode(params)
        sig = hmac.new(self._secret_bytes, query.encode("utf-8"), hashlib.sha256).hexdigest()
        params["signature"] = sig
        return params

    # ─────────────────────────────────────────────────────────
    # REST helpers
    # ─────────────────────────────────────────────────────────

    async def _get(self, path: str, params: dict = None, signed: bool = False) -> Any:
        params = params or {}
        if signed:
            params = self._sign(params)
        session = await self._get_session()
        url = f"{REST_BASE}/{path}"
        async with session.get(url, params=params) as resp:
            data = await resp.json()
            if isinstance(data, dict) and "code" in data and data["code"] < 0:
                raise RuntimeError(f"Binance REST GET error {path}: {data}")
            return data

    async def _post(self, path: str, params: dict = None) -> Any:
        params = self._sign(params or {})
        session = await self._get_session()
        url = f"{REST_BASE}/{path}"
        async with session.post(url, params=params) as resp:
            data = await resp.json()
            if isinstance(data, dict) and "code" in data and data["code"] < 0:
                raise RuntimeError(f"Binance REST POST error {path}: {data}")
            return data

    async def _delete(self, path: str, params: dict = None) -> Any:
        params = self._sign(params or {})
        session = await self._get_session()
        url = f"{REST_BASE}/{path}"
        async with session.delete(url, params=params) as resp:
            data = await resp.json()
            # -2011 = unknown order (already filled/cancelled) — not an error
            if isinstance(data, dict) and "code" in data and data["code"] < 0 and data["code"] != -2011:
                raise RuntimeError(f"Binance REST DELETE error {path}: {data}")
            return data

    async def _put(self, path: str, params: dict = None) -> Any:
        params = self._sign(params or {})
        session = await self._get_session()
        url = f"{REST_BASE}/{path}"
        async with session.put(url, params=params) as resp:
            data = await resp.json()
            # Fix #8: raise on error codes (e.g. expired listen key)
            if isinstance(data, dict) and "code" in data and data["code"] < 0:
                raise RuntimeError(f"Binance REST PUT error {path}: {data}")
            return data

    # ─────────────────────────────────────────────────────────
    # Market data (public)
    # ─────────────────────────────────────────────────────────

    async def get_orderbook(self, symbol: str = cfg.SYMBOL, limit: int = 5) -> dict:
        """Returns {bid: float, ask: float, bids: [...], asks: [...]}"""
        data = await self._get("v1/depth", {"symbol": symbol, "limit": limit})
        best_bid = float(data["bids"][0][0])
        best_ask = float(data["asks"][0][0])
        return {
            "bid": best_bid,
            "ask": best_ask,
            "mid": (best_bid + best_ask) / 2,
            "bids": [[float(p), float(q)] for p, q in data["bids"]],
            "asks": [[float(p), float(q)] for p, q in data["asks"]],
        }

    async def get_mark_price(self, symbol: str = cfg.SYMBOL) -> float:
        data = await self._get("v1/premiumIndex", {"symbol": symbol})
        return float(data["markPrice"])

    async def get_funding_rate(self, symbol: str = cfg.SYMBOL) -> float:
        """Returns the current funding rate (e.g. 0.0001 = 0.01%)."""
        data = await self._get("v1/premiumIndex", {"symbol": symbol})
        return float(data["lastFundingRate"])

    # ─────────────────────────────────────────────────────────
    # Account (private)
    # ─────────────────────────────────────────────────────────

    async def get_balance(self) -> Dict[str, float]:
        """Returns dict of asset → wallet balance."""
        data = await self._get("v2/account", signed=True)
        return {a["asset"]: float(a["walletBalance"]) for a in data.get("assets", [])}

    async def get_position(self, symbol: str = cfg.SYMBOL) -> dict:
        """
        Returns {size: float, side: 'LONG'|'SHORT'|'NONE', entry_price: float}.
        Positive size = long, negative size = short (our convention).
        """
        data = await self._get("v2/positionRisk", {"symbol": symbol}, signed=True)
        for pos in data:
            if pos["symbol"] == symbol:
                amt = float(pos["positionAmt"])
                if amt > 0:
                    side = "LONG"
                elif amt < 0:
                    side = "SHORT"
                else:
                    side = "NONE"
                return {
                    "size":        amt,
                    "side":        side,
                    "entry_price": float(pos["entryPrice"]),
                    "unrealized_pnl": float(pos["unRealizedProfit"]),
                }
        return {"size": 0.0, "side": "NONE", "entry_price": 0.0, "unrealized_pnl": 0.0}

    # ─────────────────────────────────────────────────────────
    # Order management (private)
    # ─────────────────────────────────────────────────────────

    async def place_maker_order(
        self,
        side: str,          # "BUY" or "SELL"
        price: float,
        quantity: float,
        symbol: str = cfg.SYMBOL,
        client_order_id: Optional[str] = None,
    ) -> dict:
        """
        Place a GTX (post-only) limit order. If it would immediately take
        liquidity, Binance cancels it instead of filling at market.
        Falls back to GTC if testnet doesn't support GTX.
        """
        params: dict = {
            "symbol":   symbol,
            "side":     side,
            "type":     "LIMIT",
            "price":    f"{price:.2f}",
            "quantity": f"{quantity:.6f}",
            "timeInForce": "GTX",
        }
        if client_order_id:
            params["newClientOrderId"] = client_order_id[:32]
        try:
            return await self._post("v1/order", params)
        except RuntimeError as e:
            if "-4129" in str(e) or "GTX" in str(e):
                # Testnet may not support GTX — fall back to GTC
                params["timeInForce"] = "GTC"
                return await self._post("v1/order", params)
            raise

    async def cancel_order(
        self, order_id: int, symbol: str = cfg.SYMBOL
    ) -> dict:
        return await self._delete("v1/order", {"symbol": symbol, "orderId": order_id})

    async def cancel_all_orders(self, symbol: str = cfg.SYMBOL) -> dict:
        return await self._delete("v1/allOpenOrders", {"symbol": symbol})

    async def get_open_orders(self, symbol: str = cfg.SYMBOL) -> list:
        return await self._get("v1/openOrders", {"symbol": symbol}, signed=True)

    # ─────────────────────────────────────────────────────────
    # Account setup
    # ─────────────────────────────────────────────────────────

    async def set_leverage(self, leverage: int = 5, symbol: str = cfg.SYMBOL):
        """
        Set leverage. Falls back to higher values if the requested leverage is too low
        for the available margin balance (Binance error -2028).
        """
        for lev in [leverage, 2, 3, 5, 10, 20]:
            try:
                result = await self._post("v1/leverage", {"symbol": symbol, "leverage": lev})
                log.info(f"Leverage set to {lev}x for {symbol}")
                return result
            except RuntimeError as e:
                if "-2028" in str(e):
                    log.warning(f"Leverage {lev}x rejected (insufficient margin) — trying higher...")
                    continue
                raise
        log.warning(f"Could not set leverage for {symbol} — using exchange default.")

    async def set_position_mode_oneway(self):
        """Set ONEWAY position mode (dualSidePosition=false)."""
        try:
            return await self._post("v1/positionSide/dual", {"dualSidePosition": "false"})
        except RuntimeError as e:
            # -4059 = already in ONEWAY mode — not an error
            if "-4059" in str(e):
                return
            raise

    # ─────────────────────────────────────────────────────────
    # Listen key management (for private user stream)
    # ─────────────────────────────────────────────────────────

    async def get_listen_key(self) -> str:
        data = await self._post("v1/listenKey", {})
        self._listen_key = data["listenKey"]
        return self._listen_key

    async def keepalive_listen_key(self) -> None:
        if self._listen_key:
            await self._put("v1/listenKey", {"listenKey": self._listen_key})

    # ─────────────────────────────────────────────────────────
    # WebSocket subscriptions
    # ─────────────────────────────────────────────────────────

    async def subscribe_book_ticker(
        self,
        symbol: str,
        callback: Callable[[dict], Any],
    ):
        """
        Subscribe to @bookTicker stream.
        Calls callback({bid, ask, mid}) on every update.
        """
        url = f"{cfg.MAINNET_WS}/ws/{symbol.lower()}@bookTicker"
        await self._ws_loop(url, self._handle_book_ticker, callback)

    async def _handle_book_ticker(self, raw: dict, callback: Callable):
        bid = float(raw["b"])
        ask = float(raw["a"])
        await callback({"bid": bid, "ask": ask, "mid": (bid + ask) / 2.0})

    async def subscribe_agg_trade(
        self,
        symbol: str,
        callback: Callable[[dict], Any],
    ):
        """
        Subscribe to @aggTrade stream.
        Calls callback({timestamp, price, amount}) for each aggregated trade.
        """
        url = f"{cfg.MAINNET_WS}/ws/{symbol.lower()}@aggTrade"
        await self._ws_loop(url, self._handle_agg_trade, callback)

    async def _handle_agg_trade(self, raw: dict, callback: Callable):
        await callback({
            "timestamp": raw["T"] / 1000.0,  # ms → seconds
            "price":     float(raw["p"]),
            "amount":    float(raw["q"]),
            "side":      "SELL" if raw["m"] else "BUY",  # m=True means buyer is maker → trade is a sell
        })

    async def subscribe_user_stream(
        self,
        callback: Callable[[dict], Any],
    ):
        """
        Subscribe to the private user stream (fills, balance updates).
        Calls callback with normalised fill dict on ORDER_TRADE_UPDATE events.
        Handles listen key creation and keep-alive automatically.
        """
        listen_key = await self.get_listen_key()
        url = f"{WS_BASE}/ws/{listen_key}"

        # Background task to keep listen key alive
        async def keepalive_loop():
            while True:
                await asyncio.sleep(LISTEN_KEY_REFRESH_SECS)
                try:
                    await self.keepalive_listen_key()
                    log.debug("Listen key refreshed")
                except Exception as e:
                    log.warning(f"Listen key refresh failed: {e}")

        asyncio.create_task(keepalive_loop())
        await self._ws_loop(url, self._handle_user_event, callback)

    async def _handle_user_event(self, raw: dict, callback: Callable):
        if raw.get("e") != "ORDER_TRADE_UPDATE":
            return
        order = raw["o"]
        if order.get("X") not in ("FILLED", "PARTIALLY_FILLED"):
            return
        await callback({
            "order_id":       order["i"],
            "client_order_id": order.get("c", ""),
            "side":           order["S"],          # "BUY" or "SELL"
            "price":          float(order["L"]),   # last fill price
            "quantity":       float(order["l"]),   # last fill quantity
            "cumulative_qty": float(order["z"]),   # total filled
            "status":         order["X"],
            "timestamp":      raw["T"] / 1000.0,
            "symbol":         order["s"],
        })

    # ─────────────────────────────────────────────────────────
    # Generic WebSocket loop
    # ─────────────────────────────────────────────────────────

    async def _ws_loop(
        self,
        url: str,
        handler: Callable,
        callback: Callable,
        reconnect_delay: float = 5.0,
    ):
        """Connect, parse JSON, call handler(raw, callback). Auto-reconnects."""
        import websockets
        while True:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                    log.info(f"WS connected: {url}")
                    async for raw_msg in ws:
                        try:
                            data = json.loads(raw_msg)
                            await handler(data, callback)
                        except Exception as e:
                            log.error(f"WS handler error ({url}): {e}")
            except Exception as e:
                log.warning(f"WS disconnected ({url}): {e}. Reconnecting in {reconnect_delay}s...")
                await asyncio.sleep(reconnect_delay)
