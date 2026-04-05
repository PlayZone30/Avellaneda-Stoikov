"""
Streamlit dashboard for the standalone PMM + paper hedge system.

Run:
    streamlit run dashboard.py

Reads data/trades.db (written by main.py). Auto-refreshes every 5 seconds.

Tabs:
  1. Live Order Book     — bid/ask levels with our quotes highlighted
  2. P&L                 — realized maker spread + hedge P&L + funding
  3. AS Model State      — σ, κ, q, reservation price, spread % over time
  4. Hedge Log           — per-trade hedge activity
"""

from __future__ import annotations

import time
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from db import Database

# ─────────────────────────────────────────────────────────────
# Page config
# ─────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="PMM Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

DB_PATH = "data/trades.db"
REFRESH_SECS = 5


# ─────────────────────────────────────────────────────────────
# Data loaders (cached with TTL for auto-refresh)
# ─────────────────────────────────────────────────────────────

@st.cache_data(ttl=REFRESH_SECS)
def load_maker_fills() -> pd.DataFrame:
    df = Database.read_sync("SELECT * FROM maker_fills ORDER BY timestamp ASC", db_path=DB_PATH)
    if df.empty:
        return df
    df["dt"] = pd.to_datetime(df["timestamp"], unit="s")
    return df


@st.cache_data(ttl=REFRESH_SECS)
def load_hedge_fills() -> pd.DataFrame:
    df = Database.read_sync("SELECT * FROM hedge_fills ORDER BY timestamp ASC", db_path=DB_PATH)
    if df.empty:
        return df
    df["dt"] = pd.to_datetime(df["timestamp"], unit="s")
    return df


@st.cache_data(ttl=REFRESH_SECS)
def load_funding_payments() -> pd.DataFrame:
    df = Database.read_sync("SELECT * FROM funding_payments ORDER BY timestamp ASC", db_path=DB_PATH)
    if df.empty:
        return df
    df["dt"] = pd.to_datetime(df["timestamp"], unit="s")
    return df


@st.cache_data(ttl=REFRESH_SECS)
def load_as_state() -> pd.DataFrame:
    df = Database.read_sync(
        "SELECT * FROM as_state ORDER BY timestamp DESC LIMIT 500",
        db_path=DB_PATH,
    )
    if df.empty:
        return df
    df = df.sort_values("timestamp")
    df["dt"] = pd.to_datetime(df["timestamp"], unit="s")
    return df


# ─────────────────────────────────────────────────────────────
# P&L helpers
# ─────────────────────────────────────────────────────────────

def compute_realized_pnl(fills: pd.DataFrame) -> float:
    """FIFO matching of BUY and SELL fills → realized spread P&L."""
    if fills.empty:
        return 0.0
    buys  = list(fills[fills["side"] == "BUY"][["price","amount"]].itertuples(index=False))
    sells = list(fills[fills["side"] == "SELL"][["price","amount"]].itertuples(index=False))
    buy_q: list[list] = [[p, a] for p, a in buys]   # [price, remaining_amount]
    pnl = 0.0
    for sell_price, sell_amount in sells:
        remaining = sell_amount
        while remaining > 1e-9 and buy_q:
            buy_price, buy_amount = buy_q[0]
            matched = min(remaining, buy_amount)
            pnl += (sell_price - buy_price) * matched
            remaining -= matched
            buy_q[0][1] -= matched
            if buy_q[0][1] < 1e-9:
                buy_q.pop(0)
    return pnl


def compute_hedge_pnl(hedges: pd.DataFrame) -> float:
    """Simple hedge P&L: (entry price − current mark price) × position."""
    if hedges.empty:
        return 0.0
    pnl = 0.0
    for _, row in hedges.iterrows():
        if row["side"] == "SELL":
            # Shorted at fill_price; mark_price at time of record ≈ fill_price ± slippage
            pnl -= row["taker_fee"]
        else:
            pnl -= row["taker_fee"]
    return pnl  # fee drag only; unrealized component tracked separately


# ─────────────────────────────────────────────────────────────
# Sidebar
# ─────────────────────────────────────────────────────────────

with st.sidebar:
    st.title("PMM System")
    st.caption(f"Auto-refresh every {REFRESH_SECS}s")

    import os
    db_ok = os.path.exists(DB_PATH)
    st.markdown(f"**DB:** {'✅ Connected' if db_ok else '❌ Not found (run main.py first)'}")

    as_df = load_as_state()
    if not as_df.empty:
        latest = as_df.iloc[-1]
        st.markdown("---")
        st.markdown("### Inventory")
        st.metric("BTC Balance",    f"{latest['btc_balance']:.6f} BTC")
        st.metric("USDT Balance",   f"{latest['usdt_balance']:.2f} USDT")
        st.metric("Net BTC (maker)", f"{latest['net_btc']:.6f} BTC")
        st.metric("Hedge Position", f"{latest['hedge_position']:.6f} BTC")
        net_delta = latest["net_btc"] + latest["hedge_position"]
        st.metric("Net Delta",      f"{net_delta:.6f} BTC",
                  delta_color="off" if abs(net_delta) < 0.0001 else "normal")
        st.markdown("---")
        st.markdown("### AS Model")
        st.metric("σ (volatility)",   f"{latest['sigma']:.4f}")
        st.metric("κ (depth factor)", f"{latest['kappa']:.4f}")
        st.metric("q (inv. skew)",    f"{latest['q']:.4f}")
        st.metric("Spread %",         f"{latest['optimal_spread_pct']:.3f}%")
    else:
        st.info("Waiting for main.py to start...")

    # Auto-rerun
    st.markdown("---")
    if st.button("Refresh Now"):
        st.cache_data.clear()
        st.rerun()

# ─────────────────────────────────────────────────────────────
# Tabs
# ─────────────────────────────────────────────────────────────

tab1, tab2, tab3, tab4 = st.tabs(["📖 Order Book", "💰 P&L", "📈 AS Model", "🛡 Hedge Log"])

# ─────────────────────────────────────────────────────────────
# Tab 1: Order Book
# ─────────────────────────────────────────────────────────────
with tab1:
    st.subheader("Live Order Book + Our Quotes")

    as_df = load_as_state()
    if as_df.empty:
        st.info("Waiting for AS model data...")
    else:
        latest = as_df.iloc[-1]
        mid    = latest["mid"]
        bid1   = latest["optimal_bid"]
        ask1   = latest["optimal_ask"]
        spread = latest["optimal_spread"]
        import config as cfg

        import numpy as np
        # Build all our quote levels
        level_step = spread / 2 * cfg.LEVEL_DISTANCE_PCT / 100
        our_bids = [bid1 - i * level_step for i in range(cfg.ORDER_LEVELS)]
        our_asks = [ask1 + i * level_step for i in range(cfg.ORDER_LEVELS)]

        # Unified order book rows: asks (high→low) then bids (high→low)
        rows = []
        for i, p in enumerate(sorted(our_asks, reverse=True)):
            rows.append({"price": p, "side": "ASK", "level": i, "our_quote": True})
        for i, p in enumerate(our_bids):
            rows.append({"price": p, "side": "BID", "level": i, "our_quote": True})

        prices    = [f"{r['price']:.2f}" for r in rows]
        amounts   = [f"{cfg.ORDER_AMOUNT:.4f} BTC" for r in rows]
        distances = [f"{abs(r['price'] - mid) / mid * 100:.3f}%" for r in rows]
        labels    = [f"{'★ ASK' if r['side']=='ASK' else '★ BID'} L{r['level']}" for r in rows]

        fill_colors = [
            "#3d1010" if r["side"] == "ASK" else "#0d2b0d"
            for r in rows
        ]
        font_colors = [
            "#ff6666" if r["side"] == "ASK" else "#66ff88"
            for r in rows
        ]

        fig = go.Figure(go.Table(
            columnwidth=[140, 100, 100, 200],
            header=dict(
                values=["<b>Price (USDT)</b>", "<b>Amount</b>", "<b>Dist from Mid</b>", "<b>Side / Level</b>"],
                fill_color="#1a1a1a",
                font=dict(color="white", size=13),
                align="center",
                line_color="#333",
                height=32,
            ),
            cells=dict(
                values=[prices, amounts, distances, labels],
                fill_color=[fill_colors],
                font=dict(color=[font_colors], size=12),
                align="center",
                line_color="#222",
                height=28,
            ),
        ))
        fig.update_layout(
            margin=dict(l=0, r=0, t=8, b=0),
            paper_bgcolor="#0e1117",
            height=min(60 + len(rows) * 30, 600),
        )
        st.plotly_chart(fig, use_container_width=True)

        col1, col2, col3 = st.columns(3)
        col1.metric("Mid Price",  f"${mid:,.2f}")
        col2.metric("Optimal Bid", f"${bid1:,.2f}")
        col3.metric("Optimal Ask", f"${ask1:,.2f}")

# ─────────────────────────────────────────────────────────────
# Tab 2: P&L
# ─────────────────────────────────────────────────────────────
with tab2:
    st.subheader("P&L Summary")

    maker_df  = load_maker_fills()
    hedge_df  = load_hedge_fills()
    fund_df   = load_funding_payments()

    realized_pnl  = compute_realized_pnl(maker_df) if not maker_df.empty else 0.0
    maker_fees    = maker_df["fee_usdt"].sum() if not maker_df.empty else 0.0
    hedge_fees    = hedge_df["taker_fee"].sum() if not hedge_df.empty else 0.0
    hedge_slippage = (
        hedge_df["slippage_usdt"].sum()
        if not hedge_df.empty and "slippage_usdt" in hedge_df.columns
        else 0.0
    )
    funding_pnl   = fund_df["amount_usdt"].sum() if not fund_df.empty else 0.0
    net_pnl       = realized_pnl - maker_fees - hedge_fees - hedge_slippage + funding_pnl

    col1, col2, col3, col4, col5, col6 = st.columns(6)
    col1.metric("Realized Spread P&L", f"${realized_pnl:+.4f}")
    col2.metric("Maker Fees Paid",     f"${-maker_fees:.4f}")
    col3.metric("Hedge Fees Paid",     f"${-hedge_fees:.4f}")
    col4.metric("Hedge Slippage",      f"${-hedge_slippage:.4f}")
    col5.metric("Funding P&L",         f"${funding_pnl:+.4f}")
    col6.metric("Net P&L",             f"${net_pnl:+.4f}")

    if not maker_df.empty:
        st.subheader("Maker Fill History")
        display = maker_df[["dt","side","price","amount","fee_usdt","notional"]].copy()
        display.columns = ["Time", "Side", "Price", "Amount (BTC)", "Fee (USDT)", "Notional (USDT)"]
        display["Price"] = display["Price"].map("${:,.2f}".format)
        display["Notional (USDT)"] = display["Notional (USDT)"].map("${:,.2f}".format)
        st.dataframe(display.sort_values("Time", ascending=False), use_container_width=True, height=300)

    if not hedge_df.empty:
        st.subheader("Hedge Fill History")
        display = hedge_df[["dt","side","amount","fill_price","taker_fee","funding_rate"]].copy()
        display.columns = ["Time", "Side", "Amount (BTC)", "Fill Price", "Taker Fee (USDT)", "Funding Rate"]
        display["Fill Price"] = display["Fill Price"].map("${:,.2f}".format)
        st.dataframe(display.sort_values("Time", ascending=False), use_container_width=True, height=300)

# ─────────────────────────────────────────────────────────────
# Tab 3: AS Model State
# ─────────────────────────────────────────────────────────────
with tab3:
    st.subheader("Avellaneda-Stoikov Model State")

    as_df = load_as_state()
    if as_df.empty:
        st.info("No AS state yet — waiting for warmup to complete.")
    else:
        col1, col2 = st.columns(2)

        with col1:
            # Spread % over time
            fig_spread = go.Figure()
            fig_spread.add_trace(go.Scatter(
                x=as_df["dt"], y=as_df["optimal_spread_pct"],
                mode="lines", name="Spread %",
                line=dict(color="#00bfff", width=1.5),
            ))
            fig_spread.update_layout(
                title="Optimal Spread (%)", height=250,
                xaxis_title="Time", yaxis_title="%",
                paper_bgcolor="#0e1117", plot_bgcolor="#0e1117",
                font=dict(color="white"), margin=dict(l=40, r=10, t=30, b=30),
            )
            st.plotly_chart(fig_spread, use_container_width=True)

            # Volatility σ
            fig_vol = go.Figure()
            fig_vol.add_trace(go.Scatter(
                x=as_df["dt"], y=as_df["sigma"],
                mode="lines", name="σ",
                line=dict(color="#ffaa00", width=1.5),
            ))
            fig_vol.update_layout(
                title="Volatility (σ)", height=250,
                paper_bgcolor="#0e1117", plot_bgcolor="#0e1117",
                font=dict(color="white"), margin=dict(l=40, r=10, t=30, b=30),
            )
            st.plotly_chart(fig_vol, use_container_width=True)

        with col2:
            # Reservation price vs mid
            fig_rp = go.Figure()
            fig_rp.add_trace(go.Scatter(
                x=as_df["dt"], y=as_df["mid"],
                mode="lines", name="Mid Price",
                line=dict(color="#888888", width=1, dash="dot"),
            ))
            fig_rp.add_trace(go.Scatter(
                x=as_df["dt"], y=as_df["reservation_price"],
                mode="lines", name="Reservation Price",
                line=dict(color="#ffffff", width=1.5),
            ))
            fig_rp.update_layout(
                title="Mid vs Reservation Price", height=250,
                paper_bgcolor="#0e1117", plot_bgcolor="#0e1117",
                font=dict(color="white"), margin=dict(l=40, r=10, t=30, b=30),
            )
            st.plotly_chart(fig_rp, use_container_width=True)

            # Inventory skew q
            fig_q = go.Figure()
            fig_q.add_trace(go.Scatter(
                x=as_df["dt"], y=as_df["q"],
                mode="lines", name="q (inventory skew)",
                line=dict(color="#ff66cc", width=1.5),
            ))
            fig_q.add_hline(y=0, line_color="#666666", line_dash="dash")
            fig_q.update_layout(
                title="Inventory Skew (q)", height=250,
                paper_bgcolor="#0e1117", plot_bgcolor="#0e1117",
                font=dict(color="white"), margin=dict(l=40, r=10, t=30, b=30),
            )
            st.plotly_chart(fig_q, use_container_width=True)

        st.subheader("κ (Trading Intensity Depth Factor)")
        fig_k = go.Figure()
        fig_k.add_trace(go.Scatter(
            x=as_df["dt"], y=as_df["kappa"],
            mode="lines", name="κ",
            line=dict(color="#66ffcc", width=1.5),
        ))
        fig_k.update_layout(
            height=200,
            paper_bgcolor="#0e1117", plot_bgcolor="#0e1117",
            font=dict(color="white"), margin=dict(l=40, r=10, t=10, b=30),
        )
        st.plotly_chart(fig_k, use_container_width=True)

# ─────────────────────────────────────────────────────────────
# Tab 4: Hedge Log
# ─────────────────────────────────────────────────────────────
with tab4:
    st.subheader("Paper Hedge Activity")

    hedge_df = load_hedge_fills()
    fund_df  = load_funding_payments()
    as_df    = load_as_state()

    if not as_df.empty:
        latest = as_df.iloc[-1]
        col1, col2, col3 = st.columns(3)
        col1.metric("Net BTC (maker)",  f"{latest['net_btc']:.6f} BTC")
        col2.metric("Hedge Position",   f"{latest['hedge_position']:.6f} BTC")
        net = latest["net_btc"] + latest["hedge_position"]
        col3.metric("Net Delta",        f"{net:.6f} BTC",
                    help="~0 = fully hedged")

    if not hedge_df.empty:
        st.markdown("#### Hedge Fills")
        # Include maker_fill_price and slippage_usdt if columns exist (added after schema update)
        available_cols = hedge_df.columns.tolist()
        base_cols  = ["dt","side","amount","fill_price","mark_price","taker_fee","funding_rate","status"]
        extra_cols = [c for c in ["maker_fill_price", "slippage_usdt"] if c in available_cols]
        display_cols = ["dt","side","amount"] + extra_cols + ["fill_price","mark_price","taker_fee","funding_rate","status"]
        display_cols = [c for c in display_cols if c in available_cols]

        display = hedge_df[display_cols].copy()
        col_labels = {
            "dt":               "Time",
            "side":             "Side",
            "amount":           "Amount (BTC)",
            "maker_fill_price": "Maker Fill $",
            "slippage_usdt":    "Slippage (USDT)",
            "fill_price":       "Hedge Fill $",
            "mark_price":       "Mark Price",
            "taker_fee":        "Taker Fee (USDT)",
            "funding_rate":     "Funding Rate",
            "status":           "Status",
        }
        display.columns = [col_labels.get(c, c) for c in display_cols]

        # Format price columns
        for price_col in ["Maker Fill $", "Hedge Fill $", "Mark Price"]:
            if price_col in display.columns:
                display[price_col] = display[price_col].map("${:,.2f}".format)
        if "Funding Rate" in display.columns:
            display["Funding Rate"] = display["Funding Rate"].map("{:.6f}".format)
        if "Slippage (USDT)" in display.columns:
            display["Slippage (USDT)"] = display["Slippage (USDT)"].map("${:.4f}".format)

        st.dataframe(display.sort_values("Time", ascending=False), use_container_width=True, height=350)

        # Cumulative hedge P&L chart (fees only — no unrealized)
        hedge_df["cumulative_fees"] = -(hedge_df["taker_fee"].cumsum())
        fig_hpnl = go.Figure()
        fig_hpnl.add_trace(go.Scatter(
            x=hedge_df["dt"], y=hedge_df["cumulative_fees"],
            mode="lines+markers", name="Cumulative Hedge Fee Drag",
            line=dict(color="#ff4444", width=1.5),
        ))
        fig_hpnl.update_layout(
            title="Cumulative Hedge Fee Cost (USDT)",
            height=200,
            paper_bgcolor="#0e1117", plot_bgcolor="#0e1117",
            font=dict(color="white"), margin=dict(l=40, r=10, t=30, b=30),
        )
        st.plotly_chart(fig_hpnl, use_container_width=True)
    else:
        st.info("No hedge fills yet. Waiting for inventory to cross HEDGE_THRESHOLD_BTC.")

    if not fund_df.empty:
        st.markdown("#### Funding Accrual")
        fund_df["cumulative"] = fund_df["amount_usdt"].cumsum()
        fig_f = go.Figure()
        fig_f.add_trace(go.Scatter(
            x=fund_df["dt"], y=fund_df["cumulative"],
            mode="lines", name="Cumulative Funding P&L",
            line=dict(color="#66ffaa", width=1.5),
        ))
        fig_f.add_hline(y=0, line_color="#666666", line_dash="dash")
        fig_f.update_layout(
            title="Cumulative Funding P&L (USDT)",
            height=200,
            paper_bgcolor="#0e1117", plot_bgcolor="#0e1117",
            font=dict(color="white"), margin=dict(l=40, r=10, t=30, b=30),
        )
        st.plotly_chart(fig_f, use_container_width=True)


# Auto-rerun every REFRESH_SECS
time.sleep(REFRESH_SECS)
st.rerun()
