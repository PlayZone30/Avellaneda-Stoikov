# PMM Standalone — Avellaneda-Stoikov Market Maker with Paper Hedge

A self-contained **Pure Market Making (PMM)** bot built on top of the [Avellaneda-Stoikov (AS) model](https://www.math.nyu.edu/~avellane/HighFrequencyTrading.pdf), connected to the **Binance Perpetual Futures Testnet**. It places maker limit orders, tracks inventory in real-time, and fires a **paper (simulated) hedge** on the perp whenever the net BTC imbalance exceeds a configurable threshold.

---

## Table of Contents

1. [System Architecture](#system-architecture)
2. [File-by-File Reference](#file-by-file-reference)
3. [End-to-End Execution Flow](#end-to-end-execution-flow)
4. [How the AS Model Works](#how-the-as-model-works)
5. [Taker Fee & Slippage — Where They Are Calculated](#taker-fee--slippage--where-they-are-calculated)
6. [Inventory Tracking & Hedge Sizing](#inventory-tracking--hedge-sizing)
7. [Funding Accrual](#funding-accrual)
8. [Database Schema](#database-schema)
9. [Dashboard](#dashboard)
10. [Configuration Reference](#configuration-reference)
11. [Running the System](#running-the-system)

---

## System Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         asyncio Event Loop                          │
│                                                                     │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐  │
│  │  @bookTicker WS  │  │  @aggTrade WS    │  │  User Stream WS  │  │
│  │  (bid/ask/mid)   │  │  (market trades) │  │  (our fills)     │  │
│  └────────┬─────────┘  └────────┬─────────┘  └────────┬─────────┘  │
│           │                     │                     │            │
│           ▼                     ▼                     ▼            │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐  │
│  │ InstantVolatility│  │ TradingIntensity  │  │  on_fill()       │  │
│  │   (σ = RMS diff) │  │ (α, κ from fit)  │  │  fee_usdt calc   │  │
│  └────────┬─────────┘  └────────┬─────────┘  └────────┬─────────┘  │
│           └────────────┬────────┘                     │            │
│                        ▼                              ▼            │
│               ┌──────────────────┐          ┌──────────────────┐   │
│               │   AS Model       │          │   Inventory      │   │
│               │ compute_quotes() │          │  on_maker_fill() │   │
│               └────────┬─────────┘          └────────┬─────────┘   │
│                        │                              │            │
│                        ▼                              ▼            │
│               ┌──────────────────┐          ┌──────────────────┐   │
│               │  BinanceClient   │          │  PaperHedge      │   │
│               │ place/cancel     │          │  simulate()      │   │
│               │ maker orders     │          │  (mark price +   │   │
│               └──────────────────┘          │  slippage + fee) │   │
│                                             └────────┬─────────┘   │
│                                                      │            │
│                                                      ▼            │
│                                             ┌──────────────────┐   │
│                                             │  SQLite DB       │   │
│                                             │ (data/trades.db) │   │
│                                             └──────────────────┘   │
│                                                                     │
│  ┌─────────────────────────────────────────┐                       │
│  │  Funding Accrual Loop (every 60s)        │                       │
│  │  → mark price × funding rate × fraction  │                       │
│  └─────────────────────────────────────────┘                       │
└─────────────────────────────────────────────────────────────────────┘

                  Streamlit Dashboard (separate process)
                         reads data/trades.db
```

---

## File-by-File Reference

| File | Purpose |
|------|---------|
| `main.py` | Entry point. Wires all WebSocket streams, callbacks, and tasks into one `asyncio.gather()`. |
| `config.py` | All tunable parameters (fees, spreads, hedge ratio, symbols, etc.). |
| `as_model.py` | Port of Hummingbot's Avellaneda-Stoikov model — reservation price, optimal spread, multi-level quotes. |
| `binance_client.py` | Async REST + WebSocket client for Binance Perpetual Testnet (HMAC auth, book ticker, aggTrade, user stream). |
| `indicators.py` | `InstantVolatility` (RMS price diff) + `TradingIntensity` (exponential curve-fit for α, κ). |
| `inventory.py` | In-memory thread-safe state: BTC/USDT balances, net_btc imbalance, hedge position, open orders. |
| `paper_hedge.py` | Simulated hedge: fetches real mark price, applies slippage + taker fee, writes to DB. Also runs the funding accrual loop. |
| `ring_buffer.py` | Fixed-size circular NumPy buffer used by `InstantVolatility`. |
| `db.py` | Async SQLite helpers (write) + synchronous read for Streamlit. |
| `dashboard.py` | Streamlit app — 4 tabs: Order Book, P&L, AS Model state, Hedge Log. |
| `.env` | API keys (Binance Testnet). Never commit real production keys. |
| `requirements.txt` | Python dependencies. |

---

## End-to-End Execution Flow

### Phase 0 — Startup (`main.py`)

```
python main.py
  │
  ├─ Load .env (API keys)
  ├─ BinanceClient(api_key, api_secret)
  ├─ Database.init()          → creates data/trades.db + schema
  ├─ Inventory()              → paper balances: 0.01 BTC + 5000 USDT
  ├─ PaperHedge(client, inv, db)
  ├─ InstantVolatility(200)   → σ rolling buffer
  ├─ TradingIntensity(200)    → κ curve-fit buffer
  ├─ set_leverage(5x)         → REST POST /v1/leverage
  ├─ set_position_mode_oneway → REST POST /v1/positionSide/dual
  └─ asyncio.gather(
         subscribe_book_ticker → on_book_tick
         subscribe_agg_trade  → on_trade
         subscribe_user_stream → on_fill
         run_funding_accrual_loop
     )
```

---

### Phase 1 — Market Data Ingestion (WebSocket)

#### Stream 1: `@bookTicker` → `on_book_tick()`

Every time the best bid or ask changes on Binance (`@bookTicker`):

```
Raw WS message: {"b": "84000.10", "a": "84000.50", ...}
  │
  ├─ bid = float(raw["b"]),  ask = float(raw["a"])
  ├─ mid = (bid + ask) / 2.0
  │
  ├─ InstantVolatility.add_price(mid)
  │     → appends mid to RingBuffer[200]
  │     → σ = sqrt( Σ(diff²) / N )        [RMS of tick-to-tick moves]
  │
  ├─ TradingIntensity.calculate(now, mid)
  │     → matches buffered market trades to their quote snapshots
  │     → once 200 samples → curve_fit λ(x) = α·exp(−κ·x)
  │     → returns (alpha, kappa) as current_value
  │
  ├─ as_model.compute_quotes(btc_balance, usdt_balance, mid, sigma, kappa)
  │     → [returns None until σ > 0 AND κ > 0]
  │     → see AS Model section below
  │
  ├─ [if model ready] Check if orders need refresh:
  │     stale = any order older than MAX_ORDER_AGE (1800s)
  │     drift = any quote price moved > ORDER_REFRESH_TOLERANCE_PCT (0.1%)
  │     interval = time since last refresh > ORDER_REFRESH_SECS (30s)
  │     → if any condition true: cancel_all + place_maker_orders
  │
  └─ Write AS state snapshot to DB every 5s
```

#### Stream 2: `@aggTrade` → `on_trade()`

```
Raw WS message: {"T": 1712345678123, "p": "84005.00", "q": "0.012", "m": false}
  │
  └─ TradingIntensity.register_trade(timestamp, price, amount)
       → appends to _current_trades buffer
       → used by calculate() on the next book tick
```

#### Stream 3: User Stream → `on_fill()`

```
Raw WS message: {"e": "ORDER_TRADE_UPDATE", "o": {"X": "FILLED", "S": "BUY", ...}}
  │
  ├─ Normalised fill: {side, price, quantity, order_id, ...}
  │
  ├─ fee_usdt = price × quantity × MAKER_FEE_RATE (0.02%)     ← MAKER FEE CALC
  │
  ├─ Inventory.on_maker_fill(side, price, quantity, fee_usdt)
  │     if BUY:  btc += qty,  usdt -= price×qty + fee
  │     if SELL: btc -= qty,  usdt += price×qty − fee
  │     net_btc += qty (BUY) or -= qty (SELL)
  │
  ├─ db.write_maker_fill(fill)
  │
  ├─ delta = Inventory.required_hedge_delta()
  │     required = -(net_btc × HEDGE_RATIO)      [HEDGE_RATIO = 1.0 = 100%]
  │     delta    = required − current_hedge_position
  │
  ├─ if abs(delta) < HEDGE_THRESHOLD_BTC (0.001): skip hedge
  │
  ├─ Cancel any pending hedge (reset 5ms timer on new fill)
  │
  └─ asyncio.create_task(fire_after_wait(5ms))
       → after 5ms, re-check delta
       → if still above threshold: PaperHedge.simulate(side, amount)
```

---

### Phase 2 — AS Model Computation (`as_model.py`)

Input: `btc_balance`, `usdt_balance`, `mid`, `σ`, `κ`

```
Step 1 — Inventory
  base_value     = btc × mid                    [BTC in USDT terms]
  inventory_usd  = base_value + usdt            [total portfolio in USDT]
  inventory_base = inventory_usd / mid          [total portfolio in BTC]
  q_target       = inventory_base × 0.50        [target: 50% in BTC]
  q              = (btc − q_target) / inventory_base   [normalised skew, ∈ (−1, +1)]

Step 2 — Reservation Price
  T = 1   (infinite timespan — Hummingbot convention)
  r = mid − q × γ × σ × T
    (if long → r < mid, pushing bids down to sell more)
    (if short → r > mid, pushing asks up to buy more)

Step 3 — Optimal Spread
  δ = γ × σ × T  +  (2/γ) × ln(1 + γ/κ)
  δ = max(δ, min_spread)        [min_spread = mid × 0.3% / 100]

Step 4 — Bid/Ask Levels
  optimal_bid = min(r − δ/2,  mid − min_spread/2)
  optimal_ask = max(r + δ/2,  mid + min_spread/2)

  level_step = δ/2 × LEVEL_DISTANCE_PCT/100   [= δ/2 × 0.50 per level]

  For i in 0..ORDER_LEVELS-1 (3 levels):
    bid_i = optimal_bid − i × level_step
    ask_i = optimal_ask + i × level_step
    → place 0.001 BTC at each
```

---

### Phase 3 — Order Placement (`main.py` + `binance_client.py`)

```
cancel_all_maker_orders(client, inv)
  → DELETE /v1/allOpenOrders
  → inv.clear_orders()

for each quote in AS output:
  if inv.is_side_delayed(side):          [filled_order_delay = 10s]
      skip
  client.place_maker_order(side, price, amount)
    → POST /v1/order
    → timeInForce: "GTX"  (post-only — cancels if it would cross)
    → fallback to "GTC" if GTX unsupported on testnet
  inv.add_order(OpenOrder(...))
```

---

### Phase 4 — Paper Hedge (`paper_hedge.py`)

Triggered 5ms after a fill if `abs(net_btc)` > 0.001 BTC:

```
PaperHedge.simulate(side="SELL", amount=0.002)
  │
  ├─ mark_price   = GET /v1/premiumIndex → markPrice    [REAL exchange price]
  ├─ funding_rate = GET /v1/premiumIndex → lastFundingRate
  │
  ├─ SLIPPAGE APPLIED:                                  ← SLIPPAGE CALC
  │     if SELL: fill_price = mark_price × (1 − 0.001)  [= mark × 0.999]
  │     if BUY:  fill_price = mark_price × (1 + 0.001)  [= mark × 1.001]
  │     (0.1% slippage = HEDGE_SLIPPAGE)
  │
  ├─ TAKER FEE APPLIED:                                 ← TAKER FEE CALC
  │     taker_fee = fill_price × amount × 0.0004        [= 0.04%]
  │     notional  = fill_price × amount
  │
  ├─ inv.on_hedge_simulated(side, amount, fill_price)
  │     → hedge_position updated (e.g., SELL → hedge_position -= amount)
  │
  └─ db.write_hedge_fill({timestamp, side, amount, fill_price, mark_price,
                           taker_fee, notional, funding_rate, status})
```

After each hedge, `required_hedge_delta()` returns near-zero because `hedge_position ≈ -net_btc`.

---

### Phase 5 — Funding Accrual (`paper_hedge.py`)

Background loop runs every `FUNDING_ACCRUAL_INTERVAL_SECS` (60s):

```
interval_fraction = 60 / (8 × 3600) = 0.002083...  [fraction of 8h interval]

funding_pnl = −hedge_position × mark_price × funding_rate × interval_fraction

If hedge_position < 0 (short) and funding_rate > 0:
  funding_pnl > 0  → we RECEIVE funding (short earns when longs pay)

If hedge_position < 0 (short) and funding_rate < 0:
  funding_pnl < 0  → we PAY funding

Result written to funding_payments table.
```

---

## How the AS Model Works

The Avellaneda-Stoikov model solves a stochastic control problem to find the optimal quotes for a market maker who:
- Has **inventory risk** (γ is the risk aversion coefficient)
- Observes **price volatility** (σ from InstantVolatility)
- Observes **order arrival intensity** (κ from TradingIntensity)

### Key Insight: Inventory Skew via Reservation Price

When the MM accumulates a long (positive `q`):
- Reservation price `r` shifts **below** mid → bids move down (less aggressive), asks move down (more aggressive to sell)
- This gradually offloads the excess inventory at market rates

When the MM is short (negative `q`):
- Reservation price `r` shifts **above** mid → bids up (aggressive to buy), asks up (less aggressive)

### σ — InstantVolatility

```
σ = sqrt( Σ(price[i] − price[i-1])² / N )
```
- RMS of consecutive mid-price differences over the last 200 ticks
- **Not** standard deviation from mean — pure tick-to-tick noise

### κ — TradingIntensity (Depth Factor)

Market trades are binned by their distance from mid at execution time. An exponential model:

```
λ(x) = α × exp(−κ × x)
```

is fitted to the volume-at-price-level histogram using `scipy.optimize.curve_fit`. κ measures how quickly order arrival falls off with price distance — a high κ means the book "thins out fast" and spread should be wider.

#### Why does the bot stay in "Warmup" forever on Testnet?
If you run this bot on the **Binance Testnet**, you will likely notice the bot logging `"Warming up..."` perpetually and never placing orders. This is **not a code bug**; the model is mathematically functioning exactly as Hummingbot does, correctly refusing to trade invalid market data.

1. **How `κ` decides to trade:** The `curve_fit` solver needs trades at multiple price distances (`x`) from the mid price to draw a valid, downward-sloping decay curve. If it successfully fits a decay shape, it outputs `κ > 0`, completing the `as_model` equation and starting quotes.
2. **Testnet Reality (Degenerate Data):** Binance Testnet has no organic retail flow. Volume is virtually zero, and when algorithmic trades *do* sporadically happen, they almost entirely execute exactly at the narrowest possible spread (`x ≈ 0`). The solver tries to fit a decay curve to a single cluster of points at `distance=0`, resulting in a flat, degenerate horizontal line. A horizontal exponential curve has a mathematical decay of zero, therefore `κ = 0.0`.
3. **The Safety Lock:** Take a look at `as_model.py`: `if sigma == 0.0 or kappa == 0.0: return None`. Because Testnet forces `κ` to `0.0`, the AS model rightly assumes it lacks adequate statistical depth data, skips quote computation, and reverts to "Warmup".
4. **Real Market Reality:** On the actual Binance BTCUSDT futures market, thousands of trades happen every second, chewing into the orderbook depth. The solver easily fits a clean curve to this rich, organic histogram, outputting a healthy `κ > 0` almost immediately. The bot will exit warmup and begin quoting smoothly.

---

## Taker Fee & Slippage — Where They Are Calculated

### 🟢 Maker Fill Fee (`main.py`, `on_fill()`, line 209)

```python
fee_usdt = price * quantity * cfg.MAKER_FEE_RATE   # 0.02% = 0.0002
```

- Charged when our **limit order is filled** by someone else's market order
- Rate: **0.02%** (`MAKER_FEE_RATE = 0.0002`)
- Applied immediately in `Inventory.on_maker_fill()`:
  - BUY fill: `usdt -= price × qty + fee`
  - SELL fill: `usdt += price × qty − fee`

### 🔴 Hedge Taker Fee (`paper_hedge.py`, `simulate()`, line 60)

```python
taker_fee = fill_price * amount * cfg.TAKER_FEE_RATE   # 0.04% = 0.0004
```

- Charged when our **hedge market/taker order crosses the book**
- Rate: **0.04%** (`TAKER_FEE_RATE = 0.0004`)
- Applied after slippage (so fee is on the already-slipped fill price)
- **Note:** This fee is tracked in the DB but **not deducted from paper balances** in memory

### 🟡 Hedge Slippage (`paper_hedge.py`, `simulate()`, lines 55–58)

```python
if side == "SELL":
    fill_price = mark_price * (1.0 - cfg.HEDGE_SLIPPAGE)   # 0.1% worse than mark
else:
    fill_price = mark_price * (1.0 + cfg.HEDGE_SLIPPAGE)   # 0.1% worse than mark
```

- Simulates **market impact**: a sell taker fills below mark, a buy taker fills above mark
- Rate: **0.1%** (`HEDGE_SLIPPAGE = 0.001`)
- Applied to mark price to get `fill_price` before fee calculation

### Fee/Slippage Waterfall on a Hedge

```
Scenario: Hedge SELL 0.01 BTC when mark = $84,000

fill_price = 84,000 × (1 − 0.001) = $83,916           [−$84 slippage]
notional   = 83,916 × 0.01         = $839.16
taker_fee  = 839.16 × 0.0004       = $0.3357           [−$0.34 fee]
Total cost = $84.34 vs fair value
```

---

## Inventory Tracking & Hedge Sizing

### State in `Inventory`

| Variable | Meaning |
|----------|---------|
| `_btc` | Current paper BTC balance (decreases on SELL fill, increases on BUY fill) |
| `_usdt` | Current paper USDT balance |
| `_net_btc` | Running sum of fills: +qty on BUY, −qty on SELL. Represents **total directional exposure from maker activity**. |
| `_hedge_position` | Simulated perp hedge: +qty (long), −qty (short) |

### Hedge Delta Calculation

```python
required = -(net_btc × HEDGE_RATIO)    # e.g. net_btc=+0.003 → required=-0.003
delta    = required - hedge_position    # how much MORE we need to hedge
```

Example:
```
net_btc = +0.003 (accumulated 3 BUY fills × 0.001)
hedge_position = 0
required  = -0.003
delta     = -0.003 - 0 = -0.003   → SELL 0.003 on perp
```

After hedge:
```
hedge_position = -0.003
net_delta = net_btc + hedge_position = 0.003 + (-0.003) = 0.000  ✓ fully hedged
```

---

## Funding Accrual

Funding rate is fetched from `GET /v1/premiumIndex` (field: `lastFundingRate`). It is a per-8-hours rate (e.g., `0.0001` = 0.01%/8h).

The system accrues funding **proportionally** on a per-minute basis:

```
funding_pnl = −hedge_position × mark_price × funding_rate × (60 / 28800)
```

For a short hedge (`hedge_position < 0`) and positive `funding_rate`, this yields **positive** P&L — shorts receive funding when longs pay. This is stored in `funding_payments` and shown in the dashboard's P&L tab.

---

## Database Schema

**`data/trades.db`** (SQLite)

### `maker_fills`
| Column | Type | Description |
|--------|------|-------------|
| timestamp | REAL | Unix epoch (seconds) |
| side | TEXT | 'BUY' or 'SELL' |
| price | REAL | Fill price |
| amount | REAL | BTC quantity |
| fee_usdt | REAL | Maker fee paid |
| order_id | TEXT | Binance order ID |
| notional | REAL | price × amount |

### `hedge_fills`
| Column | Type | Description |
|--------|------|-------------|
| timestamp | REAL | Unix epoch |
| side | TEXT | 'BUY' or 'SELL' |
| amount | REAL | BTC hedged |
| fill_price | REAL | Slippage-adjusted price |
| mark_price | REAL | Raw Binance mark price |
| taker_fee | REAL | Fee in USDT |
| notional | REAL | fill_price × amount |
| funding_rate | REAL | Rate at time of hedge |
| status | TEXT | 'FILLED' |

### `funding_payments`
| Column | Type | Description |
|--------|------|-------------|
| timestamp | REAL | Unix epoch |
| amount_usdt | REAL | P&L (+ = received, − = paid) |
| position_size | REAL | Hedge position when accrued |
| mark_price | REAL | Mark price used |
| rate | REAL | Funding rate used |

### `as_state`
Snapshot every 5 seconds of: `mid`, `sigma`, `kappa`, `alpha`, `q`, `reservation_price`, `optimal_spread`, `optimal_spread_pct`, `optimal_bid`, `optimal_ask`, `btc_balance`, `usdt_balance`, `net_btc`, `hedge_position`.

---

## Dashboard

```bash
streamlit run dashboard.py
```

Reads `data/trades.db` and auto-refreshes every 5 seconds.

### Tabs

| Tab | Content |
|-----|---------|
| 📖 Order Book | Plotly table showing our current bid/ask quote levels with colour-coded sides |
| 💰 P&L | Realized spread P&L (FIFO matched), maker fees, hedge fees, funding P&L, net P&L |
| 📈 AS Model | Charts for σ, κ, q, reservation price vs mid, spread % over time |
| 🛡 Hedge Log | Per-hedge fill table, cumulative fee drag chart, cumulative funding P&L |

### Sidebar Metrics

- BTC / USDT balances
- Net BTC (maker imbalance)
- Hedge position
- Net Delta (should be ~0 when fully hedged)
- σ, κ, q, Spread %

---

## Configuration Reference

All parameters live in `config.py`. Edit this file to tune strategy behavior.

### Exchange / Connectivity

| Parameter | Default | Description |
|-----------|---------|-------------|
| `SYMBOL` | `BTCUSDT` | Binance symbol (no dash) |
| `PAIR` | `BTC-USDT` | Internal display format |
| `TESTNET_REST` | `https://testnet.binancefuture.com/fapi` | REST base URL |
| `TESTNET_WS` | `wss://stream.binancefuture.com` | WebSocket base URL |

### Paper Starting Balances

| Parameter | Default | Description |
|-----------|---------|-------------|
| `INITIAL_BTC` | `0.01` | Starting BTC for paper maker |
| `INITIAL_USDT` | `5000.0` | Starting USDT for paper maker |

### AS Model Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `RISK_FACTOR` (γ) | `1.0` | Inventory risk aversion |
| `ORDER_AMOUNT` | `0.001 BTC` | Size per quote level |
| `MIN_SPREAD_PCT` | `0.3%` | Minimum allowed spread |
| `INVENTORY_TARGET_PCT` | `50%` | Target BTC allocation |
| `ORDER_REFRESH_SECS` | `30` | Max time before re-quoting |
| `ORDER_REFRESH_TOLERANCE_PCT` | `0.1%` | Drift threshold triggering refresh |
| `MAX_ORDER_AGE` | `1800s` | Cancel stale orders after 30 min |
| `ORDER_LEVELS` | `3` | Bid + ask levels on each side |
| `LEVEL_DISTANCE_PCT` | `50%` | Spacing = 50% of half-spread per level |
| `VOL_WINDOW` | `200 ticks` | σ warmup window |
| `KAPPA_WINDOW` | `200 ticks` | κ warmup window |
| `FILLED_ORDER_DELAY_SECS` | `10s` | Pause on filled side before re-quoting |

### Hedge Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `HEDGE_THRESHOLD_BTC` | `0.001` | Min net BTC before hedging fires |
| `PAIRED_FILL_WAIT_MS` | `5ms` | Wait for opposite-side fill before hedging |
| `HEDGE_SLIPPAGE` | `0.001` (0.1%) | Price impact on paper hedge orders |
| `HEDGE_RATIO` | `1.0` | Fraction of net inventory to hedge (100%) |
| `TAKER_FEE_RATE` | `0.0004` (0.04%) | Hedge taker fee rate |
| `MAKER_FEE_RATE` | `0.0002` (0.02%) | Maker fill fee rate |
| `FUNDING_INTERVAL_HRS` | `8h` | Funding settlement period |
| `FUNDING_ACCRUAL_INTERVAL_SECS` | `60s` | How often funding P&L is accrued |

---

## Running the System

### Prerequisites

```bash
pip install -r requirements.txt
```

Or with conda:

```bash
conda create -n pmm python=3.11
conda activate pmm
pip install -r requirements.txt
```

### Setup

1. Copy `.env` and fill in Binance Testnet keys:
   - Get keys at [testnet.binancefuture.com](https://testnet.binancefuture.com) → Account → API Key Management → Generate

2. Adjust `config.py` to your desired parameters (risk factor, spreads, size, etc.)

### Start the Bot

```bash
python main.py
```

The bot will:
1. Warm up for ~200 book ticks (no orders placed during warmup)
2. Begin placing 3 bid + 3 ask levels every 30 seconds (or sooner on drift)
3. Fire paper hedges on fills > 0.001 BTC net imbalance

### Start the Dashboard

In a separate terminal:

```bash
streamlit run dashboard.py
```

Open `http://localhost:8501` in your browser.

### Typical Log Output

```
10:23:01 INFO     main  Warming up... mid=84052.30  σ=0.0000  κ warmup=15.0%
10:23:45 INFO     main  mid=84100.50  r=84087.20  δ=0.412%  bid=83927.10  ask=84274.30  q=0.0310  net_btc=0.000000
10:24:02 INFO     main  [FILL] BUY 0.001000 BTC @ 83927.10  fee=0.0168 USDT  net_btc=0.001000
10:24:02 INFO     main  [HEDGE] Firing after 5ms: SELL 0.001000 BTC
10:24:02 INFO     paper_hedge  [HEDGE] Paper SELL 0.001000 BTC @ 83991.70 (mark=84075.80, slip=0.10%) fee=0.0336 USDT
```

---

## P&L Decomposition

The total strategy P&L has three components:

```
Net P&L = Realized Spread P&L
        − Maker Fees
        − Hedge Taker Fees (incl. slippage cost)
        + Funding P&L

Realized Spread P&L:  FIFO-matched BUY/SELL fills; captures the bid-ask spread earned
Maker Fees:           0.02% × notional on each maker fill
Hedge Taker Fees:     0.04% × fill_price × amount (on slippage-adjusted price)
Slippage "cost":      Embedded in lower/higher fill_price (not a separate line item)
Funding P&L:          −hedge_position × mark × rate × (interval/8h); positive for short hedges in +rate environments
```

The core **edge** of the strategy is:

```
spread_earned_per_roundtrip > maker_fee_rate × 2 + hedge_taker_fee + slippage
     e.g.  0.3% spread      >    0.02% × 2        +     0.04%      +  0.1%
           0.3%             >              0.18%             ✓
```
