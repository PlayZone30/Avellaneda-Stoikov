"""
All tunable parameters for the standalone PMM + paper hedge system.
Edit this file to adjust strategy behavior.
"""

# ─────────────────────────────────────────────────────────────
# EXCHANGE / CONNECTIVITY
# ─────────────────────────────────────────────────────────────
SYMBOL = "BTCUSDT"               # Binance format (no dash)
PAIR   = "BTC-USDT"              # internal display format
TESTNET_REST = "https://testnet.binancefuture.com/fapi"
TESTNET_WS   = "wss://stream.binancefuture.com"
MAINNET_REST = "https://fapi.binance.com/fapi"
MAINNET_WS   = "wss://fstream.binance.com"
MAINNET_WS   = "wss://fstream.binance.com"
PRICE_DECIMALS  = 1              # BTCUSDT tick size is 0.1 on Perp
AMOUNT_DECIMALS = 3              # BTCUSDT min quantity is 0.001

# ─────────────────────────────────────────────────────────────
# PAPER STARTING BALANCES
# These are the virtual balances the market maker starts with.
# They are NOT sent to Binance — only used for inventory tracking.
# ─────────────────────────────────────────────────────────────
INITIAL_BTC  = 0.01     # starting BTC for paper maker
INITIAL_USDT = 5000.0   # starting USDT for paper maker

# ─────────────────────────────────────────────────────────────
# AVELLANEDA-STOIKOV MODEL
# These mirror avellaneda_btc.yml exactly.
# ─────────────────────────────────────────────────────────────
RISK_FACTOR            = 1.0    # γ — inventory risk aversion
ORDER_AMOUNT           = 0.002  # BTC per order level  (0.002 × $50k = $100 min notional floor)
MIN_NOTIONAL           = 5.0    # Minimum order notional (USDT)
MIN_SPREAD_PCT         = 0.02   # 0.02% minimum spread (to compete near top-of-book)
INVENTORY_TARGET_PCT   = 50     # 50% BTC target (inventory_target_base = 0.5)
ORDER_REFRESH_SECS     = 30     # re-quote interval
ORDER_REFRESH_TOLERANCE_PCT = 0.1  # cancel/replace only if price moved > 0.1%
MAX_ORDER_AGE          = 1800   # cancel stale orders after 30 min
ORDER_LEVELS           = 3      # number of bid + ask levels each
LEVEL_DISTANCE_PCT     = 50     # spacing = 50% of optimal_spread per level
VOL_WINDOW             = 200    # σ rolling window (ticks) — warmup period
KAPPA_WINDOW           = 50     # κ rolling window — 50 trade-matched samples (~10-15s on BTCUSDT)
FILLED_ORDER_DELAY_SECS = 10    # wait after a fill before re-quoting that side

# ─────────────────────────────────────────────────────────────
# HEDGE PARAMETERS
# ─────────────────────────────────────────────────────────────
HEDGE_THRESHOLD_BTC  = 0.1   # min net BTC imbalance before hedging
PAIRED_FILL_WAIT_MS  = 5       # ms to wait for opposite-side fill before firing hedge
# NOTE: HEDGE_SLIPPAGE is no longer a fixed constant.
#   Slippage is now computed as the real difference between the maker fill price
#   and the live orderbook bid/ask at hedge execution time:
#     SELL hedge fills at best bid  → slippage = |bid - maker_fill_price|
#     BUY  hedge fills at best ask  → slippage = |ask - maker_fill_price|
#   This correctly captures both bid-ask spread cost and price drift in the 5ms window.
HEDGE_RATIO          = 1.0     # hedge 100% of net inventory
TAKER_FEE_RATE       = 0.0004  # Binance Perp taker fee 0.04%
MAKER_FEE_RATE       = 0.0002  # Binance Perp maker fee 0.02% (for maker fills)
FUNDING_INTERVAL_HRS = 8       # funding payments every 8 hours
FUNDING_ACCRUAL_INTERVAL_SECS = 60  # how often to accrue funding in simulation
