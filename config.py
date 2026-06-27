# -*- coding: utf-8 -*-
"""
CONFIG — Upstox EMA Strategy v4.0  (Production-Grade)
======================================================
Changes from v2.0:
  - ALL hardcoded secrets removed → env-var only (no defaults)
  - PAPER_STARTING_CAPITAL typo fixed (was 5_000_0000 = 5cr, now 5_000_000 = 50L)
  - SL_PERCENT, SL_TICK_SIZE, SL_ORDER_TYPE added for broker-side SL system
  - MARGIN_CACHE_TTL_SEC: background margin refresh interval
  - PAPER_EXEC_DELAY_MS: realistic paper execution delay
  - TOKEN_REFRESH_BEFORE_MIN: proactive token refresh threshold
  - HEARTBEAT_INTERVAL_MIN: Telegram heartbeat frequency

Strategy params (EMA periods, lot size, strike offsets): UNCHANGED
"""
import os

# ─────────────────────────────────────────────────────────────
# TRADING MODE   live | paper | bt
# ─────────────────────────────────────────────────────────────
TRADING_MODE = os.getenv("TRADING_MODE", "live")

# ─────────────────────────────────────────────────────────────
# UPSTOX AUTH  — secrets via env vars ONLY, no hardcoded defaults
# ─────────────────────────────────────────────────────────────
API_KEY      = os.getenv("UPSTOX_API_KEY",    "")   # MUST be set via env var
API_SECRET   = os.getenv("UPSTOX_API_SECRET", "")   # MUST be set via env var
REDIRECT_URI = os.getenv("UPSTOX_REDIRECT",   "http://localhost:8080/callback")
TOKEN_FILE   = os.path.join(os.path.dirname(__file__), "tokens", "upstox_tokens.json")
UPSTOX_BASE    = "https://api.upstox.com/v2"
UPSTOX_BASE_V3 = "https://api.upstox.com/v3"
# Upstox V3 WS: two-step flow — authorize REST call returns dynamic one-time wss:// URL
WS_AUTHORIZE_V3 = "https://api.upstox.com/v3/feed/market-data-feed/authorize"

# ─────────────────────────────────────────────────────────────
# UPSTOX LOGIN CREDENTIALS  — env vars ONLY, no hardcoded defaults
# ─────────────────────────────────────────────────────────────
UPSTOX_MOBILE      = os.getenv("UPSTOX_MOBILE",      "")
UPSTOX_PIN         = os.getenv("UPSTOX_PIN",          "")
UPSTOX_TOTP_SECRET = os.getenv("UPSTOX_TOTP_SECRET",  "")

# ─────────────────────────────────────────────────────────────
# INSTRUMENT
# ─────────────────────────────────────────────────────────────
UNDERLYING      = "NIFTY"
EXCHANGE        = "NSE"
OPTION_EXCHANGE = "NFO"
INDEX_TOKEN     = "NSE_INDEX|Nifty 50"

# ─────────────────────────────────────────────────────────────
# STRATEGY PARAMS  — UNCHANGED
# EMA_BUY_SHORT(25) crosses ABOVE EMA_BUY_LONG(33)  → BUY entry
# EMA_SELL_SHORT(21) crosses BELOW EMA_SELL_LONG(39) → SELL entry
# ─────────────────────────────────────────────────────────────
LOT_SIZE           = int(os.getenv("LOT_SIZE", 65))
STRIKE_OFFSET_BUY  = +100
STRIKE_OFFSET_SELL = -100
STRIKE_STEP        = 50

EMA_BUY_SHORT        = int(os.getenv("EMA_BUY_SHORT",  25))
EMA_BUY_LONG         = int(os.getenv("EMA_BUY_LONG",   33))
EMA_SELL_SHORT       = int(os.getenv("EMA_SELL_SHORT", 21))
EMA_SELL_LONG        = int(os.getenv("EMA_SELL_LONG",  39))

RESAMPLE_TF     = "5min"
MARKET_OPEN     = "09:15"
MARKET_CLOSE    = "15:30"
TRADE_START     = "09:30"
TRADE_END       = "15:15"
FORCE_EXIT_TIME = "15:15"

# ─────────────────────────────────────────────────────────────
# CAPITAL & RISK
# Fixed base = ₹50,00,000; usable = 75%
# ─────────────────────────────────────────────────────────────
TOTAL_CAPITAL        = float(os.getenv("TOTAL_CAPITAL", 5_000_000))   # ₹50 lakh
CAPITAL_UTILIZATION  = float(os.getenv("CAPITAL_UTIL",  0.75))
DEPLOYED_CAPITAL     = TOTAL_CAPITAL * CAPITAL_UTILIZATION             # ₹37.5 lakh

# TYPO FIXED: was 5_000_0000 (₹5 crore!) → now 5_000_000 (₹50 lakh)
PAPER_STARTING_CAPITAL = float(os.getenv("PAPER_CAPITAL", 5_000_000))

MARGIN_PCT          = 0.15
MARGIN_MULTIPLIER   = 1.5
MAX_LOSS_PER_TRADE  = float(os.getenv("MAX_LOSS_PCT",   0.025))
MAX_DAILY_LOSS      = float(os.getenv("MAX_DAILY_LOSS", 0.10))
MAX_OPEN_POSITIONS  = int(os.getenv("MAX_POSITIONS",    1))

# ─────────────────────────────────────────────────────────────
# BROKER-SIDE STOP LOSS SYSTEM  (NEW)
# risk_capital = available_margin × SL_PERCENT
# Allocated per leg by premium weight; rounded to SL_TICK_SIZE
# ─────────────────────────────────────────────────────────────
SL_PERCENT    = float(os.getenv("SL_PERCENT", 0.025))  # 2.5% of available margin
SL_TICK_SIZE  = 0.05                                    # NIFTY options minimum tick
SL_ORDER_TYPE = "SL-M"                                  # stop-loss market

# ─────────────────────────────────────────────────────────────
# ORDER
# ─────────────────────────────────────────────────────────────
ORDER_TYPE     = "MARKET"
ORDER_PRODUCT  = "I"
ORDER_VALIDITY = "DAY"
ORDER_TAG      = "EMA_ALGO"

# ─────────────────────────────────────────────────────────────
# PAPER TRADING
# ─────────────────────────────────────────────────────────────
PAPER_SLIPPAGE      = float(os.getenv("PAPER_SLIPPAGE", 0.50))   # fallback only; bid/ask preferred
PAPER_BROKERAGE     = float(os.getenv("PAPER_BROK",     20.0))   # per leg (Upstox flat fee)
PAPER_LOG_FILLS     = True
PAPER_EXEC_DELAY_MS = int(os.getenv("PAPER_EXEC_DELAY_MS", 100)) # simulated realistic delay

# ─────────────────────────────────────────────────────────────
# MARGIN CACHE  (NEW)
# Background thread refreshes funds every N seconds.
# Signal/execution threads read from cache — zero API calls during trading.
# ─────────────────────────────────────────────────────────────
MARGIN_CACHE_TTL_SEC = int(os.getenv("MARGIN_CACHE_TTL", 30))

# ─────────────────────────────────────────────────────────────
# TOKEN MANAGEMENT  (NEW)
# Proactive refresh this many minutes before expiry (avoids 401 mid-trade)
# ─────────────────────────────────────────────────────────────
TOKEN_REFRESH_BEFORE_MIN = int(os.getenv("TOKEN_REFRESH_BEFORE_MIN", 15))

# ─────────────────────────────────────────────────────────────
# MONITORING  (NEW)
# ─────────────────────────────────────────────────────────────
HEARTBEAT_INTERVAL_MIN = int(os.getenv("HEARTBEAT_INTERVAL_MIN", 30))

# ─────────────────────────────────────────────────────────────
# PATHS
# ─────────────────────────────────────────────────────────────
BASE_DIR   = os.path.dirname(__file__)
LOG_DIR    = os.path.join(BASE_DIR, "logs")
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs")
DB_PATH    = os.path.join(BASE_DIR, "data", "trades.db")
PAPER_DB   = os.path.join(BASE_DIR, "data", "paper_trades.db")

for _d in [LOG_DIR, OUTPUT_DIR,
           os.path.dirname(TOKEN_FILE),
           os.path.dirname(DB_PATH)]:
    os.makedirs(_d, exist_ok=True)

# ─────────────────────────────────────────────────────────────
# TELEGRAM  — env vars ONLY, no hardcoded defaults
# ─────────────────────────────────────────────────────────────
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID",   "")

# ─────────────────────────────────────────────────────────────
# REMINDER / SCHEDULER
# ─────────────────────────────────────────────────────────────
REMINDER_RELOGIN_HOUR    = int(os.getenv("REMINDER_RELOGIN_HOUR",   8))
REMINDER_RELOGIN_MIN     = int(os.getenv("REMINDER_RELOGIN_MIN",   30))  # 08:30 proactive refresh
REMINDER_MARKET_OPEN_H   = int(os.getenv("REMINDER_MKT_OPEN_H",    9))
REMINDER_MARKET_OPEN_M   = int(os.getenv("REMINDER_MKT_OPEN_M",   10))
REMINDER_EOD_HOUR        = int(os.getenv("REMINDER_EOD_HOUR",     15))
REMINDER_EOD_MIN         = int(os.getenv("REMINDER_EOD_MIN",      31))   # after 15:15 force-exit
EXPIRY_WARN_DAYS_BEFORE  = int(os.getenv("EXPIRY_WARN_DAYS",       2))

# ─────────────────────────────────────────────────────────────
# DASHBOARD
# ─────────────────────────────────────────────────────────────
DASHBOARD_PORT    = int(os.getenv("DASHBOARD_PORT",    8080))
DASHBOARD_REFRESH = int(os.getenv("DASHBOARD_REFRESH",   15))

# ─────────────────────────────────────────────────────────────
# BACKTESTER
# ─────────────────────────────────────────────────────────────
BT_DEFAULT_SPOT_CSV = os.path.join(BASE_DIR, "data", "nifty_5min.csv")
BT_DEFAULT_OPTS_CSV = os.path.join(BASE_DIR, "data", "nifty_options.csv")
BT_OUTPUT_DIR       = OUTPUT_DIR