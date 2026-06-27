# \# NIFTY EMA Algo — Upstox v2.0

# 

# A professional-grade EMA crossover algo for NIFTY options trading via Upstox.

# Supports \*\*live trading\*\*, \*\*paper trading\*\*, \*\*backtesting\*\*, and a real-time dashboard.

# 

# \---

# 

# \## Project Structure

# 

# ```

# upstox\_algo/

# ├── main.py               ← Unified launcher (START HERE)

# ├── config.py             ← All settings — edit this first

# ├── auth.py               ← Upstox OAuth2 daily login

# ├── strategy.py           ← EMA signal logic (buy/sell/exit)

# ├── execution.py          ← Upstox order placement

# ├── live\_trading.py       ← Live trading loop

# ├── paper\_trading.py      ← Paper trading engine (no real orders)

# ├── backtester.py         ← Historical backtest engine

# ├── risk\_management.py    ← Capital + daily loss guard

# ├── order\_book.py         ← SQLite order + trade persistence

# ├── reminders.py          ← Scheduled Telegram alerts

# ├── dashboard\_server.py   ← Flask REST API for dashboard

# ├── dashboard.html        ← Frontend (open in browser)

# │

# ├── data/

# │   ├── trades.db         ← Live trade database (auto-created)

# │   ├── paper\_trades.db   ← Paper trade database (auto-created)

# │   ├── nifty\_5min.csv    ← Spot data for backtesting (provide this)

# │   └── nifty\_options.csv ← Options data for backtesting (provide this)

# │

# ├── logs/                 ← Daily log files (auto-created)

# ├── outputs/              ← Backtest results CSVs (auto-created)

# └── tokens/               ← Upstox OAuth tokens (auto-created)

# ```

# 

# \---

# 

# \## Quick Start

# 

# \### 1. Install dependencies

# 

# ```bash

# pip install flask flask-cors requests numpy pandas ta-lib

# ```

# 

# > \*\*TA-Lib note:\*\* If `ta-lib` fails to install, try:

# > ```bash

# > sudo apt-get install ta-lib  # Linux

# > brew install ta-lib          # macOS

# > pip install TA-Lib

# > ```

# 

# \### 2. Set environment variables

# 

# ```bash

# export UPSTOX\_API\_KEY="your\_api\_key\_here"

# export UPSTOX\_API\_SECRET="your\_api\_secret\_here"

# export UPSTOX\_REDIRECT="http://localhost:5000/callback"

# 

# \# Optional — for Telegram notifications

# export TELEGRAM\_BOT\_TOKEN="your\_bot\_token"

# export TELEGRAM\_CHAT\_ID="your\_chat\_id"

# 

# \# Set current expiry (update every month)

# export EXPIRY\_STR="26JUN2025"

# ```

# 

# \### 3. Register redirect URI in Upstox Developer Console

# 

# In the Upstox API portal, add this callback URL:

# ```

# http://localhost:5000/callback

# ```

# 

# \---

# 

# \## Running Modes

# 

# \### Live Trading (real orders)

# ```bash

# python main.py live --expiry 26JUN2025

# ```

# 

# \### Paper Trading (simulated, no real orders)

# ```bash

# python main.py paper --expiry 26JUN2025 --paper-capital 500000

# ```

# 

# \### Backtest

# ```bash

# python main.py backtest \\

# &#x20;   --bt-data  data/nifty\_5min.csv \\

# &#x20;   --bt-opts  data/nifty\_options.csv \\

# &#x20;   --bt-start 2024-01-01 \\

# &#x20;   --bt-end   2024-12-31 \\

# &#x20;   --bt-out   outputs/backtest\_2024.csv

# ```

# 

# \### Dashboard only

# ```bash

# python main.py dashboard --port 8080

# ```

# 

# \### Live trading + Dashboard together

# ```bash

# python main.py all --expiry 26JUN2025

# ```

# 

# \---

# 

# \## All CLI Options

# 

# ```

# python main.py <mode> \[options]

# 

# Modes:

# &#x20; live          Real order placement via Upstox

# &#x20; paper         Simulated trading, no real orders

# &#x20; backtest      Historical backtest using CSV data

# &#x20; dashboard     Start REST API dashboard server only

# &#x20; all           Live trading + dashboard server

# 

# Options:

# &#x20; --expiry DDMMMYYYY    Set expiry (e.g. --expiry 26JUN2025)

# &#x20; --capital AMOUNT      Override total capital

# &#x20; --paper-capital AMT   Paper trading starting capital (default: 500000)

# &#x20; --no-telegram         Disable Telegram notifications

# &#x20; --debug               Enable DEBUG log level

# &#x20; --port PORT           Dashboard server port (default: 8080)

# &#x20; --bt-data PATH        Spot CSV for backtest

# &#x20; --bt-opts PATH        Options CSV for backtest

# &#x20; --bt-start YYYY-MM-DD Backtest start date

# &#x20; --bt-end   YYYY-MM-DD Backtest end date

# &#x20; --bt-out   PATH       Output CSV for backtest results

# ```

# 

# \---

# 

# \## Configuration (config.py)

# 

# All parameters can be set via environment variable or by editing `config.py` directly.

# 

# | Setting | Default | Description |

# |---|---|---|

# | `TOTAL\_CAPITAL` | 50,00,000 | Total portfolio capital |

# | `CAPITAL\_UTILIZATION` | 0.75 | Use 75% → ₹37.5L deployed |

# | `MAX\_DAILY\_LOSS` | 0.04 | 4% daily loss → halt trading |

# | `MAX\_LOSS\_PER\_TRADE` | 0.02 | 2% per-trade loss threshold |

# | `LOT\_SIZE` | 65 | NIFTY lot size |

# | `EMA\_BUY\_SHORT` | 39 | Buy signal EMA (fast) |

# | `EMA\_BUY\_LONG` | 87 | Buy signal EMA (slow) |

# | `EMA\_SELL\_SHORT` | 57 | Sell signal EMA (fast) |

# | `EMA\_SELL\_LONG` | 61 | Sell signal EMA (slow) |

# | `PAPER\_SLIPPAGE` | 0.50 | Slippage ₹/leg in paper mode |

# | `PAPER\_BROKERAGE` | 40.0 | Flat brokerage/trade in paper mode |

# 

# \---

# 

# \## Strategy Rules

# 

# | Signal | Condition | Action |

# |---|---|---|

# | BUY entry | EMA\_39 crosses \*\*above\*\* EMA\_87 | Long CE + Short PE |

# | SELL entry | EMA\_57 crosses \*\*below\*\* EMA\_61 | Short CE + Long PE |

# | BUY exit | EMA\_39 drops \*\*below\*\* EMA\_87 | Square off both legs |

# | SELL exit | EMA\_57 rises \*\*above\*\* EMA\_61 | Square off both legs |

# | Force exit | Time ≥ 15:15 | Square off unconditionally |

# | EOD exit | Next day open | Square off if still holding |

# 

# \- Strikes: ATM ± 100 pts (nearest 50-pt step)

# \- Trade window: 09:30–15:15

# \- Max open positions: 1 straddle at a time

# 

# \---

# 

# \## Backtesting CSV Format

# 

# \*\*Spot CSV\*\* (`data/nifty\_5min.csv`):

# ```

# Datetime,Open,High,Low,Close,Volume

# 2024-01-02 09:15:00,21726.5,21740.0,21700.3,21710.6,150000

# 2024-01-02 09:20:00,21710.6,21730.0,21690.1,21720.0,162000

# ...

# ```

# 

# \*\*Options CSV\*\* (`data/nifty\_options.csv`):

# ```

# Datetime,Expiry,Strike,CE,PE

# 2024-01-02 09:15:00,25JAN2024,21800,112.5,87.3

# 2024-01-02 09:15:00,25JAN2024,21700,155.0,60.5

# ...

# ```

# 

# \---

# 

# \## Reminders (Telegram)

# 

# The reminders module (`reminders.py`) sends the following automatic alerts:

# 

# | Time | Alert |

# |---|---|

# | 08:50 | Daily re-login complete (or failure warning) |

# | 09:10 | Market opens in 5 minutes + capital status |

# | 15:20 | End-of-day P\&L summary |

# | Daily | Expiry warning if ≤ 2 days to expiry |

# | Sunday 20:00 | Weekly P\&L summary |

# 

# To customise reminder times, set environment variables:

# ```bash

# export REMINDER\_RELOGIN\_HOUR=8

# export REMINDER\_RELOGIN\_MIN=50

# export REMINDER\_EOD\_HOUR=15

# export REMINDER\_EOD\_MIN=20

# export EXPIRY\_WARN\_DAYS=2

# ```

# 

# \---

# 

# \## Dashboard API

# 

# Start: `python main.py dashboard` or `python dashboard\_server.py`

# 

# | Endpoint | Description |

# |---|---|

# | `GET /api/status` | System status + risk snapshot |

# | `GET /api/position` | Current open position with live PnL |

# | `GET /api/trades` | Live trade history |

# | `GET /api/orders` | Order book |

# | `GET /api/pnl/daily` | Daily PnL series |

# | `GET /api/pnl/cumulative` | Cumulative PnL series |

# | `GET /api/capital` | Real capital usage — `used\_margin`, `available\_margin`, `span\_margin`, `exposure\_margin` pulled live from Upstox funds API |

# | `GET /api/mode` | Current trading mode |

# | `GET /api/paper/trades` | Paper trade history |

# | `GET /api/paper/equity` | Paper equity curve |

# | `GET /api/paper/stats` | Paper trading summary stats |

# | `GET /api/backtest/results` | Latest backtest CSV results |

# | `POST /api/backtest/run` | Trigger a backtest run (`start\_date`, `end\_date` in body) |

# | `POST /api/margin/calculate` | Pre-trade real margin breakdown — pass `ce\_instrument\_key`, `pe\_instrument\_key`, `ce\_ltp`, `pe\_ltp`, `trade\_type`; returns SPAN + Exposure + all charges |

# | `GET /api/optionchain` | Live NIFTY option chain (WebSocket-backed, falls back to REST) |

# | `GET /api/expiries` | Upcoming NIFTY expiry dates from Upstox |

# | `POST /api/exit` | Manual force exit |

# | `GET /api/debug/instruments` | Debug: real expiries + sample chain from Upstox API |

# | `GET /api/debug/chart` | Debug: test historical candle API URL |

# 

# Open `dashboard.html` in a browser to see the live UI.

# 

# \---

# 

# \## Risk Management

# 

# All checks run before every entry:

# 

# 1\. \*\*Halt check\*\* — if daily loss limit hit, no new trades

# 2\. \*\*Open positions\*\* — max 1 straddle at a time

# 3\. \*\*Capital availability\*\* — live check from Upstox funds API

# 4\. \*\*75% utilisation cap\*\* — can't deploy more than deployed capital

# 5\. \*\*Real margin resolution\*\* — calls Upstox `POST /v2/charges/margin` for exact SPAN+Exposure; falls back to synthetic formula (`15% × spot × lot`) with a `⚠️` warning in logs if the API is unavailable

# 6\. \*\*Margin sufficiency\*\* — compares required margin against available margin from broker

# 7\. \*\*Premium risk warning\*\* — logs warning if CE+PE premium > 3× max-loss threshold

# 

# \### Transaction Charges (`calculate\_brokerage\_and\_charges`)

# 

# Every completed trade's net PnL accounts for real NSE/SEBI charges:

# 

# | Charge | Rate |

# |---|---|

# | Brokerage | ₹20 flat × 4 legs = ₹80 |

# | STT | 0.0625% of sell-side exit turnover |

# | Exchange txn fee | 0.053% of total turnover |

# | SEBI charges | ₹10 per ₹1 crore of turnover |

# | Stamp duty | 0.003% of buy-side entry turnover |

# | GST | 18% on brokerage + exchange fee + SEBI |

# 

# \---

# 

# \## Data Persistence

# 

# | Database | Path | Contents |

# |---|---|---|

# | Live trades | `data/trades.db` | orders, trades, daily\_pnl tables |

# | Paper trades | `data/paper\_trades.db` | paper\_trades, paper\_equity, paper\_daily |

# 

# Both databases survive restarts. The live trading loop recovers open positions on startup.

# 

# \---

# 

# \## Upstox API Docs

# \- https://upstox.com/developer/api-documentation/

# 

# \---

# 

# \## Changelog

# 

# \### v2.1

# \- `risk\_management.py` — Real margin via Upstox `POST /v2/charges/margin` (SPAN+Exposure); synthetic formula kept as fallback with explicit warning

# \- `risk\_management.py` — `calculate\_brokerage\_and\_charges()` — full NSE/SEBI charge breakdown (brokerage, STT, exchange fee, SEBI, stamp, GST)

# \- `dashboard\_server.py` — `GET /api/capital` now returns real `used\_margin`, `available\_margin`, `span\_margin`, `exposure\_margin` from Upstox funds API

# \- `dashboard\_server.py` — `POST /api/margin/calculate` new endpoint for pre-trade real margin + charges breakdown

# \- `dashboard\_server.py` — Live NIFTY option chain via WebSocket (`wss://api-v2.upstox.com/feed/market-data-feed`) with REST fallback; `POST /api/backtest/run` endpoint added

# \- `execution.py` — All HTTP calls through `API` wrapper (auto-retry on 401)

# 

# \### v2.0

# \- Added `main.py` — unified CLI launcher

# \- Added `paper\_trading.py` — full paper trading engine

# \- Added `backtester.py` — historical backtest with metrics

# \- Added `reminders.py` — Telegram alerts scheduler

# \- Updated `config.py` — paper/live mode, reminder config, env overrides

# \- Updated `dashboard\_server.py` — paper + backtest API endpoints

# \- Updated `live\_trading.py` — reminders integration

# \- Updated `README.md` — complete documentation

# 

# \### v1.0

# \- Initial release: live trading with Upstox EMA strategy

