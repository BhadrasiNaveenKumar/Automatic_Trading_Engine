# -*- coding: utf-8 -*-
"""
PAPER TRADING ENGINE — SuperTrend + EMA Strategy  v1.0
=======================================================
Instrument   : NIFTY 50 spot for signal generation; NIFTY Futures for execution
Indicators   : SuperTrend(10,3) on 5-min + 100 EMA on 15-min
Capital      : 50% of PAPER_STARTING_CAPITAL
Trade sheet  : paper_trades_st_ema.db  (strategy-specific, clickable from dashboard)

Mirrors paper_trading.py architecture for parity with the original engine.
"""

import os, re, time, logging, math, sqlite3, json, threading, concurrent.futures
from datetime import datetime, date, time as dtime, timezone, timedelta
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Optional

import requests

try:
    from zoneinfo import ZoneInfo
    _IST = ZoneInfo("Asia/Kolkata")
    def now_ist() -> datetime: return datetime.now(_IST)
except ImportError:
    _IST_OFFSET = timezone(timedelta(hours=5, minutes=30))
    def now_ist() -> datetime: return datetime.now(_IST_OFFSET)

from config import (
    UPSTOX_BASE, LOG_DIR, BASE_DIR,
    LOT_SIZE, MARGIN_PCT, MARGIN_MULTIPLIER,
    MAX_DAILY_LOSS,
    TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
    PAPER_STARTING_CAPITAL, PAPER_EXEC_DELAY_MS,
    SL_PERCENT, SL_TICK_SIZE,
)
from strategy_manager import get_strategy_capital, get_strategy_db_path
from strategy_st_ema import (
    SIGNAL_ENGINE, FUTURES_MANAGER,
    TRADE_START, FORCE_EXIT, STRATEGY_ID, STRATEGY_NAME,
)
from risk_management import (
    calculate_brokerage_and_charges_safe,
)
from candle_engine import CANDLE_ENGINE

log = logging.getLogger("paper_st_ema")

PAPER_DB     = get_strategy_db_path(STRATEGY_ID, "paper")
MARKET_OPEN  = dtime(9, 15)
MARKET_CLOSE = dtime(15, 30)

_RUNNING_TRADER_ST: Optional["PaperTraderST"] = None


# ─── DB schema ────────────────────────────────────────────────────────────────
# Columns: date, time, position_size, entry_price, exit_price, sl_price, charges, used_capital
# Plus: strategy_name, trade_type, pnl, exit_reason
PAPER_SCHEMA_ST = """
CREATE TABLE IF NOT EXISTS paper_trades_st (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    strategy_name   TEXT    DEFAULT 'SuperTrend + EMA',
    trade_ref       TEXT    UNIQUE,
    trade_date      TEXT,
    trade_time      TEXT,
    trade_type      TEXT,
    position_size   INTEGER,
    entry_price     REAL,
    exit_price      REAL,
    sl_price        REAL,
    charges         REAL,
    used_capital    REAL,
    futures_symbol  TEXT,
    futures_expiry  TEXT,
    lot_size        INTEGER,
    lots            INTEGER,
    margin          REAL,
    pnl_points      REAL,
    pnl_inr         REAL,
    pnl_pct         REAL,
    exit_reason     TEXT,
    st_direction    TEXT,
    ema100_value    REAL,
    ema200_value    REAL,
    ema15_value     REAL,
    pending_exit_reason TEXT,
    status          TEXT
);
CREATE TABLE IF NOT EXISTS paper_equity_st (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT,
    equity    REAL,
    daily_pnl REAL,
    note      TEXT
);
CREATE TABLE IF NOT EXISTS paper_daily_st (
    trade_date TEXT PRIMARY KEY,
    gross_pnl  REAL,
    trades     INTEGER,
    wins       INTEGER,
    losses     INTEGER
);
"""


@contextmanager
def _pconn():
    os.makedirs(os.path.dirname(PAPER_DB), exist_ok=True)
    con = sqlite3.connect(PAPER_DB, timeout=5.0)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=5000")
    try:
        yield con
        con.commit()
    finally:
        con.close()


def _migrate_table_columns(con: sqlite3.Connection, schema_sql: str):
    """
    Auto-migrate existing tables to match the columns declared in schema_sql.

    `CREATE TABLE IF NOT EXISTS` only creates a table the FIRST time it is
    ever seen — if the table already exists on disk (e.g. created by an
    older version of this file before new columns such as ema100_value /
    ema200_value / ema15_value / exit_reason / st_direction were added to
    the schema), those new columns are silently never added, and any
    INSERT referencing them fails with:
        "table <name> has no column named <col>"

    This walks every CREATE TABLE block in schema_sql, checks the live
    table's columns via PRAGMA table_info, and ALTERs in anything missing.
    Columns that are part of PRIMARY KEY / UNIQUE constraints are skipped
    since those only matter at table-creation time and are already present
    on any pre-existing table.
    """
    for m in re.finditer(
        r"CREATE TABLE IF NOT EXISTS\s+(\w+)\s*\((.*?)\)\s*;",
        schema_sql, re.DOTALL,
    ):
        table, body = m.group(1), m.group(2)
        existing = {row[1] for row in con.execute(f"PRAGMA table_info({table})")}
        if not existing:
            continue  # brand-new table — executescript already created it fully

        for col_def in body.split(","):
            col_def = col_def.strip()
            if not col_def:
                continue
            parts = col_def.split()
            col_name = parts[0]
            if col_name in existing:
                continue
            if "PRIMARY" in col_def.upper() or "UNIQUE" in col_def.upper():
                continue
            col_type = " ".join(parts[1:]) or "TEXT"
            try:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}")
                log.info("[PAPER_ST] [DB MIGRATION] Added missing column %s.%s (%s)",
                         table, col_name, col_type)
            except sqlite3.OperationalError as e:
                log.warning("[PAPER_ST] [DB MIGRATION] Could not add column %s.%s: %s",
                             table, col_name, e)


def _init_paper_db_st():
    with _pconn() as con:
        con.executescript(PAPER_SCHEMA_ST)
        _migrate_table_columns(con, PAPER_SCHEMA_ST)
    log.info("[PAPER_ST] DB ready: %s", PAPER_DB)


# ─── Data classes ─────────────────────────────────────────────────────────────
@dataclass
class STPosition:
    """
    Represents one open paper-trade position.

    Schema-version design
    ---------------------
    Fields added after the initial release (ema100_value, ema200_value) are
    Optional with a default of None.  This lets old DB rows be recovered even
    when those columns are absent or NULL — the recovery routine populates them
    from the live indicator state where possible, or leaves them as None with
    a warning.  Downstream code that consumes EMA values must therefore guard
    for None (treat as 0.0 or "unknown").

    Adding future fields: always use  Optional[<type>] = None  so that
    recovery never breaks due to a missing positional argument.
    """
    # ── Required / always-present fields ─────────────────────────────────────
    trade_ref:      str
    trade_type:     str         # "LONG" or "SHORT"
    entry_price:    float       # futures entry fill price
    sl_price:       float       # stop-loss trigger price
    futures_symbol: str
    futures_expiry: date
    futures_ikey:   str         # Upstox instrument_key
    lots:           int
    lot_size:       int
    margin:         float
    entry_time:     datetime
    entry_date:     date
    st_direction:   int         # +1 or -1

    # ── Optional fields (added in schema v2) ──────────────────────────────────
    # These must come AFTER all required fields because dataclass ordering rules
    # forbid required fields after optional ones.
    ema100_value:   Optional[float] = None   # EMA100 on 15-min at entry
    ema200_value:   Optional[float] = None   # EMA200 on 15-min at entry
    ema15_value:    Optional[float] = None   # backward-compat alias = ema100_value

    # ── Carry-forward / offline-exit support (schema v3) ──────────────────────
    # If an exit condition (ST reversal / force-exit) fires while the futures
    # LTP is unavailable (market closed, system offline, WS down, etc.), the
    # position is NOT closed at a fake/fallback price. Instead the exit reason
    # is recorded here and persisted to the DB (status stays 'OPEN'). On the
    # next valid LTP — whether on the next tick, next 5-min bar, or right after
    # a restart — the pending exit is executed at the then-current price.
    pending_exit_reason: Optional[str] = None

    def __post_init__(self):
        # Keep ema15_value in sync with ema100_value for backward-compat code
        # that reads ema15_value.  Only sync if ema15_value is not explicitly set.
        if self.ema15_value is None and self.ema100_value is not None:
            self.ema15_value = self.ema100_value


@dataclass
class STRisk:
    starting_capital: float
    equity:           float = 0.0
    daily_pnl:        float = 0.0
    daily_date:       date  = field(default_factory=date.today)
    open_positions:   int   = 0
    capital_used:     float = 0.0
    halted:           bool  = False

    def __post_init__(self):
        self.equity = self.starting_capital

    def reset_if_new_day(self):
        today = date.today()
        if self.daily_date != today:
            self.daily_pnl    = 0.0
            self.daily_date   = today
            self.halted       = False
            self.capital_used = 0.0

    @property
    def capital_free(self) -> float:
        return max(0.0, self.equity - self.capital_used)

    @property
    def daily_loss_limit(self) -> float:
        return self.starting_capital * MAX_DAILY_LOSS


# ══════════════════════════════════════════════════════════════════════════════
# INDICATOR WARM-UP HELPER
# Fetches enough historical 5-min OHLC bars and replays them into the signal
# engine so that SuperTrend and EMA15 are ready from the very first live bar.
# ══════════════════════════════════════════════════════════════════════════════

def _prime_signal_engine(signal_engine) -> int:
    """
    Prime the ST+EMA signal engine with historical 5-min bars.

    Priority:
      1. Use bars already in CANDLE_ENGINE._5min_history (free, instant)
      2. If fewer than 310 bars available, fetch extra days via REST

    ST needs 10 bars; EMA15 (100-period on 15-min) needs 300 five-min bars.
    We aim for 310+ to have a safe buffer.
    Returns total bars replayed into the engine.
    """
    from strategy_st_ema import ST_PERIOD, EMA_15M_SELL_PERIOD
    # Need 200-period 15-min EMA → 200 × 3 five-min bars = 600 + buffer
    MIN_BARS = EMA_15M_SELL_PERIOD * 3 + ST_PERIOD + 10  # 610 bars

    # Step 1 — use what the candle engine already has
    history = CANDLE_ENGINE.get_5min_history()
    log.info("[PAPER_ST] CandleEngine has %d completed 5-min bars in buffer", len(history))

    # Step 2 — if not enough, fetch more historical days via REST
    if len(history) < MIN_BARS:
        extra = _fetch_historical_5min_rest(MIN_BARS - len(history))
        if extra:
            log.info("[PAPER_ST] Fetched %d additional bars from REST to prime indicators",
                     len(extra))
            # Prepend older bars; history already has the most recent ones
            history = extra + list(history)

    if not history:
        log.warning("[PAPER_ST] No historical bars available — indicators start cold")
        return 0

    # Keep only last MIN_BARS bars (oldest first) to avoid replay of thousands
    replay_bars = list(history)[-MIN_BARS:]
    n = signal_engine.warmup_from_history(replay_bars)
    log.info(
        "[PAPER_ST] Indicator prime complete — %d bars replayed | "        "ST=%s | EMA100(15m)=%s | EMA200(15m)=%s",
        n,
        "READY" if signal_engine.st.is_ready() else "warming",
        "READY" if signal_engine.ema100.is_ready() else "warming",
        "READY" if signal_engine.ema200.is_ready() else "warming",
    )
    return n


def _fetch_historical_5min_rest(need_bars: int) -> list:
    """
    Fetch prior-day 5-min OHLC bars from Upstox REST.
    Returns list of dicts {ts, open, high, low, close} oldest-first.
    Fetches enough days to cover `need_bars` bars (78 bars/day × ceil(need_bars/78)).
    """
    try:
        import math as _math
        import pandas as _pd
        from auth import API, TOKEN_MANAGER
        from config import INDEX_TOKEN
        import urllib.parse
        from datetime import date, timedelta

        if not TOKEN_MANAGER.is_valid():
            log.warning("[PAPER_ST] No auth token — cannot fetch historical bars")
            return []

        # ~75 tradable 5-min bars per trading day (09:15-15:30). To get
        # `need_bars` 5-min closes we need ceil(need_bars/75) TRADING days.
        # Convert trading days -> calendar days (5 trading days per 7 calendar
        # days) and add a generous buffer for weekends/market holidays so the
        # 200-period 15-min EMA (needs ~600 5-min closes = 8 trading days) is
        # fully READY at startup instead of showing "warming".
        trading_days_needed = _math.ceil(need_bars / 75)
        days_needed = max(15, _math.ceil(trading_days_needed * 7 / 5) + 5)
        today       = date.today()
        from_d      = (today - timedelta(days=days_needed)).isoformat()
        to_d        = (today - timedelta(days=1)).isoformat()  # exclude today (already in CE buf)

        encoded = urllib.parse.quote(INDEX_TOKEN, safe="")
        resp    = API.get(f"/historical-candle/{encoded}/1minute/{to_d}/{from_d}")
        raw     = list(reversed(resp.get("data", {}).get("candles", [])))
        if not raw:
            return []

        df1 = _pd.DataFrame(
            [[datetime.fromisoformat(c[0][:19]),
              float(c[1]), float(c[2]), float(c[3]), float(c[4])]
             for c in raw],
            columns=["ts", "open", "high", "low", "close"],
        ).set_index("ts").sort_index()

        df5_open  = df1["open"].resample("5min", offset="15min").first().dropna()
        df5_high  = df1["high"].resample("5min", offset="15min").max().dropna()
        df5_low   = df1["low"].resample("5min", offset="15min").min().dropna()
        df5_close = df1["close"].resample("5min", offset="15min").last().dropna()

        candles = []
        for ts in df5_close.index:
            candles.append({
                "ts":    ts.to_pydatetime(),
                "open":  float(df5_open.get(ts, df5_close[ts])),
                "high":  float(df5_high.get(ts, df5_close[ts])),
                "low":   float(df5_low.get(ts, df5_close[ts])),
                "close": float(df5_close[ts]),
            })
        return candles
    except Exception as e:
        log.warning("[PAPER_ST] REST historical fetch failed: %s", e)
        return []


# ══════════════════════════════════════════════════════════════════════════════
# PAPER TRADER — ST + EMA
# ══════════════════════════════════════════════════════════════════════════════

def _safe_float(value) -> Optional[float]:
    """
    Convert a DB value to float, returning None for NULL / None / falsy strings.
    Prevents ValueErrors from None, empty strings, or corrupt DB values.
    """
    if value is None:
        return None
    try:
        f = float(value)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


class PaperTraderST:
    def __init__(self, assigned_capital: float = PAPER_STARTING_CAPITAL):
        # Use 50% of assigned capital per strategy rule
        strategy_capital = get_strategy_capital(assigned_capital)
        self.risk     = STRisk(starting_capital=strategy_capital)
        self.position: Optional[STPosition] = None
        self._lock    = threading.Lock()
        self._last_spot_close: float = 0.0
        # Safety flag: True if an open DB position was detected but could not
        # be recovered.  When True, _enter() is blocked to prevent duplicate
        # positions being opened automatically.  Must be resolved manually.
        self._recovery_blocked: bool = False
        SIGNAL_ENGINE.reset()
        _init_paper_db_st()
        self._recover_open_position()

    # ─── Recovery ─────────────────────────────────────────────────────────────
    def _recover_open_position(self):
        """
        Safely recover an open position from the SQLite database after restart.

        Design principles
        -----------------
        1. **Never crash the engine** — every failure path is caught; the worst
           outcome is trading halted pending manual review (see below).

        2. **Backward-compatible** — columns ema100_value / ema200_value may be
           absent (old schema) or NULL (row written before migration).  Both
           cases are handled gracefully.

        3. **Duplicate-position prevention** — if recovery DETECTS an open DB
           row but FAILS to reconstruct it, we set ``self._recovery_blocked``
           True and the ``_enter()`` method checks this flag before opening any
           new position.  This prevents the engine from silently opening a
           duplicate trade.

        4. **Live-indicator fallback** — if EMA values are missing from the DB
           row, the method attempts to read them from the already-warmed-up
           SIGNAL_ENGINE.  This is possible because ``_prime_signal_engine``
           is called before ``_recover_open_position`` inside ``run()``.
           NOTE: ``__init__`` calls this before ``run()``, so the live-indicator
           fallback is intentionally deferred — the method records a sentinel
           value (None) and re-checks at first candle via ``_backfill_ema_if_needed``.
        """
        # ── Step 1: look for an OPEN row ──────────────────────────────────────
        try:
            with _pconn() as con:
                row = con.execute(
                    "SELECT * FROM paper_trades_st WHERE status='OPEN' ORDER BY id DESC LIMIT 1"
                ).fetchone()
        except Exception as db_err:
            log.error("[PAPER_ST] Recovery DB read failed: %s", db_err)
            # Cannot confirm no open position exists → block trading
            self._recovery_blocked = True
            log.critical(
                "[PAPER_ST] Open position detected but DB read failed. "
                "Trading DISABLED until manual resolution. Error: %s", db_err
            )
            return

        if not row:
            log.debug("[PAPER_ST] No open position found in DB — starting fresh")
            return

        # ── Step 2: parse the row defensively ────────────────────────────────
        row = dict(row)
        trade_ref = row.get("trade_ref", "<unknown>")
        log.warning("[PAPER_ST] Recovering position: %s", trade_ref)

        try:
            contract = FUTURES_MANAGER.get_active_contract()
        except Exception as fut_err:
            log.error("[PAPER_ST] Cannot fetch futures contract during recovery: %s", fut_err)
            self._recovery_blocked = True
            log.critical(
                "[PAPER_ST] Open position detected but recovery failed (contract fetch). "
                "Trading DISABLED until manual resolution. ref=%s", trade_ref
            )
            return

        try:
            # ── expiry date ───────────────────────────────────────────────────
            exp_str = row.get("futures_expiry") or ""
            try:
                exp_date = datetime.strptime(exp_str[:10], "%Y-%m-%d").date()
            except Exception:
                exp_date = contract["expiry_date"]
                log.warning("[PAPER_ST] Recovery: could not parse futures_expiry '%s' "
                            "— using active contract expiry %s", exp_str, exp_date)

            # ── entry datetime ────────────────────────────────────────────────
            if row.get("entry_time"):
                entry_time = datetime.fromisoformat(row["entry_time"])
            elif row.get("trade_date") and row.get("trade_time"):
                entry_time = datetime.fromisoformat(
                    f"{row['trade_date']}T{row['trade_time']}")
            else:
                entry_time = now_ist()
                log.warning("[PAPER_ST] Recovery: missing entry_time — using now()")

            # ── EMA values (optional — may be NULL or column absent) ──────────
            ema100_val = _safe_float(row.get("ema100_value"))
            ema200_val = _safe_float(row.get("ema200_value"))
            ema15_val  = _safe_float(row.get("ema15_value"))

            # ── Pending exit reason (carry-forward / offline-exit, schema v3) ──
            pending_exit_reason = row.get("pending_exit_reason") or None
            if pending_exit_reason:
                log.warning(
                    "[PAPER_ST] Recovery: position %s has a PENDING EXIT ('%s') "
                    "recorded before shutdown — will exit at the next valid price.",
                    trade_ref, pending_exit_reason,
                )

            ema_missing = ema100_val is None or ema200_val is None
            if ema_missing:
                log.warning(
                    "[PAPER_ST] Recovery: EMA values missing in DB row (old schema or NULL). "
                    "ref=%s | ema100=%s | ema200=%s",
                    trade_ref, ema100_val, ema200_val,
                )
                # Attempt live-indicator fallback — works if SIGNAL_ENGINE was
                # already warmed up (i.e. called from run() after _prime_signal_engine)
                try:
                    sig_status = SIGNAL_ENGINE.status()
                    ema100_val = ema100_val or _safe_float(sig_status.get("ema100_value"))
                    ema200_val = ema200_val or _safe_float(sig_status.get("ema200_value"))
                    if ema100_val or ema200_val:
                        log.info(
                            "[PAPER_ST] Recovery: EMA values reconstructed from live indicator — "
                            "ema100=%.2f ema200=%.2f",
                            ema100_val or 0.0, ema200_val or 0.0,
                        )
                    else:
                        log.warning(
                            "[PAPER_ST] Recovery: SIGNAL_ENGINE not yet warmed up — "
                            "EMA values will be None until first bar fires. "
                            "This is safe; position is recovered correctly."
                        )
                except Exception as sig_err:
                    log.warning("[PAPER_ST] Recovery: SIGNAL_ENGINE lookup failed: %s", sig_err)

            if ema_missing:
                log.info("[PAPER_ST] Recovery: Missing EMA values detected — "
                         "reconstructed using current indicator values (or None if not yet ready)")

            # ── Reconstruct STPosition ────────────────────────────────────────
            self.position = STPosition(
                trade_ref      = row["trade_ref"],
                trade_type     = row["trade_type"],
                entry_price    = float(row["entry_price"]),
                sl_price       = _safe_float(row.get("sl_price")) or 0.0,
                futures_symbol = row.get("futures_symbol") or contract["symbol"],
                futures_expiry = exp_date,
                futures_ikey   = contract["instrument_key"],
                lots           = int(row.get("lots") or 1),
                lot_size       = int(row.get("lot_size") or LOT_SIZE),
                margin         = _safe_float(row.get("margin")) or 0.0,
                entry_time     = entry_time,
                entry_date     = date.fromisoformat(row["trade_date"]),
                st_direction   = +1 if row["trade_type"] == "LONG" else -1,
                ema100_value   = ema100_val,
                ema200_value   = ema200_val,
                ema15_value    = ema15_val or ema100_val,
                pending_exit_reason = pending_exit_reason,
            )

            used_cap = _safe_float(row.get("used_capital"))
            if used_cap is None:
                margin_r = _safe_float(row.get("margin")) or 0.0
                lots_r   = int(row.get("lots") or 1)
                used_cap = margin_r * lots_r

            self.risk.capital_used   = used_cap
            self.risk.open_positions = 1

            log.info(
                "[PAPER_ST] Recovery successful: ref=%s | type=%s | entry=%.2f | sl=%.2f "
                "| lots=%d | ema100=%s | ema200=%s",
                self.position.trade_ref,
                self.position.trade_type,
                self.position.entry_price,
                self.position.sl_price,
                self.position.lots,
                f"{self.position.ema100_value:.2f}" if self.position.ema100_value else "None",
                f"{self.position.ema200_value:.2f}" if self.position.ema200_value else "None",
            )

        except Exception as e:
            # Recovery found an open row but failed to reconstruct — CRITICAL:
            # do NOT allow a new position to be opened automatically.
            self.position = None
            self._recovery_blocked = True
            log.exception(
                "[PAPER_ST] Recovery FAILED for ref=%s: %s", trade_ref, e
            )
            log.critical(
                "[PAPER_ST] Open position detected but recovery failed. "
                "Trading DISABLED until manual resolution. "
                "Fix the DB row or close the position manually, then restart. "
                "ref=%s", trade_ref
            )

    # ─── EMA backfill (deferred recovery) ────────────────────────────────────
    def _backfill_ema_if_needed(self):
        """
        Called at the start of each 5-min bar callback.
        If a recovered position has None EMA values (because SIGNAL_ENGINE
        wasn't warmed up at recovery time), try to fill them in now and
        persist back to the DB.  This is a one-shot action per restart.
        """
        with self._lock:
            pos = self.position
        if pos is None:
            return
        if pos.ema100_value is not None and pos.ema200_value is not None:
            return  # already complete — nothing to do

        try:
            sig_status = SIGNAL_ENGINE.status()
            ema100 = _safe_float(sig_status.get("ema100_value"))
            ema200 = _safe_float(sig_status.get("ema200_value"))
            if ema100 is None and ema200 is None:
                return  # indicators still warming — retry next bar

            with self._lock:
                pos.ema100_value = pos.ema100_value or ema100
                pos.ema200_value = pos.ema200_value or ema200
                pos.ema15_value  = pos.ema15_value  or ema100

            # Persist filled values back to DB
            with _pconn() as con:
                con.execute(
                    "UPDATE paper_trades_st SET ema100_value=?, ema200_value=?, ema15_value=? "
                    "WHERE trade_ref=? AND status='OPEN'",
                    (pos.ema100_value, pos.ema200_value, pos.ema15_value, pos.trade_ref),
                )
            log.info(
                "[PAPER_ST] EMA backfill complete for recovered position %s: "
                "ema100=%.2f ema200=%.2f",
                pos.trade_ref,
                pos.ema100_value or 0.0,
                pos.ema200_value or 0.0,
            )
        except Exception as e:
            log.warning("[PAPER_ST] EMA backfill failed (non-fatal): %s", e)

    # ─── Recovery status (used by dashboard) ─────────────────────────────────
    @property
    def is_recovery_blocked(self) -> bool:
        return self._recovery_blocked

    # ─── Futures LTP ──────────────────────────────────────────────────────────
    def _get_futures_ltp(self) -> tuple[float, float, float]:
        """Returns (ltp, buy_price, sell_price) for the active futures contract."""
        contract = FUTURES_MANAGER.get_active_contract()
        try:
            from auth import auth_headers
            resp = requests.get(
                f"{UPSTOX_BASE}/market-quote/ohlc",
                headers=auth_headers(),
                params={"instrument_key": contract["instrument_key"], "interval": "I1"},
                timeout=5,
            )
            if resp.status_code == 200:
                data  = resp.json().get("data", {})
                for v in data.values():
                    ltp = float(v.get("last_price", 0) or 0)
                    if ltp > 0:
                        spread = max(0.5, ltp * 0.001)
                        return ltp, ltp + spread, ltp - spread
        except Exception as e:
            log.debug("[PAPER_ST] LTP fetch error: %s", e)
        # Fallback: use last 5-min spot close (cached from CandleEngine callback)
        # as a proxy for futures LTP when REST quote endpoint is unavailable
        # (e.g. 403 / WS-only account without a registered static IP).
        with self._lock:
            ltp = self._last_spot_close
        if ltp > 0:
            spread = max(0.5, ltp * 0.001)
            return ltp, ltp + spread, ltp - spread
        return 0.0, 0.0, 0.0

    # ─── SL calculation ───────────────────────────────────────────────────────
    def _calc_sl(self, trade_type: str, entry_price: float) -> float:
        """Calculate stop-loss: SL_PERCENT of entry price, tick-aligned."""
        risk_amount = entry_price * SL_PERCENT
        if trade_type == "LONG":
            sl = entry_price - risk_amount
        else:
            sl = entry_price + risk_amount
        # Round to tick size
        sl = round(sl / SL_TICK_SIZE) * SL_TICK_SIZE
        return sl

    # ─── Entry ────────────────────────────────────────────────────────────────
    def _enter(self, signal: str, bar_ts: datetime):
        # ── Safety: block entry if recovery failed ────────────────────────────
        if self._recovery_blocked:
            log.critical(
                "[PAPER_ST] _enter() BLOCKED — an open position was detected in DB "
                "but recovery failed.  Trading is DISABLED until manual resolution. "
                "Close the orphaned position or fix the DB row, then restart."
            )
            return

        time.sleep(PAPER_EXEC_DELAY_MS / 1000.0)

        trade_type = "LONG" if signal == "BUY" else "SHORT"
        contract   = FUTURES_MANAGER.get_active_contract()

        ltp, ask, bid = self._get_futures_ltp()
        if ltp <= 0:
            log.warning("[PAPER_ST] Entry skipped — LTP unavailable")
            return

        fill_price = ask if trade_type == "LONG" else bid

        # Margin estimate for futures: MARGIN_PCT * price * lot_size
        lot_size = contract["lot_size"]
        margin_per_lot = MARGIN_PCT * fill_price * lot_size

        self.risk.reset_if_new_day()
        if self.risk.halted:
            return
        if self.risk.open_positions >= 1:
            return
        if margin_per_lot > self.risk.capital_free:
            log.warning("[PAPER_ST] Insufficient capital: need Rs%.0f, free Rs%.0f",
                        margin_per_lot, self.risk.capital_free)
            return

        # Lot sizing: floor(capital_free / margin_per_lot)
        lots           = max(1, math.floor(self.risk.capital_free / margin_per_lot))
        total_margin   = margin_per_lot * lots
        position_size  = lot_size * lots   # total contracts

        sl_price = self._calc_sl(trade_type, fill_price)

        trade_ref = f"S{now_ist().strftime('%Y%m%d%H%M%S')}"
        sig_status   = SIGNAL_ENGINE.status()
        ema100_val   = sig_status.get("ema100_value") or 0.0
        ema200_val   = sig_status.get("ema200_value") or 0.0
        ema15_val    = ema100_val   # backward-compat

        self.position = STPosition(
            trade_ref      = trade_ref,
            trade_type     = trade_type,
            entry_price    = fill_price,
            sl_price       = sl_price,
            futures_symbol = contract["symbol"],
            futures_expiry = contract["expiry_date"],
            futures_ikey   = contract["instrument_key"],
            lots           = lots,
            lot_size       = lot_size,
            margin         = margin_per_lot,
            entry_time     = bar_ts,
            entry_date     = bar_ts.date(),
            st_direction   = +1 if trade_type == "LONG" else -1,
            ema100_value   = ema100_val,
            ema200_value   = ema200_val,
            ema15_value    = ema15_val,
        )
        self.risk.open_positions += 1
        self.risk.capital_used   += total_margin

        with _pconn() as con:
            con.execute("""
                INSERT OR REPLACE INTO paper_trades_st
                (strategy_name,trade_ref,trade_date,trade_time,trade_type,
                 position_size,entry_price,sl_price,used_capital,
                 futures_symbol,futures_expiry,lot_size,lots,margin,
                 st_direction,ema100_value,ema200_value,ema15_value,status)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (STRATEGY_NAME, trade_ref,
                  bar_ts.strftime("%Y-%m-%d"), bar_ts.strftime("%H:%M:%S"),
                  trade_type, position_size, fill_price, sl_price, total_margin,
                  contract["symbol"], str(contract["expiry_date"]),
                  lot_size, lots, margin_per_lot,
                  SIGNAL_ENGINE.st.direction, ema100_val, ema200_val, ema15_val,
                  "OPEN"))

        log.info("[PAPER_ST] ENTRY %s | %s | Fill=Rs%.2f SL=Rs%.2f Lots=%d Margin=Rs%.0f",
                 trade_type, contract["symbol"], fill_price, sl_price, lots, total_margin)
        self._notify(
            f"📈 *[PAPER ST_EMA] {trade_type} ENTRY*\n"
            f"Symbol: {contract['symbol']} | Expiry: {contract['expiry_date']}\n"
            f"Entry: ₹{fill_price:.2f} | SL: ₹{sl_price:.2f}\n"
            f"Lots: {lots} | Margin: ₹{total_margin:,.0f}\n"
            f"EMA100(15m): {ema100_val:.2f} | EMA200(15m): {ema200_val:.2f}"
        )

    # ─── Exit ─────────────────────────────────────────────────────────────────
    def _exit(self, reason: str):
        pos = self.position
        if not pos:
            return

        time.sleep(PAPER_EXEC_DELAY_MS / 1000.0)

        ltp, ask, bid = self._get_futures_ltp()

        # ── Carry-forward guard ────────────────────────────────────────────────
        # If no real LTP is available (market closed, system was offline, WS/REST
        # down, etc.) we must NOT close the position at a fake price (this used to
        # fall back to pos.entry_price, which silently "closed" the trade at
        # break-even and let a fresh position be opened on the next signal).
        #
        # Instead, record the exit reason as PENDING and leave the position OPEN
        # (carry-forward). The position is re-checked — and exited at the real
        # price — on the very next tick / 5-min bar / restart once a valid LTP
        # becomes available.
        if ltp <= 0:
            if pos.pending_exit_reason != reason:
                pos.pending_exit_reason = reason
                with _pconn() as con:
                    con.execute(
                        "UPDATE paper_trades_st SET pending_exit_reason=? "                        "WHERE trade_ref=? AND status='OPEN'",
                        (reason, pos.trade_ref),
                    )
                log.warning(
                    "[PAPER_ST] Exit signal '%s' for %s could not be filled — "                    "no LTP available (market closed / offline). Position will "                    "CARRY FORWARD and exit at the next valid price.",
                    reason, pos.trade_ref,
                )
            else:
                log.debug("[PAPER_ST] Exit still pending (%s) for %s — LTP unavailable",
                          reason, pos.trade_ref)
            return

        # Exit: sell at bid (LONG exit), buy at ask (SHORT exit)
        fill_price = bid if pos.trade_type == "LONG" else ask

        if pos.trade_type == "LONG":
            pnl_pts = fill_price - pos.entry_price
        else:
            pnl_pts = pos.entry_price - fill_price

        pnl_inr = pnl_pts * pos.lot_size * pos.lots

        # Brokerage: flat ₹20 per order × 2 legs (entry + exit)
        brokerage = 20.0 * 2
        turnover  = (pos.entry_price + fill_price) * pos.lot_size * pos.lots
        stt       = 0.000125 * fill_price * pos.lot_size * pos.lots  # futures STT on sell-side
        exch_fee  = 0.000019 * turnover
        sebi      = turnover * (10 / 10_000_000)
        stamp     = 0.00002  * pos.entry_price * pos.lot_size * pos.lots
        gst       = 0.18 * (brokerage + exch_fee + sebi)
        total_charges = round(brokerage + stt + exch_fee + sebi + stamp + gst, 2)

        net_pnl = pnl_inr - total_charges

        self.risk.equity          += net_pnl
        self.risk.daily_pnl       += net_pnl
        self.risk.open_positions   = max(0, self.risk.open_positions - 1)
        self.risk.capital_used     = max(0, self.risk.capital_used - pos.margin * pos.lots)

        if self.risk.daily_pnl < -self.risk.daily_loss_limit:
            self.risk.halted = True
            log.critical("[PAPER_ST] Daily loss limit hit. HALTED.")

        pnl_pct = (pnl_pts / pos.entry_price * 100) if pos.entry_price else 0
        now_iso = now_ist().isoformat()

        with _pconn() as con:
            con.execute("""
                UPDATE paper_trades_st SET
                    exit_price=?,charges=?,pnl_points=?,pnl_inr=?,pnl_pct=?,
                    exit_reason=?,pending_exit_reason=NULL,status=?
                WHERE trade_ref=?
            """, (fill_price, total_charges,
                  round(pnl_pts, 4), round(net_pnl, 2), round(pnl_pct, 4),
                  reason, "CLOSED", pos.trade_ref))
            con.execute(
                "INSERT INTO paper_equity_st (timestamp,equity,daily_pnl,note) VALUES(?,?,?,?)",
                (now_iso, round(self.risk.equity, 2), round(self.risk.daily_pnl, 2), reason)
            )
            today = date.today().isoformat()
            row = con.execute("SELECT * FROM paper_daily_st WHERE trade_date=?",
                              (today,)).fetchone()
            if row:
                con.execute("""UPDATE paper_daily_st SET gross_pnl=?,trades=?,wins=?,losses=?
                    WHERE trade_date=?""",
                    (row["gross_pnl"] + net_pnl, row["trades"] + 1,
                     row["wins"] + (1 if net_pnl > 0 else 0),
                     row["losses"] + (1 if net_pnl <= 0 else 0), today))
            else:
                con.execute("INSERT INTO paper_daily_st VALUES(?,?,?,?,?)",
                    (today, net_pnl, 1, 1 if net_pnl > 0 else 0, 1 if net_pnl <= 0 else 0))

        log.info("[PAPER_ST] EXIT %s | %s | Pts=%.2f Charges=Rs%.2f Net=Rs%.2f | Equity=₹%.0f",
                 pos.trade_type, reason, pnl_pts, total_charges, net_pnl, self.risk.equity)
        self._notify(
            f"📉 *[PAPER ST_EMA] {pos.trade_type} EXIT* — _{reason}_\n"
            f"Entry: ₹{pos.entry_price:.2f} | Exit: ₹{fill_price:.2f}\n"
            f"Points: {pnl_pts:+.2f} | Net: ₹{net_pnl:+.2f} ({pnl_pct:+.2f}%)\n"
            f"Charges: ₹{total_charges:.2f} | Equity: ₹{self.risk.equity:,.0f}"
        )
        self.position = None

    # ─── Live P&L (for dashboard trade sheet) ─────────────────────────────────
    def get_unrealized_pnl(self) -> Optional[dict]:
        """
        Returns live mark-to-market info for the currently OPEN paper
        position, or None if there is no open position. Used by the
        dashboard's /api/tradesheet endpoint to show fluctuating live
        P&L for the OPEN row instead of a static "—".

        After market close: returns a carry_forward=True dict with the
        last known entry price so the dashboard can display the position
        as "Carry Forward" without crashing or showing "Error loading data".
        """
        with self._lock:
            pos = self.position
        if not pos:
            return None

        ltp, _ask, _bid = self._get_futures_ltp()
        market_closed = (ltp <= 0)

        if market_closed:
            # Market is closed or LTP unavailable — return carry-forward sentinel.
            # Use entry_price so the P&L shows as flat (0) rather than garbage.
            return {
                "trade_ref":     pos.trade_ref,
                "live_ltp":      None,
                "live_pnl":      None,
                "live_pnl_pct":  None,
                "carry_forward": True,
                "entry_price":   round(pos.entry_price, 2),
            }

        if pos.trade_type == "LONG":
            pnl_pts = ltp - pos.entry_price
        else:
            pnl_pts = pos.entry_price - ltp

        pnl_inr = pnl_pts * pos.lot_size * pos.lots
        pnl_pct = (pnl_pts / pos.entry_price * 100) if pos.entry_price else 0.0

        return {
            "trade_ref":     pos.trade_ref,
            "live_ltp":      round(ltp, 2),
            "live_pnl":      round(pnl_inr, 2),
            "live_pnl_pct":  round(pnl_pct, 4),
            "carry_forward": False,
        }

    # ─── SL tick monitoring ───────────────────────────────────────────────────
    def _check_sl_on_tick(self, ltp: float):
        pos = self.position
        if not pos or pos.sl_price <= 0:
            return
        triggered = (
            (pos.trade_type == "LONG"  and ltp <= pos.sl_price) or
            (pos.trade_type == "SHORT" and ltp >= pos.sl_price)
        )
        if triggered:
            log.warning("[PAPER_ST] SL triggered at %.2f (sl=%.2f)", ltp, pos.sl_price)
            self._exit(f"SL HIT @ {ltp:.2f}")

    # ─── Telegram ─────────────────────────────────────────────────────────────
    def _notify(self, msg: str):
        token   = os.getenv("TELEGRAM_BOT_TOKEN", "") or TELEGRAM_BOT_TOKEN
        chat_id = os.getenv("TELEGRAM_CHAT_ID",   "") or TELEGRAM_CHAT_ID
        def _send():
            if not token or not chat_id:
                log.info("[PAPER_ST][Tg] %s", msg.replace("\n", " | "))
                return
            try:
                requests.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json={"chat_id": chat_id, "text": msg, "parse_mode": "Markdown"},
                    timeout=5,
                )
            except Exception as e:
                log.debug("[PAPER_ST] Telegram error: %s", e)
        threading.Thread(target=_send, daemon=True, name="tg-paper-st").start()

    # ─── Main event loop ──────────────────────────────────────────────────────
    def run(self):
        global _RUNNING_TRADER_ST
        _RUNNING_TRADER_ST = self

        from auth import (get_valid_token, schedule_daily_relogin,
                          start_proactive_token_refresh, TOKEN_MANAGER)
        from risk_management import start_margin_background_refresh

        log.info("[PAPER_ST] ═══════════════════════════════════════════════════")
        log.info("[PAPER_ST] Starting SuperTrend + EMA paper trading engine v1.0")
        log.info("[PAPER_ST]   Strategy  : %s", STRATEGY_NAME)
        log.info("[PAPER_ST]   Indicators: SuperTrend(10,3) on 5-min | 100 EMA on 15-min")
        log.info("[PAPER_ST]   Instrument: NIFTY Spot (signal) → NIFTY Futures (execution)")
        log.info("[PAPER_ST] ═══════════════════════════════════════════════════")
        log.info("[PAPER_ST] Capital=Rs%.0f (50%% of assigned Rs%.0f)",
                 self.risk.starting_capital, self.risk.starting_capital * 2)

        _services_up = TOKEN_MANAGER.is_valid()
        if not _services_up:
            get_valid_token()
            schedule_daily_relogin(hour=8, minute=50)
            start_proactive_token_refresh()
            start_margin_background_refresh()
        else:
            log.info("[PAPER_ST] Auth/margin services already running")

        # Pre-fetch futures contract (validates connectivity)
        contract = FUTURES_MANAGER.get_active_contract()
        log.info("[PAPER_ST] Active futures: %s | Expiry=%s | Lot=%d",
                 contract["symbol"], contract["expiry_date"], contract["lot_size"])

        # ── Subscribe to 5-min candle close ───────────────────────────────────
        WARMUP_BARS = 200  # ST_PERIOD + EMA_15M_PERIOD * 3 (15-min bars need 3x 5-min bars)

        def _on_5min_close(candle: dict, closes: list):
            # Deferred EMA backfill for recovered positions with missing EMA values
            self._backfill_ema_if_needed()

            # Retry any exit that was deferred earlier because no LTP was
            # available (market closed / system offline). If a real LTP is
            # now available, this closes the position at the current price.
            with self._lock:
                pos = self.position
            if pos and pos.pending_exit_reason:
                self._exit(pos.pending_exit_reason)

            now_t  = now_ist().time()
            bar_ts = candle["ts"]
            bar_lbl = bar_ts.strftime("%H:%M")
            close   = candle["close"]
            high    = candle["high"]
            low     = candle["low"]

            # Cache latest spot close — used as a futures-LTP fallback proxy
            # in _get_futures_ltp() when the REST quote endpoint is blocked.
            with self._lock:
                self._last_spot_close = close

            if len(closes) < 10:
                log.info("[PAPER_ST] [%s] Collecting bars: %d", bar_lbl, len(closes))
                return

            # Determine current position state for signal engine
            with self._lock:
                pos = self.position
            cur_pos_state = None
            if pos:
                cur_pos_state = "LONG" if pos.trade_type == "LONG" else "SHORT"

            signal = SIGNAL_ENGINE.on_5min_bar(high, low, close, bar_ts, cur_pos_state)

            # ── Full per-bar log ─────────────────────────────────────────────
            st_status  = SIGNAL_ENGINE.status()
            st_dir_str = ("UP ↑" if st_status["st_direction"] == 1
                          else "DN ↓" if st_status["st_direction"] == -1
                          else "--")

            # EMA100 status (BUY filter)
            e100 = st_status.get("ema100_value")
            e100_str = f"{e100:.2f}" if e100 else "warming"
            e100_rel = (" ↑above" if (e100 and close > e100) else " ↓below") if e100 else ""

            # EMA200 status (SELL filter)
            e200 = st_status.get("ema200_value")
            e200_str = f"{e200:.2f}" if e200 else "warming"
            e200_rel = (" ↑above" if (e200 and close > e200) else " ↓below") if e200 else ""

            # Futures info
            fut_contract = FUTURES_MANAGER.get_active_contract()
            fut_ltp      = FUTURES_MANAGER.get_ltp()
            fut_ltp_str  = f"₹{fut_ltp:.2f}" if fut_ltp else "N/A"

            with self._lock:
                has_pos = self.position is not None

            # Is this a 15-min boundary bar? (every 3rd 5-min bar from 09:15)
            # Log EMA update marker when a new 15-min candle completes.
            is_15m_bar = (bar_ts.minute % 15 == 0)

            log.info(
                "[PAPER_ST] [%s] MODE=PAPER | SPOT=%.2f | FUT=%s LTP=%s | "                "ST=%s lower=%.2f upper=%.2f | "                "EMA100(15m)=%s%s | EMA200(15m)=%s%s | "                "Signal=%s | Position=%s%s",
                bar_lbl, close,
                fut_contract["symbol"], fut_ltp_str,
                st_dir_str,
                st_status.get("st_lower") or 0.0,
                st_status.get("st_upper") or 0.0,
                e100_str, e100_rel,
                e200_str, e200_rel,
                signal or "none",
                "OPEN(%s)" % self.position.trade_type if has_pos else "NONE",
                " [15m EMA updated]" if is_15m_bar else "",
            )

            if signal in ("EXIT_LONG", "EXIT_SHORT"):
                self._exit(f"ST REVERSAL ({signal})")
                return

            # CARRY-FORWARD: ST-EMA positions are held until a real ST-reversal
            # exit signal fires — never force-closed at 15:15 or on day
            # rollover. (Previously force-exited at 15:15; that branch has
            # been removed per the carry-forward requirement. The EMA
            # Straddle strategy's own 15:15 force-exit, in strategy.py /
            # paper_trading.py / live_trading.py, is untouched — this only
            # applies to ST-EMA.)

            if signal in ("BUY", "SELL") and not self.position:
                # GUARD: never enter on a non-trading day (Sat/Sun/NSE
                # holiday), even if a 5-min bar was produced (e.g. stale/
                # cached data).
                from trading_calendar import is_trading_day, trading_day_block_reason
                today_d = bar_ts.date() if hasattr(bar_ts, "date") else date.today()
                if not is_trading_day(today_d):
                    log.warning("[PAPER_ST] %s — no entry", trading_day_block_reason(today_d))
                    return
                self.risk.reset_if_new_day()
                if not self.risk.halted:
                    self._enter(signal, bar_ts)

        def _on_tick(ltp: float, ts: datetime):
            with self._lock:
                if ltp > 0:
                    self._last_spot_close = ltp
                pos = self.position
            if not pos:
                return
            if pos.pending_exit_reason:
                # A real price is available again — execute the deferred exit
                # immediately rather than waiting for the next 5-min close.
                self._exit(pos.pending_exit_reason)
                return
            self._check_sl_on_tick(ltp)

        # Clear any stale callbacks from a previously active strategy engine
        # so only SuperTrend+EMA callbacks fire on this candle engine instance.
        CANDLE_ENGINE.clear_strategy_callbacks()
        log.info("[PAPER_ST] Registered SuperTrend+EMA callbacks on CandleEngine")
        CANDLE_ENGINE.on_5min_close(_on_5min_close)
        CANDLE_ENGINE.on_tick_received(_on_tick)

        if not CANDLE_ENGINE._running:
            CANDLE_ENGINE.start_warmup()
            CANDLE_ENGINE.start()
        else:
            log.info("[PAPER_ST] CandleEngine already running")

        # ── Prime indicators from historical data ─────────────────────────────
        # SIGNAL_ENGINE needs:
        #   ST    : 10 bars minimum to initialize ATR
        #   EMA15 : 100 × 3 = 300 five-min bars to prime the 100-period 15-min EMA
        # The candle engine buffer contains today's completed 5-min bars + prior day.
        # If it has fewer than 300 bars, fetch more from REST to fill the gap.
        _prime_signal_engine(SIGNAL_ENGINE)

        # ── Post-recovery exit check ───────────────────────────────────────────
        # A recovered position may need to exit immediately on restart:
        #   1. An exit signal could not be filled before shutdown and was left
        #      as "pending" (see _exit) — retry it now with a fresh LTP.
        #   2. The SuperTrend direction may have already reversed against the
        #      open position using bars that closed WHILE the system was
        #      offline (now folded into the warmed-up indicator state above).
        #      In that case the exit signal "happened" while offline — mark it
        #      pending and exit now at the current price.
        with self._lock:
            pos = self.position
        if pos and not self._recovery_blocked:
            if not pos.pending_exit_reason:
                st_status = SIGNAL_ENGINE.status()
                cur_dir = st_status.get("st_direction")
                reversed_long  = (pos.trade_type == "LONG"  and cur_dir == -1)
                reversed_short = (pos.trade_type == "SHORT" and cur_dir == +1)
                if reversed_long or reversed_short:
                    pos.pending_exit_reason = "ST REVERSAL (WHILE OFFLINE)"
                    with _pconn() as con:
                        con.execute(
                            "UPDATE paper_trades_st SET pending_exit_reason=? "                            "WHERE trade_ref=? AND status='OPEN'",
                            (pos.pending_exit_reason, pos.trade_ref),
                        )
                    log.warning(
                        "[PAPER_ST] Recovered position %s: SuperTrend already "                        "reversed while offline — exit signal pending, will exit "                        "at current price.", pos.trade_ref,
                    )
            if pos.pending_exit_reason:
                self._exit(pos.pending_exit_reason)

        self._notify(
            f"🚀 *Paper Trading Started — {STRATEGY_NAME}*\n"
            f"Capital: ₹{self.risk.starting_capital:,.0f}\n"
            f"Futures: {contract['symbol']} (expires {contract['expiry_date']})"
        )

        try:
            # MULTI-STRATEGY: read this strategy's own engine slot so a stop
            # request for ema_straddle does not affect this (st_ema) loop.
            from dashboard_server import ENGINES
            engine_slot = ENGINES["st_ema"]
        except ImportError:
            engine_slot = {"running": True}

        log.info("[PAPER_ST] Running (event-driven). Waiting for 5-min candle closes…")
        while engine_slot.get("running", True):
            time.sleep(5)
            # Auto-roll futures check (every hour)
            if FUTURES_MANAGER.is_rolling():
                new_contract = FUTURES_MANAGER.get_active_contract(force_refresh=True)
                log.info("[PAPER_ST] Futures rollover detected → %s", new_contract["symbol"])

        CANDLE_ENGINE.stop()
        log.info("[PAPER_ST] Engine stopped")


def get_running_trader() -> Optional[PaperTraderST]:
    return _RUNNING_TRADER_ST