# -*- coding: utf-8 -*-
"""
LIVE TRADING ENGINE — SuperTrend + EMA Strategy  v1.0
======================================================
Mirrors live_trading.py architecture for full parity.
Instrument   : NIFTY Futures (auto-rollover)
Capital      : 50% of DEPLOYED_CAPITAL
Trade DB     : live_trades_st_ema.db
"""

import os, re, time, logging, math, sqlite3, threading
from datetime import datetime, date, time as dtime, timedelta, timezone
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
    UPSTOX_BASE, LOG_DIR, BASE_DIR, LOT_SIZE,
    MARGIN_PCT, MAX_DAILY_LOSS, DEPLOYED_CAPITAL,
    TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
    HEARTBEAT_INTERVAL_MIN,
)
from strategy_manager import get_strategy_capital, get_strategy_db_path
from strategy_st_ema import (
    SIGNAL_ENGINE, FUTURES_MANAGER,
    TRADE_START, FORCE_EXIT, STRATEGY_ID, STRATEGY_NAME,
)
from risk_management import (
    start_margin_background_refresh, get_available_margin,
    calculate_brokerage_and_charges_safe,
)
from candle_engine import CANDLE_ENGINE

log = logging.getLogger("live_st_ema")

LIVE_DB = get_strategy_db_path(STRATEGY_ID, "live")

LIVE_SCHEMA_ST = """
CREATE TABLE IF NOT EXISTS live_trades_st (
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
    order_id_entry  TEXT,
    order_id_exit   TEXT,
    st_direction    TEXT,
    ema100_value    REAL,
    ema200_value    REAL,
    ema15_value     REAL,
    status          TEXT
);
CREATE TABLE IF NOT EXISTS live_equity_st (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT,
    equity    REAL,
    daily_pnl REAL,
    note      TEXT
);
CREATE TABLE IF NOT EXISTS live_daily_st (
    trade_date TEXT PRIMARY KEY,
    gross_pnl  REAL,
    trades     INTEGER,
    wins       INTEGER,
    losses     INTEGER
);
"""

_RUNNING_LIVE_ST: Optional["LiveTraderST"] = None


@contextmanager
def _lconn():
    os.makedirs(os.path.dirname(LIVE_DB), exist_ok=True)
    con = sqlite3.connect(LIVE_DB, timeout=5.0)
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
    ema200_value / ema15_value / exit_reason / st_direction / order_id_entry
    were added to the schema), those new columns are silently never added,
    and any INSERT referencing them fails with:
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
                log.info("[LIVE_ST] [DB MIGRATION] Added missing column %s.%s (%s)",
                         table, col_name, col_type)
            except sqlite3.OperationalError as e:
                log.warning("[LIVE_ST] [DB MIGRATION] Could not add column %s.%s: %s",
                             table, col_name, e)


def _init_live_db_st():
    with _lconn() as con:
        con.executescript(LIVE_SCHEMA_ST)
        _migrate_table_columns(con, LIVE_SCHEMA_ST)
    log.info("[LIVE_ST] DB ready: %s", LIVE_DB)


@dataclass
class LiveSTPosition:
    """
    Represents one open live-trade position.

    Schema-version design
    ---------------------
    Fields added after the initial release (ema100_value, ema200_value,
    ema15_value) are Optional with a default of None so that old DB rows
    missing those columns or having NULL values can be recovered without
    raising TypeError.  The ``__post_init__`` syncs ema15_value from
    ema100_value for backward-compat code.

    Adding future fields: always use  Optional[<type>] = None  so that
    recovery never breaks due to a missing positional argument.
    """
    # ── Required / always-present fields ─────────────────────────────────────
    trade_ref:      str
    trade_type:     str
    entry_price:    float
    sl_price:       float
    futures_symbol: str
    futures_expiry: date
    futures_ikey:   str
    lots:           int
    lot_size:       int
    margin:         float
    entry_time:     datetime
    entry_date:     date

    # ── Fields with non-None defaults (present since v1) ─────────────────────
    order_id_entry: str = ""
    st_direction:   int = 0
    sl_order_id:    str = ""

    # ── Optional fields (added in schema v2 — may be absent in old rows) ─────
    ema100_value:   Optional[float] = None
    ema200_value:   Optional[float] = None
    ema15_value:    Optional[float] = None

    def __post_init__(self):
        # Keep ema15_value in sync with ema100_value for backward-compat code.
        if self.ema15_value is None and self.ema100_value is not None:
            self.ema15_value = self.ema100_value


@dataclass
class LiveSTRisk:
    capital:      float
    equity:       float = 0.0
    daily_pnl:    float = 0.0
    daily_date:   date  = field(default_factory=date.today)
    open_pos:     int   = 0
    capital_used: float = 0.0
    halted:       bool  = False

    def __post_init__(self):
        self.equity = self.capital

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
        return self.capital * MAX_DAILY_LOSS


def _safe_float(value) -> Optional[float]:
    """
    Convert a DB value to float safely, returning None for NULL / None /
    invalid values.  Prevents TypeError / ValueError from corrupt or
    missing DB columns during position recovery.
    """
    if value is None:
        return None
    try:
        f = float(value)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


class LiveTraderST:
    def __init__(self, assigned_capital: float = DEPLOYED_CAPITAL):
        strategy_capital = get_strategy_capital(assigned_capital)
        self.risk     = LiveSTRisk(capital=strategy_capital)
        self.position: Optional[LiveSTPosition] = None
        self._lock    = threading.Lock()
        self._last_spot_close: float = 0.0
        # Safety flag: set True when an open DB row is found but reconstruction
        # fails.  _enter() checks this before placing any real order, preventing
        # a duplicate live position from being opened.
        self._recovery_blocked: bool = False
        SIGNAL_ENGINE.reset()
        _init_live_db_st()
        self._recover_open_position()

    def _recover_open_position(self):
        """
        Safely recover an open live position from the SQLite DB after restart.

        LIVE TRADING RECOVERY — EXTRA CAUTION
        ──────────────────────────────────────
        In live trading, an unrecovered position means:
          • A real open futures position exists at the broker.
          • The engine doesn't know about it.
          • If a new signal fires, it could DOUBLE the exposure.

        Therefore this method is MORE conservative than the paper equivalent:
          1. Any DB read failure → _recovery_blocked = True immediately.
          2. Any reconstruction failure → _recovery_blocked = True.
          3. On block: Telegram alert is sent so the trader knows immediately.
          4. SL order ID is recovered so _cancel_sl_order() works on exit.
          5. EMA values are optional (same schema-v2 tolerance as paper engine).
        """
        # ── Step 1: look for an OPEN row ──────────────────────────────────────
        try:
            with _lconn() as con:
                row = con.execute(
                    "SELECT * FROM live_trades_st WHERE status='OPEN' ORDER BY id DESC LIMIT 1"
                ).fetchone()
        except Exception as db_err:
            log.error("[LIVE_ST] Recovery DB read failed: %s", db_err)
            self._recovery_blocked = True
            log.critical(
                "[LIVE_ST] *** LIVE POSITION MAY EXIST — DB read failed. "
                "Trading DISABLED. Check broker position manually. Error: %s", db_err
            )
            self._notify(
                "🚨 *[LIVE ST_EMA] RECOVERY DB READ FAILED*\n"
                "An open position may exist at the broker but cannot be read from DB.\n"
                f"Trading is DISABLED. Resolve manually.\nError: `{db_err}`"
            )
            return

        if not row:
            log.debug("[LIVE_ST] No open position found in DB — starting fresh")
            return

        # ── Step 2: parse the row defensively ────────────────────────────────
        row = dict(row)
        trade_ref = row.get("trade_ref", "<unknown>")
        log.warning("[LIVE_ST] Recovering live position: %s", trade_ref)

        try:
            contract = FUTURES_MANAGER.get_active_contract()
        except Exception as fut_err:
            log.error("[LIVE_ST] Cannot fetch futures contract during recovery: %s", fut_err)
            self._recovery_blocked = True
            log.critical(
                "[LIVE_ST] *** LIVE POSITION DETECTED but recovery failed (contract fetch). "
                "Trading DISABLED. ref=%s", trade_ref
            )
            self._notify(
                "🚨 *[LIVE ST_EMA] RECOVERY FAILED — CONTRACT FETCH ERROR*\n"
                f"ref: `{trade_ref}`\n"
                "Trading is DISABLED. Close the open position manually, then restart."
            )
            return

        try:
            # ── expiry date ───────────────────────────────────────────────────
            exp_str = row.get("futures_expiry") or ""
            try:
                exp_date = datetime.strptime(exp_str[:10], "%Y-%m-%d").date()
            except Exception:
                exp_date = contract["expiry_date"]
                log.warning("[LIVE_ST] Recovery: could not parse futures_expiry '%s' "
                            "— using active contract expiry %s", exp_str, exp_date)

            # ── entry datetime ────────────────────────────────────────────────
            if row.get("entry_time"):
                entry_time = datetime.fromisoformat(row["entry_time"])
            elif row.get("trade_date") and row.get("trade_time"):
                entry_time = datetime.fromisoformat(
                    f"{row['trade_date']}T{row['trade_time']}")
            else:
                entry_time = now_ist()
                log.warning("[LIVE_ST] Recovery: missing entry_time — using now()")

            # ── EMA values (optional — may be NULL or column absent) ──────────
            ema100_val = _safe_float(row.get("ema100_value"))
            ema200_val = _safe_float(row.get("ema200_value"))
            ema15_val  = _safe_float(row.get("ema15_value"))

            ema_missing = ema100_val is None or ema200_val is None
            if ema_missing:
                log.warning(
                    "[LIVE_ST] Recovery: EMA values missing in DB row (old schema or NULL). "
                    "ref=%s | ema100=%s | ema200=%s",
                    trade_ref, ema100_val, ema200_val,
                )
                # Attempt live-indicator fallback
                try:
                    sig_status = SIGNAL_ENGINE.status()
                    ema100_val = ema100_val or _safe_float(sig_status.get("ema100_value"))
                    ema200_val = ema200_val or _safe_float(sig_status.get("ema200_value"))
                    if ema100_val or ema200_val:
                        log.info(
                            "[LIVE_ST] Recovery: EMA values reconstructed from live indicator — "
                            "ema100=%.2f ema200=%.2f",
                            ema100_val or 0.0, ema200_val or 0.0,
                        )
                    else:
                        log.warning(
                            "[LIVE_ST] Recovery: SIGNAL_ENGINE not yet warmed up — "
                            "EMA values will be None; backfill will run at first bar."
                        )
                except Exception as sig_err:
                    log.warning("[LIVE_ST] Recovery: SIGNAL_ENGINE lookup failed: %s", sig_err)

            # ── Reconstruct LiveSTPosition ────────────────────────────────────
            used_cap = _safe_float(row.get("used_capital"))
            if used_cap is None:
                used_cap = (_safe_float(row.get("margin")) or 0.0) * int(row.get("lots") or 1)

            self.position = LiveSTPosition(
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
                order_id_entry = row.get("order_id_entry") or "",
                st_direction   = int(row.get("st_direction") or (
                                     1 if row["trade_type"] == "LONG" else -1)),
                sl_order_id    = row.get("sl_order_id") or "",
                ema100_value   = ema100_val,
                ema200_value   = ema200_val,
                ema15_value    = ema15_val or ema100_val,
            )

            self.risk.capital_used = used_cap
            self.risk.open_pos     = 1

            log.info(
                "[LIVE_ST] Recovery successful: ref=%s | type=%s | entry=%.2f | sl=%.2f "
                "| lots=%d | sl_order=%s | ema100=%s | ema200=%s",
                self.position.trade_ref,
                self.position.trade_type,
                self.position.entry_price,
                self.position.sl_price,
                self.position.lots,
                self.position.sl_order_id or "none",
                f"{self.position.ema100_value:.2f}" if self.position.ema100_value else "None",
                f"{self.position.ema200_value:.2f}" if self.position.ema200_value else "None",
            )
            self._notify(
                f"♻️ *[LIVE ST_EMA] Position Recovered*\n"
                f"ref: `{self.position.trade_ref}`\n"
                f"Type: {self.position.trade_type} | Entry: ₹{self.position.entry_price:.2f}\n"
                f"SL: ₹{self.position.sl_price:.2f} | Lots: {self.position.lots}\n"
                f"SL Order: `{self.position.sl_order_id or 'none'}`"
            )

        except Exception as e:
            # Recovery found an open row but failed to reconstruct — CRITICAL.
            # Do NOT allow a new live order to be placed.
            self.position = None
            self._recovery_blocked = True
            log.exception(
                "[LIVE_ST] Recovery FAILED for ref=%s: %s", trade_ref, e
            )
            log.critical(
                "[LIVE_ST] *** LIVE POSITION DETECTED but recovery failed. "
                "Trading DISABLED. Close open position at broker manually, then restart. "
                "ref=%s", trade_ref
            )
            self._notify(
                "🚨 *[LIVE ST_EMA] RECOVERY FAILED — TRADING DISABLED*\n"
                f"ref: `{trade_ref}`\n"
                f"Error: `{e}`\n"
                "⚠️ An open position may exist at the broker.\n"
                "Close it manually, then restart the engine."
            )

    # ─── EMA backfill (deferred recovery) ────────────────────────────────────
    def _backfill_ema_if_needed(self):
        """
        Called at start of each 5-min bar.  If a recovered position has None
        EMA values (SIGNAL_ENGINE wasn't warm at recovery time), fills them
        now and persists to DB.  No-op once both values are set.
        """
        with self._lock:
            pos = self.position
        if pos is None:
            return
        if pos.ema100_value is not None and pos.ema200_value is not None:
            return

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

            with _lconn() as con:
                con.execute(
                    "UPDATE live_trades_st SET ema100_value=?, ema200_value=?, ema15_value=? "
                    "WHERE trade_ref=? AND status='OPEN'",
                    (pos.ema100_value, pos.ema200_value, pos.ema15_value, pos.trade_ref),
                )
            log.info(
                "[LIVE_ST] EMA backfill complete for recovered position %s: "
                "ema100=%.2f ema200=%.2f",
                pos.trade_ref,
                pos.ema100_value or 0.0,
                pos.ema200_value or 0.0,
            )
        except Exception as e:
            log.warning("[LIVE_ST] EMA backfill failed (non-fatal): %s", e)

    # ─── Recovery status (used by dashboard) ─────────────────────────────────
    @property
    def is_recovery_blocked(self) -> bool:
        return self._recovery_blocked

    def _place_market_order(self,
                            instrument_key: str,
                            qty: int,
                            txn_type: str,
                            tag: str = "ST_EMA") -> str:
        """Place a market order and return order_id."""
        from auth import auth_headers
        payload = {
            "quantity":         qty,
            "product":          "D",   # NRML for futures
            "validity":         "DAY",
            "price":            0,
            "tag":              tag,
            "instrument_token": instrument_key,
            "order_type":       "MARKET",
            "transaction_type": txn_type,
            "disclosed_quantity": 0,
            "trigger_price":    0,
            "is_amo":           False,
        }
        try:
            resp = requests.post(
                f"{UPSTOX_BASE}/order/place",
                headers=auth_headers(),
                json=payload,
                timeout=10,
            )
            if resp.status_code == 200:
                order_id = resp.json().get("data", {}).get("order_id", "")
                log.info("[LIVE_ST] Order placed: %s %s qty=%d → id=%s",
                         txn_type, instrument_key, qty, order_id)
                return order_id
            else:
                log.error("[LIVE_ST] Order failed HTTP%d: %s", resp.status_code, resp.text[:300])
                return ""
        except Exception as e:
            log.error("[LIVE_ST] Order exception: %s", e)
            return ""

    def _place_sl_order(self,
                        instrument_key: str,
                        qty: int,
                        txn_type: str,
                        trigger: float) -> str:
        """Place an SL-M order and return order_id."""
        from auth import auth_headers
        payload = {
            "quantity":         qty,
            "product":          "D",
            "validity":         "DAY",
            "price":            0,
            "tag":              "ST_EMA_SL",
            "instrument_token": instrument_key,
            "order_type":       "SL-M",
            "transaction_type": txn_type,
            "disclosed_quantity": 0,
            "trigger_price":    trigger,
            "is_amo":           False,
        }
        try:
            resp = requests.post(
                f"{UPSTOX_BASE}/order/place",
                headers=auth_headers(),
                json=payload,
                timeout=10,
            )
            if resp.status_code == 200:
                oid = resp.json().get("data", {}).get("order_id", "")
                log.info("[LIVE_ST] SL order placed: trigger=%.2f → id=%s", trigger, oid)
                return oid
        except Exception as e:
            log.warning("[LIVE_ST] SL order exception: %s", e)
        return ""

    def _cancel_sl_order(self):
        if not self.position or not self.position.sl_order_id:
            return
        from auth import auth_headers
        try:
            requests.delete(
                f"{UPSTOX_BASE}/order/{self.position.sl_order_id}",
                headers=auth_headers(),
                timeout=5,
            )
            log.info("[LIVE_ST] SL order cancelled: %s", self.position.sl_order_id)
        except Exception as e:
            log.warning("[LIVE_ST] SL cancel error: %s", e)

    def _get_ltp(self, instrument_key: str) -> float:
        from auth import auth_headers
        try:
            resp = requests.get(
                f"{UPSTOX_BASE}/market-quote/ltp",
                headers=auth_headers(),
                params={"instrument_key": instrument_key},
                timeout=5,
            )
            if resp.status_code == 200:
                for v in resp.json().get("data", {}).values():
                    ltp = float(v.get("last_price", 0) or 0)
                    if ltp > 0:
                        return ltp
        except Exception:
            pass

        # Fallback: use last 5-min spot close (cached from CandleEngine
        # callback) as a proxy when the REST quote endpoint is unavailable
        # (e.g. 403 / WS-only account without a registered static IP).
        with self._lock:
            spot = self._last_spot_close
        if spot > 0:
            log.debug("[LIVE_ST] LTP REST unavailable — using spot close proxy %.2f", spot)
            return spot
        return 0.0

    def _calc_sl(self, trade_type: str, entry_price: float) -> float:
        from config import SL_PERCENT, SL_TICK_SIZE
        risk_amt = entry_price * SL_PERCENT
        sl = entry_price - risk_amt if trade_type == "LONG" else entry_price + risk_amt
        return round(sl / SL_TICK_SIZE) * SL_TICK_SIZE

    def _enter(self, signal: str, bar_ts: datetime):
        # ── Safety: block ALL live orders if recovery failed ──────────────────
        if self._recovery_blocked:
            log.critical(
                "[LIVE_ST] _enter() BLOCKED — an open position was detected in DB "
                "but recovery failed.  A REAL position may exist at the broker. "
                "Trading is DISABLED until manual resolution."
            )
            return

        trade_type = "LONG" if signal == "BUY" else "SHORT"
        contract   = FUTURES_MANAGER.get_active_contract()
        txn        = "BUY" if trade_type == "LONG" else "SELL"

        ltp = self._get_ltp(contract["instrument_key"])
        if ltp <= 0:
            log.warning("[LIVE_ST] Entry skipped — LTP unavailable")
            return

        lot_size       = contract["lot_size"]
        margin_per_lot = MARGIN_PCT * ltp * lot_size
        available      = get_available_margin()
        effective_cap  = min(self.risk.capital_free, available)

        if margin_per_lot <= 0 or effective_cap < margin_per_lot:
            log.warning("[LIVE_ST] Insufficient capital/margin")
            return

        lots         = max(1, math.floor(effective_cap / margin_per_lot))
        qty          = lot_size * lots
        sl_price     = self._calc_sl(trade_type, ltp)
        total_margin = margin_per_lot * lots

        self.risk.reset_if_new_day()
        if self.risk.halted or self.risk.open_pos >= 1:
            return

        order_id = self._place_market_order(contract["instrument_key"], qty, txn)
        if not order_id:
            log.error("[LIVE_ST] Entry order failed — aborting")
            return

        # Get fill price after order
        time.sleep(0.3)
        fill = self._get_ltp(contract["instrument_key"]) or ltp

        # Place SL order
        sl_txn     = "SELL" if trade_type == "LONG" else "BUY"
        sl_oid     = self._place_sl_order(contract["instrument_key"], qty, sl_txn, sl_price)

        sig_status   = SIGNAL_ENGINE.status()
        ema100_val   = sig_status.get("ema100_value") or 0.0
        ema200_val   = sig_status.get("ema200_value") or 0.0
        trade_ref    = f"L{now_ist().strftime('%Y%m%d%H%M%S')}"

        self.position = LiveSTPosition(
            trade_ref      = trade_ref,
            trade_type     = trade_type,
            entry_price    = fill,
            sl_price       = sl_price,
            futures_symbol = contract["symbol"],
            futures_expiry = contract["expiry_date"],
            futures_ikey   = contract["instrument_key"],
            lots           = lots,
            lot_size       = lot_size,
            margin         = margin_per_lot,
            entry_time     = bar_ts,
            entry_date     = bar_ts.date(),
            order_id_entry = order_id,
            st_direction   = SIGNAL_ENGINE.st.direction or 0,
            ema100_value   = ema100_val,
            ema200_value   = ema200_val,
            ema15_value    = ema100_val,
            sl_order_id    = sl_oid,
        )
        self.risk.open_pos     += 1
        self.risk.capital_used += total_margin

        with _lconn() as con:
            con.execute("""
                INSERT OR REPLACE INTO live_trades_st
                (strategy_name,trade_ref,trade_date,trade_time,trade_type,
                 position_size,entry_price,sl_price,used_capital,
                 futures_symbol,futures_expiry,lot_size,lots,margin,
                 order_id_entry,st_direction,ema100_value,ema200_value,ema15_value,status)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (STRATEGY_NAME, trade_ref,
                  bar_ts.strftime("%Y-%m-%d"), bar_ts.strftime("%H:%M:%S"),
                  trade_type, qty, fill, sl_price, total_margin,
                  contract["symbol"], str(contract["expiry_date"]),
                  lot_size, lots, margin_per_lot, order_id,
                  SIGNAL_ENGINE.st.direction or 0,
                  ema100_val, ema200_val, ema100_val,
                  "OPEN"))

        log.info("[LIVE_ST] ENTRY %s | %s | Fill=Rs%.2f SL=Rs%.2f Lots=%d",
                 trade_type, contract["symbol"], fill, sl_price, lots)
        self._notify(
            f"🟢 *[LIVE ST_EMA] {trade_type} ENTRY*\n"
            f"Symbol: {contract['symbol']}\n"
            f"Fill: ₹{fill:.2f} | SL: ₹{sl_price:.2f}\n"
            f"Lots: {lots} | Capital used: ₹{total_margin:,.0f}"
        )

    def _exit(self, reason: str):
        pos = self.position
        if not pos:
            return

        self._cancel_sl_order()

        txn   = "SELL" if pos.trade_type == "LONG" else "BUY"
        qty   = pos.lot_size * pos.lots
        order_id = self._place_market_order(pos.futures_ikey, qty, txn)

        time.sleep(0.3)
        fill = self._get_ltp(pos.futures_ikey) or pos.entry_price

        if pos.trade_type == "LONG":
            pnl_pts = fill - pos.entry_price
        else:
            pnl_pts = pos.entry_price - fill

        pnl_inr = pnl_pts * pos.lot_size * pos.lots

        brokerage  = 20.0 * 2
        turnover   = (pos.entry_price + fill) * pos.lot_size * pos.lots
        stt        = 0.000125 * fill * pos.lot_size * pos.lots
        exch_fee   = 0.000019 * turnover
        sebi       = turnover * (10 / 10_000_000)
        stamp      = 0.00002  * pos.entry_price * pos.lot_size * pos.lots
        gst        = 0.18 * (brokerage + exch_fee + sebi)
        charges    = round(brokerage + stt + exch_fee + sebi + stamp + gst, 2)
        net_pnl    = pnl_inr - charges
        pnl_pct    = (pnl_pts / pos.entry_price * 100) if pos.entry_price else 0

        self.risk.equity          += net_pnl
        self.risk.daily_pnl       += net_pnl
        self.risk.open_pos         = max(0, self.risk.open_pos - 1)
        self.risk.capital_used     = max(0, self.risk.capital_used - pos.margin * pos.lots)

        if self.risk.daily_pnl < -self.risk.daily_loss_limit:
            self.risk.halted = True

        now_iso = now_ist().isoformat()
        with _lconn() as con:
            con.execute("""
                UPDATE live_trades_st SET
                    exit_price=?,charges=?,pnl_points=?,pnl_inr=?,pnl_pct=?,
                    exit_reason=?,order_id_exit=?,status=?
                WHERE trade_ref=?
            """, (fill, charges, round(pnl_pts, 4), round(net_pnl, 2), round(pnl_pct, 4),
                  reason, order_id, "CLOSED", pos.trade_ref))
            con.execute(
                "INSERT INTO live_equity_st (timestamp,equity,daily_pnl,note) VALUES(?,?,?,?)",
                (now_iso, round(self.risk.equity, 2), round(self.risk.daily_pnl, 2), reason)
            )
            today = date.today().isoformat()
            row = con.execute("SELECT * FROM live_daily_st WHERE trade_date=?",
                              (today,)).fetchone()
            if row:
                con.execute("""UPDATE live_daily_st SET gross_pnl=?,trades=?,wins=?,losses=?
                    WHERE trade_date=?""",
                    (row["gross_pnl"] + net_pnl, row["trades"] + 1,
                     row["wins"] + (1 if net_pnl > 0 else 0),
                     row["losses"] + (1 if net_pnl <= 0 else 0), today))
            else:
                con.execute("INSERT INTO live_daily_st VALUES(?,?,?,?,?)",
                    (today, net_pnl, 1, 1 if net_pnl > 0 else 0, 1 if net_pnl <= 0 else 0))

        log.info("[LIVE_ST] EXIT %s | %s | Net=Rs%.2f | Equity=₹%.0f",
                 pos.trade_type, reason, net_pnl, self.risk.equity)
        self._notify(
            f"🔴 *[LIVE ST_EMA] {pos.trade_type} EXIT* — _{reason}_\n"
            f"Entry: ₹{pos.entry_price:.2f} | Exit: ₹{fill:.2f}\n"
            f"Net: ₹{net_pnl:+.2f} ({pnl_pct:+.2f}%) | Charges: ₹{charges:.2f}"
        )
        self.position = None

    # ─── Live P&L (for dashboard trade sheet) ─────────────────────────────────
    def get_unrealized_pnl(self) -> Optional[dict]:
        """
        Returns live mark-to-market info for the currently OPEN live
        position, or None if there is no open position. Used by the
        dashboard's /api/tradesheet endpoint to show fluctuating live
        P&L for the OPEN row instead of a static "—".
        """
        with self._lock:
            pos = self.position
        if not pos:
            return None

        ltp = self._get_ltp(pos.futures_ikey)
        if ltp <= 0:
            ltp = pos.entry_price  # last resort: show flat P&L rather than nothing

        if pos.trade_type == "LONG":
            pnl_pts = ltp - pos.entry_price
        else:
            pnl_pts = pos.entry_price - ltp

        pnl_inr = pnl_pts * pos.lot_size * pos.lots
        pnl_pct = (pnl_pts / pos.entry_price * 100) if pos.entry_price else 0.0

        return {
            "trade_ref":    pos.trade_ref,
            "live_ltp":     round(ltp, 2),
            "live_pnl":     round(pnl_inr, 2),
            "live_pnl_pct": round(pnl_pct, 4),
        }

    def _notify(self, msg: str):
        token   = os.getenv("TELEGRAM_BOT_TOKEN", "") or TELEGRAM_BOT_TOKEN
        chat_id = os.getenv("TELEGRAM_CHAT_ID",   "") or TELEGRAM_CHAT_ID
        def _send():
            if not token or not chat_id:
                log.info("[LIVE_ST][Tg] %s", msg.replace("\n", " | "))
                return
            try:
                requests.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json={"chat_id": chat_id, "text": msg, "parse_mode": "Markdown"},
                    timeout=5,
                )
            except Exception:
                pass
        threading.Thread(target=_send, daemon=True, name="tg-live-st").start()

    def run(self):
        global _RUNNING_LIVE_ST
        _RUNNING_LIVE_ST = self

        from auth import (get_valid_token, schedule_daily_relogin,
                          start_proactive_token_refresh, TOKEN_MANAGER)
        from risk_management import start_margin_background_refresh

        log.info("[LIVE_ST] Starting ST_EMA live trading engine v1.0")
        _services_up = TOKEN_MANAGER.is_valid()
        if not _services_up:
            get_valid_token()
            schedule_daily_relogin(hour=8, minute=50)
            start_proactive_token_refresh()
            start_margin_background_refresh()
        else:
            log.info("[LIVE_ST] Services already running")

        contract = FUTURES_MANAGER.get_active_contract()
        log.info("[LIVE_ST] Active: %s | Expiry=%s", contract["symbol"], contract["expiry_date"])

        def _on_5min_close(candle: dict, closes: list):
            # Deferred EMA backfill for recovered positions with missing EMA values
            self._backfill_ema_if_needed()

            now_t   = now_ist().time()
            bar_ts  = candle["ts"]
            bar_lbl = bar_ts.strftime("%H:%M")

            # Cache latest spot close — used as a futures-LTP fallback proxy
            # in _get_ltp() when the REST quote endpoint is blocked (403).
            with self._lock:
                self._last_spot_close = candle["close"]

            if len(closes) < 10:
                return

            with self._lock:
                pos = self.position
            cur_pos_state = None
            if pos:
                cur_pos_state = "LONG" if pos.trade_type == "LONG" else "SHORT"

            signal = SIGNAL_ENGINE.on_5min_bar(
                candle["high"], candle["low"], candle["close"], bar_ts, cur_pos_state
            )
            st_s    = SIGNAL_ENGINE.status()
            e100    = st_s.get("ema100_value")
            e200    = st_s.get("ema200_value")
            close_p = candle["close"]
            e100_str = f"{e100:.2f}" if e100 else "warming"
            e200_str = f"{e200:.2f}" if e200 else "warming"
            e100_rel = ("↑above" if (e100 and close_p > e100) else "↓below") if e100 else "warming"
            e200_rel = ("↑above" if (e200 and close_p > e200) else "↓below") if e200 else "warming"
            is_15m_bar = (bar_ts.minute % 15 == 0)
            fut_ltp = FUTURES_MANAGER.get_ltp()
            log.info(
                "[LIVE_ST] [%s] MODE=LIVE | SPOT=%.2f | FUT=%s LTP=%s | "                "ST=%s lower=%.2f upper=%.2f | "                "EMA100(15m)=%s %s | EMA200(15m)=%s %s | "                "Signal=%s%s",
                bar_lbl, close_p,
                FUTURES_MANAGER.get_active_contract()["symbol"],
                f"₹{fut_ltp:.2f}" if fut_ltp else "N/A",
                "UP ↑" if st_s["st_direction"] == 1 else "DN ↓",
                st_s.get("st_lower") or 0.0,
                st_s.get("st_upper") or 0.0,
                e100_str, e100_rel,
                e200_str, e200_rel,
                signal or "none",
                " [15m EMA updated]" if is_15m_bar else "",
            )

            if signal in ("EXIT_LONG", "EXIT_SHORT"):
                self._exit(f"ST REVERSAL")
                return

            # CARRY-FORWARD: ST-EMA positions are held until a real ST-reversal
            # exit signal fires — never force-closed at 15:15 or on day
            # rollover. (Previously force-exited at 15:15 and on next-day
            # rollover; both branches have been removed per the carry-forward
            # requirement. The EMA Straddle strategy's own 15:15 force-exit,
            # in strategy.py / paper_trading.py / live_trading.py, is
            # untouched — this only applies to ST-EMA.)

            if signal in ("BUY", "SELL") and not self.position:
                # GUARD: never enter on a non-trading day (Sat/Sun/NSE
                # holiday), even if a 5-min bar was produced (e.g. stale/
                # cached data).
                from trading_calendar import is_trading_day, trading_day_block_reason
                today_d = bar_ts.date() if hasattr(bar_ts, "date") else date.today()
                if not is_trading_day(today_d):
                    log.warning("[LIVE_ST] %s — no entry", trading_day_block_reason(today_d))
                    return
                self.risk.reset_if_new_day()
                if not self.risk.halted:
                    self._enter(signal, bar_ts)

        # Clear any stale callbacks from a previously active strategy engine.
        CANDLE_ENGINE.clear_strategy_callbacks()
        import logging as _lg
        _lg.getLogger("live_st").info("[LIVE_ST] Registered SuperTrend+EMA callbacks on CandleEngine")
        CANDLE_ENGINE.on_5min_close(_on_5min_close)

        if not CANDLE_ENGINE._running:
            CANDLE_ENGINE.start_warmup()
            CANDLE_ENGINE.start()
        else:
            log.info("[LIVE_ST] CandleEngine already running")

        # Prime indicators from historical data so EMA/ST are ready from
        # the very first live bar — and so that _recover_open_position()'s
        # live-indicator fallback has values to read at next restart.
        from paper_trading_st import _prime_signal_engine
        _prime_signal_engine(SIGNAL_ENGINE)

        # If recovery was blocked, warn loudly and send Telegram alert.
        if self._recovery_blocked:
            log.critical(
                "[LIVE_ST] *** ENGINE STARTED IN BLOCKED STATE *** "
                "An open live position could not be recovered. "
                "All new entries are disabled. Resolve manually."
            )

        self._notify(f"🟢 *LIVE {STRATEGY_NAME} Started*\nCapital: ₹{self.risk.capital:,.0f}"
                     + ("\n\n🚨 *WARNING: Recovery blocked — trading disabled!*"
                        if self._recovery_blocked else ""))

        try:
            # MULTI-STRATEGY: read this strategy's own engine slot so a stop
            # request for ema_straddle does not affect this (st_ema) loop.
            from dashboard_server import ENGINES
            engine_slot = ENGINES["st_ema"]
        except ImportError:
            engine_slot = {"running": True}

        while engine_slot.get("running", True):
            time.sleep(5)
            if FUTURES_MANAGER.is_rolling():
                new_c = FUTURES_MANAGER.get_active_contract(force_refresh=True)
                log.info("[LIVE_ST] Futures rolled → %s", new_c["symbol"])

        CANDLE_ENGINE.stop()
        log.info("[LIVE_ST] Engine stopped")


def get_running_live_trader() -> Optional[LiveTraderST]:
    return _RUNNING_LIVE_ST