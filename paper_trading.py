# -*- coding: utf-8 -*-
"""
PAPER TRADING ENGINE v4.0 — Full Live Trading Parity
=====================================================
Changes from v3.0:
  1. CANDLE_ENGINE: uses same 5-min candle event as live (not REST polling).
     Paper signals fire at same < 100ms boundary as live.
  2. BID/ASK SLIPPAGE: fetches bid/ask from market-quote/ohlc.
     BUY at ask, SELL at bid. Falls back to 0.1% dynamic spread.
  3. REAL CHARGES: calls calculate_brokerage_and_charges() same as live.
  4. CORRECT LOT SIZING: uses capital_free (not total equity); floor division.
  5. SPAN MARGIN: calls get_real_margin_from_upstox() same as live.
  6. SL SIMULATION: calculates SL levels; triggers on tick crossing;
     fills at next available price (not exact SL) — mirrors SL-M behaviour.
  7. EXECUTION DELAY: 50-150ms simulated realistic delay.
  8. PAPER CAPITAL TYPO FIXED: was 5_000_0000 (₹5cr), now 5_000_000 (₹50L).
  9. POSITION RECOVERY: paper DB survives process restart.
 10. NON-BLOCKING Telegram in background thread.

Strategy logic: UNCHANGED (same EMA entry/exit as live).
"""

import os, time, logging, math, sqlite3, json, threading, concurrent.futures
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
    UPSTOX_BASE, INDEX_TOKEN, LOG_DIR, BASE_DIR,
    EMA_BUY_SHORT, EMA_BUY_LONG, EMA_SELL_SHORT, EMA_SELL_LONG,
    LOT_SIZE, STRIKE_STEP, STRIKE_OFFSET_BUY, STRIKE_OFFSET_SELL,
    MARGIN_PCT, MARGIN_MULTIPLIER,
    MAX_DAILY_LOSS, MAX_OPEN_POSITIONS,
    TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
    PAPER_STARTING_CAPITAL, PAPER_EXEC_DELAY_MS,
    SL_PERCENT, SL_TICK_SIZE,
)
from strategy import (
    compute_live_emas, is_buy_entry, is_sell_entry,
    check_exit_reason, calc_strike,
)
from risk_management import (
    calculate_brokerage_and_charges_safe,
    get_real_margin_from_upstox, calculate_margin_estimate,
)
from candle_engine import CANDLE_ENGINE

log = logging.getLogger("paper")

PAPER_DB     = os.path.join(BASE_DIR, "data", "paper_trades.db")
WARMUP_BARS  = max(EMA_BUY_LONG, EMA_SELL_LONG) + 5
MARKET_OPEN  = dtime(9, 15)
TRADE_START  = dtime(9, 30)
FORCE_EXIT   = dtime(15, 15)
MARKET_CLOSE = dtime(15, 30)

_RUNNING_TRADER = None

# ─── DB schema ────────────────────────────────────────────────────────────────
PAPER_SCHEMA = """
CREATE TABLE IF NOT EXISTS paper_trades (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_ref       TEXT UNIQUE,
    trade_type      TEXT,
    entry_time      TEXT,
    exit_time       TEXT,
    expiry          TEXT,
    strike          INTEGER,
    ce_entry_price  REAL,
    pe_entry_price  REAL,
    ce_exit_price   REAL,
    pe_exit_price   REAL,
    lots            INTEGER,
    lot_size        INTEGER,
    margin          REAL,
    pnl_points      REAL,
    pnl_inr         REAL,
    pnl_pct         REAL,
    rom_pct         REAL,
    exit_reason     TEXT,
    ema_signal      TEXT,
    status          TEXT,
    ce_sl           REAL,
    pe_sl           REAL
);
CREATE TABLE IF NOT EXISTS paper_equity (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT, equity REAL, daily_pnl REAL, note TEXT
);
CREATE TABLE IF NOT EXISTS paper_daily (
    trade_date TEXT PRIMARY KEY,
    gross_pnl REAL, trades INTEGER, wins INTEGER, losses INTEGER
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


def _init_paper_db():
    with _pconn() as con:
        con.executescript(PAPER_SCHEMA)
        # ── Schema migration: add columns introduced after initial DB creation ──
        # ALTER TABLE ADD COLUMN is safe to call even if the column already exists
        # on newer SQLite (3.37+), but older versions error out — so we check first.
        existing = {row[1] for row in con.execute("PRAGMA table_info(paper_trades)").fetchall()}
        for col, typedef in [("ce_sl", "REAL DEFAULT 0.0"),
                              ("pe_sl", "REAL DEFAULT 0.0")]:
            if col not in existing:
                con.execute(f"ALTER TABLE paper_trades ADD COLUMN {col} {typedef}")
                log.info("[PAPER] DB migration: added column '%s' to paper_trades", col)
    log.info("[PAPER] DB ready: %s", PAPER_DB)


# ─── Data classes ─────────────────────────────────────────────────────────────
@dataclass
class PaperPosition:
    trade_ref:    str
    trade_type:   str
    strike:       int
    expiry_str:   str
    ce_entry:     float
    pe_entry:     float
    margin:       float
    ema_signal:   str
    entry_time:   datetime
    entry_date:   date
    ce_key:       str
    pe_key:       str
    lots:         int   = 1
    ce_sl:        float = 0.0   # SL trigger price
    pe_sl:        float = 0.0
    sl_triggered: bool  = False


@dataclass
class PaperRisk:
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
    def capital_free(self):
        """Available capital for new positions (not total equity)."""
        return max(0.0, self.equity - self.capital_used)

    @property
    def daily_loss_limit(self):
        return self.starting_capital * MAX_DAILY_LOSS


# ══════════════════════════════════════════════════════════════════════════════
# PAPER TRADER
# ══════════════════════════════════════════════════════════════════════════════

class PaperTrader:
    def __init__(self, starting_capital: float = PAPER_STARTING_CAPITAL):
        self.risk         = PaperRisk(starting_capital=starting_capital)
        self.position: Optional[PaperPosition] = None
        self._ik_cache: dict = {}
        self._lock    = threading.Lock()
        self.expiry_str = os.environ.get("EXPIRY_STR", "")
        _init_paper_db()
        self._recover_open_position()

    # ─── Recovery ─────────────────────────────────────────────────────────────
    def _recover_open_position(self):
        """Recover open position from DB on restart."""
        try:
            with _pconn() as con:
                row = con.execute(
                    "SELECT * FROM paper_trades WHERE status='OPEN' ORDER BY entry_time DESC LIMIT 1"
                ).fetchone()
            if not row:
                return
            row = dict(row)
            log.warning("[PAPER] Recovering open position: %s", row["trade_ref"])
            ce_key = self._resolve_instrument_key(row["strike"], "CE")
            pe_key = self._resolve_instrument_key(row["strike"], "PE")
            self.position = PaperPosition(
                trade_ref  = row["trade_ref"],   trade_type = row["trade_type"],
                strike     = row["strike"],       expiry_str = row["expiry"],
                ce_entry   = row["ce_entry_price"], pe_entry = row["pe_entry_price"],
                margin     = row["margin"],       ema_signal = row.get("ema_signal", ""),
                entry_time = datetime.fromisoformat(row["entry_time"]),
                entry_date = datetime.fromisoformat(row["entry_time"]).date(),
                ce_key     = ce_key, pe_key = pe_key,
                lots       = row.get("lots", 1),
                ce_sl      = row.get("ce_sl", 0.0) or 0.0,
                pe_sl      = row.get("pe_sl", 0.0) or 0.0,
            )
            self.risk.capital_used = row["margin"] * row.get("lots", 1)
            self.risk.open_positions = 1
        except Exception as e:
            log.warning("[PAPER] Position recovery failed: %s", e)

    # ─── Expiry ───────────────────────────────────────────────────────────────
    def _auto_expiry(self) -> str:
        env = os.environ.get("EXPIRY_STR", "")
        if env:
            return env
        try:
            from auth import auth_headers
            resp = requests.get(
                f"{UPSTOX_BASE}/option/contract",
                headers=auth_headers(),
                params={"instrument_key": "NSE_INDEX|Nifty 50"},
                timeout=10,
            )
            resp.raise_for_status()
            contracts = resp.json().get("data", [])
            today     = datetime.today().date()
            monthly   = sorted(set(
                datetime.strptime(c["expiry"], "%Y-%m-%d").date()
                for c in contracts
                if not c.get("weekly", True) and c.get("name", "").upper() == "NIFTY"
            ))
            upcoming = [d for d in monthly if d >= today]
            if not upcoming:
                raise RuntimeError("No upcoming monthly expiries")
            chosen = upcoming[0]
            result = chosen.strftime("%Y-%m-%d")
            log.info("[PAPER] Auto-detected expiry: %s", result)
            return result
        except Exception as e:
            raise RuntimeError(f"Cannot auto-detect expiry: {e}")

    # ─── Instrument key resolution ────────────────────────────────────────────
    def _resolve_instrument_key(self, strike: int, option_type: str) -> str:
        from auth import auth_headers
        cache_key = (strike, option_type)
        if cache_key in self._ik_cache:
            return self._ik_cache[cache_key]
        try:
            resp = requests.get(
                f"{UPSTOX_BASE}/option/contract",
                headers=auth_headers(),
                params={"instrument_key": "NSE_INDEX|Nifty 50", "expiry_date": self.expiry_str},
                timeout=10,
            )
            resp.raise_for_status()
            for c in resp.json().get("data", []):
                s = int(c.get("strike_price", 0))
                t = c.get("instrument_type", "").upper()
                k = c.get("instrument_key", "")
                if s and t and k:
                    self._ik_cache[(s, t)] = k
        except Exception as e:
            log.warning("[PAPER] instrument key resolution failed: %s", e)
        return self._ik_cache.get(cache_key, f"NSE_FO|UNRESOLVED|{strike}|{option_type}")

    # ─── LTP + Bid/Ask ────────────────────────────────────────────────────────
    def _get_ltp_with_spread(self, instrument_key: str) -> tuple[float, float, float]:
        """Returns (ltp, bid, ask). Uses market-quote/ohlc for depth; falls back to spread."""
        from auth import auth_headers
        try:
            resp = requests.get(
                f"{UPSTOX_BASE}/market-quote/ohlc",
                headers=auth_headers(),
                params={"instrument_key": instrument_key, "interval": "I1"},
                timeout=5,
            )
            if resp.status_code == 200:
                data = resp.json().get("data", {})
                key  = list(data.keys())[0] if data else ""
                if key:
                    d    = data[key]
                    ltp  = float(d.get("last_price") or d.get("close") or 0)
                    bids = (d.get("depth") or {}).get("buy", [{}])
                    asks = (d.get("depth") or {}).get("sell", [{}])
                    bid  = float(bids[0].get("price", 0)) if bids else 0.0
                    ask  = float(asks[0].get("price", 0)) if asks else 0.0
                    if bid > 0 and ask > 0:
                        return ltp, bid, ask
                    spread = max(0.05, ltp * 0.001)
                    return ltp, ltp - spread, ltp + spread
        except Exception:
            pass
        # LTP-only fallback
        try:
            resp = requests.get(
                f"{UPSTOX_BASE}/market-quote/ltp",
                headers=auth_headers(),
                params={"instrument_key": instrument_key}, timeout=5,
            )
            resp.raise_for_status()
            data = resp.json()["data"]
            ltp  = float(list(data.values())[0]["last_price"])
            spread = max(0.05, ltp * 0.001)
            return ltp, ltp - spread, ltp + spread
        except Exception as e:
            log.warning("[PAPER] LTP fetch failed for %s: %s", instrument_key, e)
            return 0.0, 0.0, 0.0

    def _sim_fill(self, ltp: float, bid: float, ask: float, side: str) -> float:
        """BUY at ask, SELL at bid (taker — pays spread)."""
        if side == "BUY":
            fill = ask if ask > 0 else (ltp + max(0.05, ltp * 0.001))
        else:
            fill = bid if bid > 0 else (ltp - max(0.05, ltp * 0.001))
        return max(fill, 0.05)

    def _get_fills_parallel(self, ce_key: str, pe_key: str,
                             t_type: str) -> tuple[float, float]:
        """Fetch CE and PE fills (bid/ask) in parallel."""
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            fut_ce = ex.submit(self._get_ltp_with_spread, ce_key)
            fut_pe = ex.submit(self._get_ltp_with_spread, pe_key)
            ce_ltp, ce_bid, ce_ask = fut_ce.result()
            pe_ltp, pe_bid, pe_ask = fut_pe.result()

        if t_type == "BUY":
            ce_fill = self._sim_fill(ce_ltp, ce_bid, ce_ask, "BUY")
            pe_fill = self._sim_fill(pe_ltp, pe_bid, pe_ask, "SELL")
        else:
            ce_fill = self._sim_fill(ce_ltp, ce_bid, ce_ask, "SELL")
            pe_fill = self._sim_fill(pe_ltp, pe_bid, pe_ask, "BUY")

        return ce_fill, pe_fill

    # ─── SL calculation ───────────────────────────────────────────────────────
    def _calc_sl(self, t_type: str, ce_entry: float, pe_entry: float,
                 available_capital: float) -> tuple[float, float]:
        """Same formula as live execution.py calculate_sl_prices()."""
        risk_cap     = available_capital * SL_PERCENT
        total_pts    = risk_cap / LOT_SIZE if LOT_SIZE > 0 else 0
        total_weight = ce_entry + pe_entry
        if total_weight <= 0:
            return 0.0, 0.0
        ce_pts = total_pts * (ce_entry / total_weight)
        pe_pts = total_pts * (pe_entry / total_weight)

        def _tick(p):
            return max(math.floor(p / SL_TICK_SIZE) * SL_TICK_SIZE, SL_TICK_SIZE)

        if t_type == "BUY":
            return _tick(ce_entry - ce_pts), _tick(pe_entry + pe_pts)
        else:
            return _tick(ce_entry + ce_pts), _tick(pe_entry - pe_pts)

    # ─── SL check on tick ─────────────────────────────────────────────────────
    def _check_sl_on_tick(self, ltp: float):
        """Called on every tick while position open. Simulates SL-M trigger."""
        pos = self.position
        if not pos or pos.sl_triggered:
            return
        if pos.ce_sl <= 0 and pos.pe_sl <= 0:
            return

        triggered = False
        if pos.trade_type == "BUY":
            if pos.ce_sl > 0 and ltp <= pos.ce_sl: triggered = True
            if pos.pe_sl > 0 and ltp >= pos.pe_sl: triggered = True
        else:
            if pos.ce_sl > 0 and ltp >= pos.ce_sl: triggered = True
            if pos.pe_sl > 0 and ltp <= pos.pe_sl: triggered = True

        if triggered:
            pos.sl_triggered = True
            log.info("[PAPER] SL triggered at %.2f (ce_sl=%.2f pe_sl=%.2f)",
                     ltp, pos.ce_sl, pos.pe_sl)
            self._exit("SL-M TRIGGERED")

    # ─── Entry ────────────────────────────────────────────────────────────────
    def _enter(self, t_type: str, price: float, bar_date: date):
        time.sleep(PAPER_EXEC_DELAY_MS / 1000.0)   # realistic delay

        strike = calc_strike(price, t_type)
        ce_key = self._resolve_instrument_key(strike, "CE")
        pe_key = self._resolve_instrument_key(strike, "PE")

        ce_fill, pe_fill = self._get_fills_parallel(ce_key, pe_key, t_type)
        if ce_fill <= 0 or pe_fill <= 0:
            log.warning("[PAPER] Entry skipped — LTP unavailable")
            return

        # Margin (SPAN preferred, estimate fallback)
        margin_estimate = max(
            MARGIN_PCT * price * LOT_SIZE,
            (ce_fill + pe_fill) * LOT_SIZE * MARGIN_MULTIPLIER
        )
        try:
            real_margin = get_real_margin_from_upstox(
                strike, self.expiry_str, ce_fill, pe_fill, t_type,
                ce_instrument_key=ce_key, pe_instrument_key=pe_key,
            )
            margin = real_margin if (real_margin and real_margin > 0) else margin_estimate
        except Exception:
            margin = margin_estimate

        self.risk.reset_if_new_day()
        if self.risk.halted:
            return
        if self.risk.open_positions >= MAX_OPEN_POSITIONS:
            return
        if margin > self.risk.capital_free:
            log.warning("[PAPER] Insufficient capital: need Rs%.0f, free Rs%.0f",
                        margin, self.risk.capital_free)
            return

        # Lot sizing: floor(capital_free / margin) — same as live
        lots = max(1, math.floor(self.risk.capital_free / margin))
        total_margin = margin * lots
        if total_margin > self.risk.capital_free:
            lots = max(1, math.floor(self.risk.capital_free / margin))
            total_margin = margin * lots

        ce_sl, pe_sl = self._calc_sl(t_type, ce_fill, pe_fill, self.risk.capital_free)

        trade_ref = f"P{now_ist().strftime('%Y%m%d%H%M%S')}"
        ema_sig   = (
            f"{EMA_BUY_SHORT}-{EMA_BUY_LONG}" if t_type == "BUY"
            else f"{EMA_SELL_SHORT}-{EMA_SELL_LONG}"
        )

        self.position = PaperPosition(
            trade_ref=trade_ref, trade_type=t_type, strike=strike,
            expiry_str=self.expiry_str, ce_entry=ce_fill, pe_entry=pe_fill,
            margin=margin, ema_signal=ema_sig,
            entry_time=now_ist(), entry_date=bar_date,
            ce_key=ce_key, pe_key=pe_key, lots=lots,
            ce_sl=ce_sl, pe_sl=pe_sl,
        )
        self.risk.open_positions += 1
        self.risk.capital_used   += total_margin

        with _pconn() as con:
            con.execute("""
                INSERT OR REPLACE INTO paper_trades
                (trade_ref,trade_type,entry_time,expiry,strike,
                 ce_entry_price,pe_entry_price,lots,lot_size,margin,ema_signal,
                 status,ce_sl,pe_sl)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (trade_ref, t_type, now_ist().isoformat(), self.expiry_str, strike,
                  ce_fill, pe_fill, lots, LOT_SIZE, margin, ema_sig,
                  "OPEN", ce_sl, pe_sl))

        log.info("[PAPER] ENTRY %s | Strike=%d CE=Rs%.2f PE=Rs%.2f Lots=%d "
                 "Margin=₹%.0f CE_SL=%.2f PE_SL=%.2f",
                 t_type, strike, ce_fill, pe_fill, lots, total_margin, ce_sl, pe_sl)
        self._notify(
            f" *[PAPER] {t_type} ENTRY*\n"
            f"Strike: {strike} | Expiry: {self.expiry_str}\n"
            f"CE: ₹{ce_fill:.2f} (ask) | PE: ₹{pe_fill:.2f} (bid)\n"
            f"Lots: {lots} | Margin: ₹{total_margin:,.0f}\n"
            f"CE SL: ₹{ce_sl:.2f} | PE SL: ₹{pe_sl:.2f}"
        )

    # ─── Exit ─────────────────────────────────────────────────────────────────
    def _exit(self, reason: str):
        pos = self.position
        if not pos:
            return

        time.sleep(PAPER_EXEC_DELAY_MS / 1000.0)

        # Exit fills: reverse direction for slippage
        try:
            if pos.trade_type == "BUY":
                ce_fill, pe_fill = self._get_fills_parallel(pos.ce_key, pos.pe_key, "SELL")
            else:
                ce_fill, pe_fill = self._get_fills_parallel(pos.ce_key, pos.pe_key, "BUY")
        except Exception:
            ce_fill, pe_fill = pos.ce_entry, pos.pe_entry

        if ce_fill <= 0: ce_fill = pos.ce_entry
        if pe_fill <= 0: pe_fill = pos.pe_entry

        lots = pos.lots
        if pos.trade_type == "BUY":
            pnl_pts = (ce_fill - pos.ce_entry) - (pe_fill - pos.pe_entry)
        else:
            pnl_pts = -(ce_fill - pos.ce_entry) + (pe_fill - pos.pe_entry)

        pnl_inr = pnl_pts * LOT_SIZE * lots
        pnl_pct = (pnl_pts / (pos.ce_entry + pos.pe_entry) * 100
                   if (pos.ce_entry + pos.pe_entry) else 0)
        rom_pct = (pnl_inr / (pos.margin * lots) * 100) if pos.margin else 0

        # Full real charges (same function as live)
        charges = calculate_brokerage_and_charges_safe(
            pos.ce_entry, pos.pe_entry, ce_fill, pe_fill, LOT_SIZE * lots
        )
        net_pnl = pnl_inr - charges["total_charges"]

        self.risk.equity          += net_pnl
        self.risk.daily_pnl       += net_pnl
        self.risk.open_positions   = max(0, self.risk.open_positions - 1)
        self.risk.capital_used     = max(0, self.risk.capital_used - pos.margin * lots)

        if self.risk.daily_pnl < -self.risk.daily_loss_limit:
            self.risk.halted = True
            log.critical("[PAPER] Daily loss limit hit: Rs%.0f. HALTED.", abs(self.risk.daily_pnl))

        now_iso = now_ist().isoformat()
        with _pconn() as con:
            con.execute("""
                UPDATE paper_trades SET
                    exit_time=?,ce_exit_price=?,pe_exit_price=?,
                    pnl_points=?,pnl_inr=?,pnl_pct=?,rom_pct=?,
                    exit_reason=?,status=?
                WHERE trade_ref=?
            """, (now_iso, ce_fill, pe_fill, round(pnl_pts,4), round(net_pnl,2),
                  round(pnl_pct,4), round(rom_pct,4), reason, "CLOSED", pos.trade_ref))
            con.execute(
                "INSERT INTO paper_equity (timestamp,equity,daily_pnl,note) VALUES(?,?,?,?)",
                (now_iso, round(self.risk.equity,2), round(self.risk.daily_pnl,2), reason)
            )
            today = date.today().isoformat()
            row = con.execute("SELECT * FROM paper_daily WHERE trade_date=?", (today,)).fetchone()
            if row:
                con.execute("""UPDATE paper_daily SET gross_pnl=?,trades=?,wins=?,losses=?
                    WHERE trade_date=?""",
                    (row["gross_pnl"]+net_pnl, row["trades"]+1,
                     row["wins"]+(1 if net_pnl>0 else 0),
                     row["losses"]+(1 if net_pnl<=0 else 0), today))
            else:
                con.execute("INSERT INTO paper_daily VALUES(?,?,?,?,?)",
                    (today, net_pnl, 1, 1 if net_pnl>0 else 0, 1 if net_pnl<=0 else 0))

        log.info("[PAPER] EXIT %s | %s | Lots=%d | Gross=Rs%.2f Charges=Rs%.2f Net=Rs%.2f "
                 "(%.2f%%) | Equity=₹%.0f",
                 pos.trade_type, reason, lots, pnl_inr,
                 charges["total_charges"], net_pnl, pnl_pct, self.risk.equity)
        self._notify(
            f" *[PAPER] {pos.trade_type} EXIT* — _{reason}_\n"
            f"CE: ₹{ce_fill:.2f} | PE: ₹{pe_fill:.2f}\n"
            f"Lots: {lots} | Gross: ₹{pnl_inr:+.2f}\n"
            f"Charges: ₹{charges['total_charges']:.2f} | Net: ₹{net_pnl:+.2f} ({pnl_pct:+.2f}%)\n"
            f"Equity: ₹{self.risk.equity:,.0f}"
        )
        self.position = None

    # ─── Telegram (non-blocking) ──────────────────────────────────────────────
    def _notify(self, msg: str):
        token   = os.getenv("TELEGRAM_BOT_TOKEN", "") or TELEGRAM_BOT_TOKEN
        chat_id = os.getenv("TELEGRAM_CHAT_ID",   "") or TELEGRAM_CHAT_ID
        def _send():
            if not token or not chat_id:
                log.info("[PAPER][Tg] %s", msg.replace("\n", " | "))
                return
            try:
                requests.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json={"chat_id": chat_id, "text": msg, "parse_mode": "Markdown"},
                    timeout=5,
                )
            except Exception as e:
                log.debug("[PAPER] Telegram error: %s", e)
        threading.Thread(target=_send, daemon=True, name="tg-paper").start()

    # ─── Main run (event-driven via CANDLE_ENGINE) ────────────────────────────
    def run(self):
        global _RUNNING_TRADER
        _RUNNING_TRADER = self

        from auth import (get_valid_token, schedule_daily_relogin,
                          start_proactive_token_refresh, TOKEN_MANAGER)
        from risk_management import start_margin_background_refresh

        log.info("[PAPER] ═══════════════════════════════════════════════════")
        log.info("[PAPER] Starting EMA Straddle paper trading engine v4.0")
        log.info("[PAPER]   Strategy : EMA Straddle (EMA crossover | NIFTY Options)")
        log.info("[PAPER]   Indicators: EMA%d/%d (buy) | EMA%d/%d (sell) | 5-min",
                 EMA_BUY_SHORT, EMA_BUY_LONG, EMA_SELL_SHORT, EMA_SELL_LONG)
        log.info("[PAPER] ═══════════════════════════════════════════════════")

        # Guard: if running inside dashboard mode, auth/margin/candle services
        # were already started by run_dashboard() in main.py. Starting them again
        # creates duplicate scheduler threads, double Telegram login messages,
        # and double margin refresh loops. Only init services if not already live.
        _services_already_up = TOKEN_MANAGER.is_valid()
        if not _services_already_up:
            get_valid_token()
            schedule_daily_relogin(hour=8, minute=50)
            start_proactive_token_refresh()
            start_margin_background_refresh()
        else:
            log.info("[PAPER] Auth/margin services already running — skipping re-init")

        if not self.expiry_str:
            self.expiry_str = self._auto_expiry()
        log.info("[PAPER] Expiry=%s | Capital=Rs%.0f", self.expiry_str, self.risk.starting_capital)

        # ── Subscribe to 5-min candle close (same as live) ────────────────────
        def _on_5min_close(candle: dict, closes: list):
            now_t  = now_ist().time()
            now_d  = now_ist().date()
            price  = candle["close"]
            bar_lbl = candle["ts"].strftime("%H:%M")

            if len(closes) < WARMUP_BARS + 1:
                log.info("[PAPER] [%s] EMA warmup: %d/%d bars",
                         bar_lbl, len(closes), WARMUP_BARS + 1)
                return
            try:
                emas_now  = compute_live_emas(closes)
                emas_prev = compute_live_emas(closes[:-1])
            except Exception as e:
                log.warning("[PAPER] [%s] EMA compute error: %s", bar_lbl, e)
                return

            # Log EMA values every bar so you can verify signal logic in CMD
            log.info(
                "[PAPER][EMA_Straddle] [%s] Price=%.2f | BUY-EMAs: %d=%.2f %d=%.2f"
                " | SELL-EMAs: %d=%.2f %d=%.2f",
                bar_lbl, price,
                EMA_BUY_SHORT,  emas_now.get(f"EMA_{EMA_BUY_SHORT}",  float("nan")),
                EMA_BUY_LONG,   emas_now.get(f"EMA_{EMA_BUY_LONG}",   float("nan")),
                EMA_SELL_SHORT, emas_now.get(f"EMA_{EMA_SELL_SHORT}", float("nan")),
                EMA_SELL_LONG,  emas_now.get(f"EMA_{EMA_SELL_LONG}",  float("nan")),
            )

            import math as _m
            with self._lock:
                pos = self.position
            if pos:
                reason = check_exit_reason(
                    pos.trade_type, emas_now, now_t, pos.entry_date, now_d
                )
                if reason:
                    log.info("[PAPER] [%s] EXIT signal: %s", bar_lbl, reason)
                    self._exit(reason)
                    return
                else:
                    log.info("[PAPER] [%s] Position held — no exit condition", bar_lbl)

            with self._lock:
                pos = self.position
            if not pos and TRADE_START <= now_t < FORCE_EXIT:
                # GUARD: never enter on a non-trading day (Sat/Sun/NSE holiday),
                # even if the candle engine produced a bar (e.g. stale/cached
                # data). This is the actual fix for entries firing on holidays.
                from trading_calendar import is_trading_day, trading_day_block_reason
                if not is_trading_day(now_d):
                    log.warning("[PAPER] [%s] %s — no entry", bar_lbl,
                                trading_day_block_reason(now_d))
                    return
                self.risk.reset_if_new_day()
                if self.risk.halted:
                    log.warning("[PAPER] [%s] Risk halted — no entry", bar_lbl)
                    return
                all_valid = not any(
                    _m.isnan(v) for v in list(emas_now.values()) + list(emas_prev.values())
                )
                if not all_valid:
                    log.warning("[PAPER] [%s] NaN in EMAs — skipping", bar_lbl)
                    return
                t_type = None
                if is_buy_entry(emas_now, emas_prev):    t_type = "BUY"
                elif is_sell_entry(emas_now, emas_prev): t_type = "SELL"
                if t_type:
                    log.info("[PAPER] [%s] %s ENTRY signal | Price=%.2f",
                             bar_lbl, t_type, price)
                    self._enter(t_type, price, now_d)
                else:
                    log.info("[PAPER] [%s] No crossover — no signal", bar_lbl)
            elif not pos:
                log.info("[PAPER] [%s] Outside trading hours (%s) — no entry", bar_lbl, now_t)

        # Subscribe to tick for SL monitoring (same as live broker-side SL)
        def _on_tick(ltp: float, ts: datetime):
            with self._lock:
                if self.position and not self.position.sl_triggered:
                    self._check_sl_on_tick(ltp)

        # Clear any stale callbacks from a previously active strategy engine
        # so only EMA Straddle callbacks fire on this candle engine instance.
        CANDLE_ENGINE.clear_strategy_callbacks()
        log.info("[PAPER] Registered EMA Straddle callbacks on CandleEngine")
        CANDLE_ENGINE.on_5min_close(_on_5min_close)
        CANDLE_ENGINE.on_tick_received(_on_tick)

        # Historical warmup + start — only if not already running (dashboard mode
        # already called start_warmup() + start() in main.py run_dashboard()).
        if not CANDLE_ENGINE._running:
            CANDLE_ENGINE.start_warmup()
            CANDLE_ENGINE.start()
        else:
            log.info("[PAPER] CandleEngine already running — skipping re-start")

        self._notify(
            f" *Paper Trading Started v4.0*\n"
            f"Capital: ₹{self.risk.starting_capital:,.0f}\n"
            f"Expiry: {self.expiry_str}"
        )

        try:
            # MULTI-STRATEGY: read this strategy's own engine slot so a stop
            # request for st_ema does not affect this (ema_straddle) loop.
            from dashboard_server import ENGINES
            engine_slot = ENGINES["ema_straddle"]
        except ImportError:
            engine_slot = {"running": True}

        log.info("[PAPER] Running (event-driven). Waiting for 5-min candle closes…")
        while engine_slot.get("running", True):
            time.sleep(5)

        CANDLE_ENGINE.stop()
        log.info("[PAPER] Engine stopped")

    def report(self):
        with _pconn() as con:
            row = con.execute("""
                SELECT COUNT(*) as total,
                       SUM(CASE WHEN pnl_inr>0 THEN 1 ELSE 0 END) as wins,
                       SUM(pnl_inr) as total_pnl, AVG(pnl_inr) as avg_pnl
                FROM paper_trades WHERE status='CLOSED'
            """).fetchone()
        if row:
            log.info("[PAPER] Total=%d Wins=%d PnL=Rs%.2f Avg=Rs%.2f",
                     row["total"] or 0, row["wins"] or 0,
                     row["total_pnl"] or 0, row["avg_pnl"] or 0)