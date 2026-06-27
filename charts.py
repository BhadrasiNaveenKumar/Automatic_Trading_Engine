# -*- coding: utf-8 -*-
"""
charts.py — NIFTY 50 Spot + Current-Month Futures Charts  (v1.0, ground-up rewrite)
=====================================================================================
Replaces the old `all_charts.py`. Everything chart-related lives in this single
file. The old file can be deleted once this is wired in.

WHAT THIS DOES
--------------
1. Maintains a small local SQLite database (1-minute OHLCV candles) for:
     - NIFTY 50 spot index   (NSE_INDEX|Nifty 50, from config.INDEX_TOKEN)
     - NIFTY current-month futures (auto-resolved + auto-rolled at expiry
       using Upstox's daily instrument master file)
   A background thread keeps this DB topped up (every ~20s while the market
   is open, every ~2 min otherwise). On first run it backfills ~10 trading
   days of 1-minute history so multi-day timeframes have context.

2. Serves resampled candles (1m / 5m / 15m / 30m / 60m) computed on the fly
   from the stored 1-minute data via pandas — no repeated Upstox calls for
   every timeframe switch.

3. Computes basic indicators server-side: EMA(25/33/21/39) — same periods the
   strategy uses for BUY/SELL crossovers — plus VWAP and RSI(14). BUY/SELL
   markers are derived from the EMA crossovers, same logic as before.

4. Renders a lightweight-charts (v4) UI: candlesticks + volume + EMA lines +
   VWAP + a small RSI pane, with a Spot/Futures toggle and a timeframe
   switcher (1m/5m/15m).

ZERO IMPACT ON TRADING LATENCY
-------------------------------
- The background updater is its own daemon thread, independent of the
  CandleEngine / WS tick thread used for live trading.
- All REST calls here use the shared `auth.auth_headers()` / token manager —
  no new auth flow, no extra login.
- All heavy lifting (resampling, indicators) happens server-side in Python;
  the browser only renders.

WIRING THIS IN (the ONE required change to existing files)
------------------------------------------------------------
In main.py, change:

    from all_charts import charts_app

to:

    from charts import charts_app

That's it — same blueprint name (`charts_app`), same url_prefix (`/charts`),
same `/charts/?embed=1` iframe URL used by index.html, so nothing else needs
to change. You can delete all_charts.py afterwards.

REQUIREMENTS ASSUMED FROM THE EXISTING PROJECT
------------------------------------------------
- config.INDEX_TOKEN   -> "NSE_INDEX|Nifty 50"
- config.UPSTOX_BASE   -> e.g. "https://api.upstox.com/v2"
- config.OUTPUT_DIR    -> a writable directory (used for the sqlite file;
                          falls back to ./chart_data next to this file)
- auth.auth_headers(), auth.load_tokens(), auth.is_valid()
- execution.get_spot_ltp()   (optional — used only to show a live LTP badge)
- pandas / numpy (already a dependency of candle_engine.py)
"""

import gzip
import json
import logging
import os
import sqlite3
import threading
import time
import urllib.parse
from datetime import date, datetime, timedelta, time as dtime, timezone

import requests
from flask import Blueprint, Response, jsonify, request

import pandas as pd
import numpy as np

log = logging.getLogger("charts")

charts_app = Blueprint("charts", __name__, url_prefix="/charts")


# ═══════════════════════════════════════════════════════════════════════════
# CONSTANTS
# ═══════════════════════════════════════════════════════════════════════════

# EMA periods — MUST match the strategy's BUY/SELL EMA crossover periods.
EMA_PERIODS = {"bs": 25, "bl": 33, "ss": 21, "sl": 39}
RSI_PERIOD  = 14

# Symbols tracked in the local DB
SYMBOLS = {
    "spot": {"db": "NIFTY_SPOT", "label": "NIFTY 50"},
    "fut":  {"db": "NIFTY_FUT",  "label": "NIFTY FUT"},
}

# Upstox daily instrument master (BOD file) — used to resolve the
# current-month NIFTY futures instrument_key and its expiry.
_INSTRUMENT_MASTER_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"

# Allowed resample timeframes (minutes)
ALLOWED_TF = (1, 5, 15, 30, 60)

# Backfill window for initial seed / after-hours refresh
BACKFILL_DAYS = 10


# ═══════════════════════════════════════════════════════════════════════════
# IST TIME HELPERS
# ═══════════════════════════════════════════════════════════════════════════

def _now_ist() -> datetime:
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Asia/Kolkata"))
    except Exception:
        return datetime.utcnow() + timedelta(hours=5, minutes=30)


def is_market_open() -> bool:
    now = _now_ist()
    if now.weekday() >= 5:
        return False
    t = now.time()
    return dtime(9, 15) <= t <= dtime(15, 30)


def is_market_closed() -> bool:
    now = _now_ist()
    if now.weekday() >= 5:
        return True
    t = now.time()
    if t < dtime(9, 0):
        return True
    if t > dtime(15, 30):
        return True
    return False


def _epoch(ts) -> int:
    """
    Convert a naive IST-wall-clock pandas Timestamp / datetime into an epoch
    second computed AS IF that wall-clock time were UTC. The frontend then
    renders it with UTC display, so the chart shows the correct IST time
    regardless of the browser's own timezone. (Same trick the old chart used.)
    """
    if isinstance(ts, pd.Timestamp):
        ts = ts.to_pydatetime()
    return int(datetime(ts.year, ts.month, ts.day, ts.hour, ts.minute,
                         ts.second, tzinfo=timezone.utc).timestamp())


_IST_TZ = timezone(timedelta(hours=5, minutes=30))


def _parse_expiry(expiry) -> date:
    """
    Parse an instrument-master 'expiry' field into a calendar date.

    Upstox's NSE.json.gz has been observed returning this field either as:
      - an ISO date string  "2026-07-30"
      - an ISO datetime string "2026-07-30T00:00:00.000Z"
      - an epoch timestamp in SECONDS  (10 digits, e.g. 1785263399)
      - an epoch timestamp in MILLISECONDS (13 digits)
    This handles all of the above, converting epoch timestamps to their
    IST calendar date.
    """
    # Numeric epoch (int/float, or a string of pure digits)
    if isinstance(expiry, (int, float)) or (isinstance(expiry, str) and expiry.strip().isdigit()):
        ts = float(expiry)
        if ts > 1e12:       # milliseconds
            ts /= 1000.0
        return datetime.fromtimestamp(ts, tz=_IST_TZ).date()

    # ISO date / datetime string
    s = str(expiry).strip()
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d").date()
    except ValueError:
        # Last resort: try full ISO parse
        return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(_IST_TZ).date()


# ═══════════════════════════════════════════════════════════════════════════
# SQLITE STORAGE
# ═══════════════════════════════════════════════════════════════════════════

def _data_dir() -> str:
    try:
        from config import OUTPUT_DIR
        d = OUTPUT_DIR
    except Exception:
        d = os.path.join(os.path.dirname(os.path.abspath(__file__)), "chart_data")
    os.makedirs(d, exist_ok=True)
    return d


DB_PATH = os.path.join(_data_dir(), "chart_data.db")

_DB_LOCK = threading.Lock()
_conn = sqlite3.connect(DB_PATH, check_same_thread=False)
_conn.execute("PRAGMA journal_mode=WAL")
_conn.execute("""
    CREATE TABLE IF NOT EXISTS candles_1m (
        symbol TEXT NOT NULL,
        ts     TEXT NOT NULL,
        open   REAL, high REAL, low REAL, close REAL,
        volume INTEGER,
        PRIMARY KEY (symbol, ts)
    )
""")
_conn.execute("CREATE INDEX IF NOT EXISTS idx_candles_sym_ts ON candles_1m(symbol, ts)")
_conn.execute("""
    CREATE TABLE IF NOT EXISTS meta_kv (
        k TEXT PRIMARY KEY,
        v TEXT,
        updated_at TEXT
    )
""")
_conn.commit()


def _meta_get(k: str):
    row = _conn.execute("SELECT v FROM meta_kv WHERE k=?", (k,)).fetchone()
    if not row:
        return None
    try:
        return json.loads(row[0])
    except Exception:
        return None


def _meta_set(k: str, v) -> None:
    with _DB_LOCK:
        _conn.execute(
            "INSERT INTO meta_kv(k, v, updated_at) VALUES (?,?,?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_at=excluded.updated_at",
            (k, json.dumps(v), _now_ist().isoformat()),
        )
        _conn.commit()


def _store_candles(symbol_db: str, raw_candles: list) -> int:
    """Upsert a list of Upstox raw candles ([ts_iso, o, h, l, c, vol, ...]) for symbol_db."""
    if not raw_candles:
        return 0
    rows = []
    for c in raw_candles:
        try:
            dt = datetime.fromisoformat(c[0][:19])
            rows.append((
                symbol_db, dt.strftime("%Y-%m-%d %H:%M:%S"),
                float(c[1]), float(c[2]), float(c[3]), float(c[4]),
                int(c[5]) if len(c) > 5 else 0,
            ))
        except Exception:
            continue
    if not rows:
        return 0
    with _DB_LOCK:
        _conn.executemany(
            "INSERT INTO candles_1m(symbol, ts, open, high, low, close, volume) "
            "VALUES (?,?,?,?,?,?,?) "
            "ON CONFLICT(symbol, ts) DO UPDATE SET "
            "open=excluded.open, high=excluded.high, low=excluded.low, "
            "close=excluded.close, volume=excluded.volume",
            rows,
        )
        _conn.commit()
    return len(rows)


def _load_df(symbol_db: str, days: int = BACKFILL_DAYS):
    """
    Load stored 1-min candles for symbol_db as a pandas DataFrame indexed by ts.
    'days' is used only as a soft cutoff to keep memory bounded; if fewer rows
    exist (e.g. weekend / first run) all available rows are returned so the
    chart never appears blank when data really is stored.
    """
    cutoff = (date.today() - timedelta(days=max(days, BACKFILL_DAYS + 5))).strftime("%Y-%m-%d 00:00:00")
    with _DB_LOCK:
        rows = _conn.execute(
            "SELECT ts, open, high, low, close, volume FROM candles_1m "
            "WHERE symbol=? AND ts >= ? ORDER BY ts",
            (symbol_db, cutoff),
        ).fetchall()
    if not rows:
        # Fallback: grab whatever is stored regardless of date
        with _DB_LOCK:
            rows = _conn.execute(
                "SELECT ts, open, high, low, close, volume FROM candles_1m "
                "WHERE symbol=? ORDER BY ts DESC LIMIT 1500",
                (symbol_db,),
            ).fetchall()
        if not rows:
            return None
        rows = list(reversed(rows))
    df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
    df["ts"] = pd.to_datetime(df["ts"])
    df = df.set_index("ts")
    return df


# ═══════════════════════════════════════════════════════════════════════════
# AUTH / CONFIG HELPERS (lazy imports — keeps this file standalone-loadable)
# ═══════════════════════════════════════════════════════════════════════════

def _auth_ready() -> bool:
    try:
        from auth import load_tokens, is_valid
        return bool(is_valid(load_tokens()))
    except Exception:
        return False


def _hdrs() -> dict:
    from auth import auth_headers
    return auth_headers()


def _upstox_base() -> str:
    try:
        from config import UPSTOX_BASE
        return UPSTOX_BASE
    except Exception:
        return "https://api.upstox.com/v2"


def get_spot_instrument_key() -> str:
    try:
        from config import INDEX_TOKEN
        return INDEX_TOKEN
    except Exception:
        return "NSE_INDEX|Nifty 50"


# ═══════════════════════════════════════════════════════════════════════════
# CURRENT-MONTH FUTURES RESOLUTION (auto-roll on expiry)
# ═══════════════════════════════════════════════════════════════════════════

def _download_instrument_master() -> list:
    """Download + decompress the NSE BOD instrument master JSON."""
    headers = {"User-Agent": "Mozilla/5.0 (compatible; NiftyAlgoBot/1.0)"}
    resp = requests.get(_INSTRUMENT_MASTER_URL, headers=headers, timeout=60)
    resp.raise_for_status()
    raw = gzip.decompress(resp.content)
    return json.loads(raw)


def resolve_futures_contract(force: bool = False) -> dict:
    """
    Return {instrument_key, trading_symbol, expiry, resolved_date} for the
    NIFTY future that should be used as the "current month" contract.

    Rules:
      - Pick the NIFTY FUT (segment=NSE_FO) with the nearest expiry that is
        still >= today.
      - If today IS that contract's expiry date and it's after market close
        (15:30 IST), roll to the next contract — so the dashboard
        automatically shows next month's future from expiry evening onward.
      - Cached for 24h (cache key 'fut_contract'); re-resolved automatically
        once per calendar day, or immediately if force=True.
    """
    today = _now_ist().date()
    cached = _meta_get("fut_contract")
    if cached and not force and cached.get("resolved_date") == today.isoformat():
        return cached

    try:
        records = _download_instrument_master()
    except Exception as e:
        log.error("[charts] instrument master download failed: %s", e)
        return cached or {}

    def _is_nifty_fut(r):
        return (
            r.get("segment") == "NSE_FO"
            and r.get("instrument_type") == "FUT"
            and str(r.get("underlying_symbol", r.get("name", ""))).upper() == "NIFTY"
        )

    futs = [r for r in records if _is_nifty_fut(r)]
    if not futs:
        log.error("[charts] no NIFTY FUT contracts found in instrument master")
        return cached or {}

    def _exp_date(r):
        return _parse_expiry(r["expiry"])

    now = _now_ist()
    candidates = [r for r in futs if _exp_date(r) >= today]
    if not candidates:
        candidates = futs  # all expired? fall back to nearest-to-today anyway
    elif now.time() > dtime(15, 30):
        # If the nearest contract expires today and the market has closed,
        # roll forward to the next one.
        nearest = min(candidates, key=_exp_date)
        if _exp_date(nearest) == today:
            rolled = [r for r in candidates if _exp_date(r) > today]
            if rolled:
                candidates = rolled

    chosen = min(candidates, key=_exp_date)
    result = {
        "instrument_key": chosen["instrument_key"],
        "trading_symbol": chosen.get("trading_symbol") or chosen.get("tradingsymbol") or "",
        "expiry": _exp_date(chosen).isoformat(),
        "resolved_date": today.isoformat(),
    }
    _meta_set("fut_contract", result)
    log.info("[charts] current-month NIFTY future: %s (expiry %s, key=%s)",
             result["trading_symbol"], result["expiry"], result["instrument_key"])
    return result


def _ensure_futures_contract_current() -> dict:
    """
    Resolve the futures contract and, if it has CHANGED since last time
    (i.e. a rollover happened), wipe the cached NIFTY_FUT candles so the
    chart doesn't mix two different contracts' price series.
    """
    contract = resolve_futures_contract()
    if not contract:
        return {}
    last_key = _meta_get("fut_last_instrument")
    if last_key != contract["instrument_key"]:
        with _DB_LOCK:
            _conn.execute("DELETE FROM candles_1m WHERE symbol=?", (SYMBOLS["fut"]["db"],))
            _conn.commit()
        _meta_set("fut_last_instrument", contract["instrument_key"])
        log.info("[charts] futures contract rolled -> %s — cleared cached candles",
                 contract["trading_symbol"])
        _backfill(SYMBOLS["fut"]["db"], contract["instrument_key"], days=BACKFILL_DAYS)
    return contract


# ═══════════════════════════════════════════════════════════════════════════
# UPSTOX CANDLE FETCHING
# ═══════════════════════════════════════════════════════════════════════════

def _fetch_intraday_1min(instrument_key: str) -> list:
    encoded = urllib.parse.quote(instrument_key, safe="")
    url = f"{_upstox_base()}/historical-candle/intraday/{encoded}/1minute"
    try:
        resp = requests.get(url, headers=_hdrs(), timeout=10)
        if resp.status_code != 200:
            log.warning("[charts] intraday %s -> HTTP %d", instrument_key, resp.status_code)
            return []
        return resp.json().get("data", {}).get("candles", [])
    except Exception as e:
        log.warning("[charts] intraday fetch failed for %s: %s", instrument_key, e)
        return []


def _fetch_historical_1min(instrument_key: str, from_d: date, to_d: date) -> list:
    encoded = urllib.parse.quote(instrument_key, safe="")
    url = (f"{_upstox_base()}/historical-candle/{encoded}/1minute"
           f"/{to_d.isoformat()}/{from_d.isoformat()}")
    try:
        resp = requests.get(url, headers=_hdrs(), timeout=25)
        if resp.status_code != 200:
            log.warning("[charts] historical %s -> HTTP %d: %s",
                        instrument_key, resp.status_code, resp.text[:150])
            return []
        return resp.json().get("data", {}).get("candles", [])
    except Exception as e:
        log.warning("[charts] historical fetch failed for %s: %s", instrument_key, e)
        return []


def _backfill(symbol_db: str, instrument_key: str, days: int = BACKFILL_DAYS) -> int:
    to_d = date.today()
    from_d = to_d - timedelta(days=days)
    raw = _fetch_historical_1min(instrument_key, from_d, to_d)
    n = _store_candles(symbol_db, raw)
    # Historical endpoint excludes "today" while the market is open — top it
    # up with intraday candles too so today's partial session is included.
    if is_market_open():
        n += _store_candles(symbol_db, _fetch_intraday_1min(instrument_key))
    log.info("[charts] backfill %s: %d candles stored", symbol_db, n)
    return n


def _update_symbol(symbol_key: str) -> None:
    info = SYMBOLS[symbol_key]
    if symbol_key == "fut":
        contract = _ensure_futures_contract_current()
        instrument_key = contract.get("instrument_key")
    else:
        instrument_key = get_spot_instrument_key()

    if not instrument_key:
        return

    if is_market_open():
        raw = _fetch_intraday_1min(instrument_key)
    else:
        raw = _fetch_historical_1min(instrument_key, date.today() - timedelta(days=3), date.today())

    n = _store_candles(info["db"], raw)
    log.debug("[charts] update %s: %d candles", info["db"], n)


# ═══════════════════════════════════════════════════════════════════════════
# BACKGROUND UPDATER THREAD
# ═══════════════════════════════════════════════════════════════════════════

_UPDATER = {"started": False}


def _updater_loop():
    log.info("[charts] background updater started")

    # Wait (politely) for auth before the first backfill — don't spin hot.
    for _ in range(600):  # up to ~30 min
        if _auth_ready():
            break
        time.sleep(3)

    if _auth_ready():
        try:
            _backfill(SYMBOLS["spot"]["db"], get_spot_instrument_key(), days=BACKFILL_DAYS)
        except Exception as e:
            log.error("[charts] initial spot backfill failed: %s", e)
        try:
            contract = _ensure_futures_contract_current()
            if contract.get("instrument_key"):
                _backfill(SYMBOLS["fut"]["db"], contract["instrument_key"], days=BACKFILL_DAYS)
        except Exception as e:
            log.error("[charts] initial futures backfill failed: %s", e)

    while True:
        try:
            if _auth_ready():
                for key in SYMBOLS:
                    _update_symbol(key)
            else:
                log.debug("[charts] updater: not authenticated yet — skipping cycle")
        except Exception as e:
            log.error("[charts] updater cycle error: %s", e, exc_info=True)
        time.sleep(20 if is_market_open() else 120)


def start_updater() -> None:
    """Idempotent — safe to call from every request."""
    if _UPDATER["started"]:
        return
    _UPDATER["started"] = True
    threading.Thread(target=_updater_loop, daemon=True, name="charts-updater").start()


# ═══════════════════════════════════════════════════════════════════════════
# RESAMPLING + INDICATORS
# ═══════════════════════════════════════════════════════════════════════════

def _resample(df: pd.DataFrame, tf_minutes: int) -> pd.DataFrame:
    """
    Resample 1-min OHLCV to tf_minutes, aligned to the 09:15 IST grid.
    Works on pandas 1.x, 2.x and 3.x — uses pd.Timedelta for the offset
    (string '15min' was silently ignored on pandas 3.x, producing empty output).
    """
    if tf_minutes <= 1:
        return df.copy()
    # 'min' alias was deprecated in pandas 2.2 → use 'min' which is still
    # accepted up to at least 3.0; fall back to 'T' for very old versions.
    rule   = f"{tf_minutes}min"
    offset = pd.Timedelta(minutes=15)   # align to 09:15 IST grid
    try:
        o = df["open"].resample(rule, offset=offset).first()
        h = df["high"].resample(rule, offset=offset).max()
        l = df["low"].resample(rule, offset=offset).min()
        c = df["close"].resample(rule, offset=offset).last()
        v = df["volume"].resample(rule, offset=offset).sum()
    except TypeError:
        # Very old pandas that doesn't accept Timedelta as offset
        o = df["open"].resample(rule, offset="15min").first()
        h = df["high"].resample(rule, offset="15min").max()
        l = df["low"].resample(rule, offset="15min").min()
        c = df["close"].resample(rule, offset="15min").last()
        v = df["volume"].resample(rule, offset="15min").sum()
    out = pd.concat([o, h, l, c, v], axis=1, keys=["open", "high", "low", "close", "volume"])
    return out.dropna(subset=["open", "high", "low", "close"])


def _ema(series: pd.Series, period: int) -> pd.Series:
    return series.ewm(span=period, adjust=False, min_periods=period).mean()


def _rsi(series: pd.Series, period: int = RSI_PERIOD) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    avg_loss = loss.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100 - (100 / (1 + rs))
    return rsi


def _vwap(df: pd.DataFrame) -> pd.Series:
    """
    Session VWAP — resets every trading day.
    Uses df.index.normalize() (date-truncated timestamps) as the groupby key,
    which is a DatetimeIndex and works correctly on all pandas versions including
    3.x (grouping by pd.Series of Python date objects breaks on pandas 3.x).
    """
    typical = (df["high"] + df["low"] + df["close"]) / 3.0
    pv = typical * df["volume"]
    day_key = df.index.normalize()          # midnight of each day, same tz as index
    cum_pv  = pv.groupby(day_key).cumsum()
    cum_v   = df["volume"].groupby(day_key).cumsum().replace(0, np.nan)
    return cum_pv / cum_v


def _ema_crossover_signals(df: pd.DataFrame, ema_bs, ema_bl, ema_ss, ema_sl):
    """Same crossover logic as the old chart's JS sigs(): EMA(BS) x EMA(BL) up
    = BUY, EMA(SS) x EMA(SL) down = SELL."""
    buys, sells = [], []
    idx = df.index
    n = len(df)
    for i in range(1, n):
        a0, a1 = ema_bs.iloc[i - 1], ema_bs.iloc[i]
        b0, b1 = ema_bl.iloc[i - 1], ema_bl.iloc[i]
        if not (np.isnan(a0) or np.isnan(a1) or np.isnan(b0) or np.isnan(b1)):
            if a0 <= b0 and a1 > b1:
                buys.append(idx[i])
        c0, c1 = ema_ss.iloc[i - 1], ema_ss.iloc[i]
        d0, d1 = ema_sl.iloc[i - 1], ema_sl.iloc[i]
        if not (np.isnan(c0) or np.isnan(c1) or np.isnan(d0) or np.isnan(d1)):
            if c0 >= d0 and c1 < d1:
                sells.append(idx[i])
    return buys, sells


def _series_payload(s: pd.Series) -> list:
    out = []
    for ts, v in s.items():
        if v is None or (isinstance(v, float) and np.isnan(v)):
            continue
        out.append({"time": _epoch(ts), "value": round(float(v), 2)})
    return out


# ═══════════════════════════════════════════════════════════════════════════
# ROUTES
# ═══════════════════════════════════════════════════════════════════════════

@charts_app.route("/api/meta")
def api_meta():
    """Lightweight status endpoint — futures contract info, auth/market status."""
    start_updater()
    fut = resolve_futures_contract() or {}
    return jsonify({"status": "ok", "data": {
        "spot_instrument": get_spot_instrument_key(),
        "futures": fut,
        "market_open":   is_market_open(),
        "market_closed": is_market_closed(),
        "authenticated": _auth_ready(),
        "ema_periods":   EMA_PERIODS,
        "rsi_period":    RSI_PERIOD,
    }})


@charts_app.route("/api/candles")
def api_candles():
    """
    Main data endpoint.
    Query params:
      symbol = spot | fut   (default spot)
      tf     = 1 | 5 | 15 | 30 | 60   (minutes, default 5)
      count  = number of bars to return (default 300, max 1500)
    """
    start_updater()

    symbol_key = request.args.get("symbol", "spot").lower()
    if symbol_key not in SYMBOLS:
        symbol_key = "spot"

    try:
        tf = int(request.args.get("tf", 5))
    except ValueError:
        tf = 5
    if tf not in ALLOWED_TF:
        tf = 5

    try:
        count = int(request.args.get("count", 300))
    except ValueError:
        count = 300
    count = max(20, min(count, 1500))

    info = SYMBOLS[symbol_key]

    market_open   = is_market_open()
    market_closed = is_market_closed()

    if not _auth_ready():
        return jsonify({"status": "ok", "data": {
            "candles": [], "symbol": symbol_key, "label": info["label"],
            "tf": tf, "market_open": market_open, "market_closed": market_closed,
            "error": "Not authenticated — please login with Upstox first.",
        }})

    df1 = _load_df(info["db"], days=BACKFILL_DAYS)
    if df1 is None or df1.empty:
        # Nothing cached yet — kick an immediate fetch attempt (non-blocking
        # for next time) and tell the UI we're warming up.
        try:
            if symbol_key == "fut":
                contract = _ensure_futures_contract_current()
                ik = contract.get("instrument_key")
            else:
                ik = get_spot_instrument_key()
            if ik:
                _backfill(info["db"], ik, days=BACKFILL_DAYS)
                df1 = _load_df(info["db"], days=BACKFILL_DAYS)
        except Exception as e:
            log.error("[charts] on-demand backfill failed: %s", e)

        if df1 is None or df1.empty:
            return jsonify({"status": "ok", "data": {
                "candles": [], "symbol": symbol_key, "label": info["label"],
                "tf": tf, "market_open": market_open, "market_closed": market_closed,
                "error": "No data yet — warming up, please wait a moment.",
            }})

    df = _resample(df1, tf)
    if df.empty:
        return jsonify({"status": "ok", "data": {
            "candles": [], "symbol": symbol_key, "label": info["label"],
            "tf": tf, "market_open": market_open, "market_closed": market_closed,
            "error": "Resample produced no rows.",
        }})

    df = df.tail(count)

    ema_bs = _ema(df["close"], EMA_PERIODS["bs"])
    ema_bl = _ema(df["close"], EMA_PERIODS["bl"])
    ema_ss = _ema(df["close"], EMA_PERIODS["ss"])
    ema_sl = _ema(df["close"], EMA_PERIODS["sl"])
    vwap   = _vwap(df)
    rsi    = _rsi(df["close"])
    buys, sells = _ema_crossover_signals(df, ema_bs, ema_bl, ema_ss, ema_sl)

    candles = [{
        "time":   _epoch(ts),
        "open":   round(float(row.open), 2),
        "high":   round(float(row.high), 2),
        "low":    round(float(row.low), 2),
        "close":  round(float(row.close), 2),
        "volume": int(row.volume),
    } for ts, row in df.iterrows()]

    ltp = None
    if symbol_key == "spot":
        try:
            from execution import get_spot_ltp
            v = get_spot_ltp()
            if v and v > 0:
                ltp = round(float(v), 2)
        except Exception:
            pass

    fut_meta = {}
    if symbol_key == "fut":
        fut_meta = resolve_futures_contract() or {}

    return jsonify({"status": "ok", "data": {
        "symbol": symbol_key,
        "label":  info["label"],
        "tf":     tf,
        "candles": candles,
        "ema": {
            "bs": _series_payload(ema_bs),
            "bl": _series_payload(ema_bl),
            "ss": _series_payload(ema_ss),
            "sl": _series_payload(ema_sl),
        },
        "vwap": _series_payload(vwap),
        "rsi":  _series_payload(rsi),
        "signals": {
            "buys":  [{"time": _epoch(t)} for t in buys],
            "sells": [{"time": _epoch(t)} for t in sells],
        },
        "ema_periods": EMA_PERIODS,
        "ltp": ltp,
        "contract": fut_meta,
        "market_open":   market_open,
        "market_closed": market_closed,
    }})


@charts_app.route("/")
def charts_index():
    embed = request.args.get("embed", "0") == "1"
    html = _HTML.replace("__EMBED__", "true" if embed else "false")
    return Response(html, mimetype="text/html")


# ═══════════════════════════════════════════════════════════════════════════
# HTML + CSS + JS  (lightweight-charts v4, dark theme)
# ═══════════════════════════════════════════════════════════════════════════

_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NIFTY Charts</title>
<script src="https://cdn.jsdelivr.net/npm/lightweight-charts@4.1.3/dist/lightweight-charts.standalone.production.js"></script>
<script>
// CDN fallback: if jsdelivr is blocked (corporate firewall / proxy), retry
// from unpkg before giving up. Same pinned v4.1.3 build either way, so the
// addCandlestickSeries/addLineSeries/addHistogramSeries API used below
// stays compatible regardless of which CDN actually served the file.
if (typeof LightweightCharts === 'undefined') {
  document.write('<script src="https://unpkg.com/lightweight-charts@4.1.3/dist/lightweight-charts.standalone.production.js"><\/script>');
}
</script>
<style>
:root{
  --bg:#0b0f17;--surf:#111720;--bdr:#1e2a3a;
  --txt:#c9d1e0;--muted:#5a6b82;
  --green:#26c97e;--red:#f04f5c;--blue:#4f8ef7;--amber:#f59e0b;
}
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
html,body{width:100%;height:100%;background:var(--bg);color:var(--txt);
  font-family:'Segoe UI',system-ui,sans-serif;font-size:13px;overflow:hidden}
body{display:flex;flex-direction:column}

/* TOP BAR */
.bar{height:46px;flex-shrink:0;background:var(--surf);
  border-bottom:1px solid var(--bdr);
  display:flex;align-items:center;gap:8px;padding:0 12px;min-width:0;flex-wrap:nowrap;overflow-x:auto}
.sym{font-weight:700;font-size:14px;letter-spacing:.04em;white-space:nowrap}

/* Pill toggle group (Spot/Fut, timeframe) */
.pg{display:flex;gap:2px;background:#0e141e;border:1px solid var(--bdr);
    border-radius:6px;padding:2px;flex-shrink:0}
.pg button{border:none;background:transparent;color:var(--muted);
    font-size:11px;font-weight:700;letter-spacing:.04em;padding:4px 10px;
    border-radius:4px;cursor:pointer;font-family:inherit;white-space:nowrap}
.pg button.on{background:rgba(79,142,247,.18);color:var(--blue)}

.px{font-family:'Courier New',monospace;font-size:14px;font-weight:700;white-space:nowrap}
.px.up{color:var(--green)}.px.dn{color:var(--red)}
.chg{font-family:'Courier New',monospace;font-size:11px;font-weight:600;
     padding:2px 7px;border-radius:4px;white-space:nowrap}
.chg.up{background:rgba(38,201,126,.12);color:var(--green)}
.chg.dn{background:rgba(240,79,92,.12);color:var(--red)}
.ohlcv{display:flex;gap:8px;flex-wrap:nowrap;
       font-family:'Courier New',monospace;font-size:11px;color:var(--muted)}
.ohlcv b{color:var(--txt)}
.spacer{flex:1}
.sdot{width:8px;height:8px;border-radius:50%;background:var(--muted);flex-shrink:0}
.sdot.live{background:var(--green);box-shadow:0 0 6px var(--green);
            animation:pulse 1.5s ease-in-out infinite}
.sdot.closed{background:var(--red)}
.slbl{font-family:'Courier New',monospace;font-size:11px;color:var(--muted);white-space:nowrap}
.fexp{font-family:'Courier New',monospace;font-size:10px;color:var(--muted);
      background:rgba(245,158,11,.1);border:1px solid rgba(245,158,11,.3);
      color:var(--amber);padding:2px 7px;border-radius:4px;white-space:nowrap}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}

/* CHART AREA */
.cw{flex:1;display:flex;flex-direction:column;position:relative;overflow:hidden;min-height:0}
#cd{flex:1;width:100%;min-height:0}
#vd{width:100%;height:60px;flex-shrink:0;border-top:1px solid var(--bdr)}
#rd{width:100%;height:70px;flex-shrink:0;border-top:1px solid var(--bdr)}

/* LEGEND */
.eld{position:absolute;top:8px;left:8px;z-index:30;
     display:none;flex-wrap:wrap;gap:4px;pointer-events:none}
.eb{display:flex;align-items:center;gap:5px;
    background:rgba(11,15,23,.9);border:1px solid var(--bdr);
    border-radius:5px;padding:3px 8px;backdrop-filter:blur(4px)}
.es{width:12px;height:2px;border-radius:1px}
.el{font-family:'Courier New',monospace;font-size:10px;color:var(--muted)}
.ev{font-family:'Courier New',monospace;font-size:10px;font-weight:700;
    color:var(--txt);min-width:52px;text-align:right}

/* RSI label */
.rl{position:absolute;z-index:30;display:none;
    background:rgba(11,15,23,.9);border:1px solid var(--bdr);
    border-radius:5px;padding:3px 8px;backdrop-filter:blur(4px);
    font-family:'Courier New',monospace;font-size:10px;color:var(--muted)}
.rl .ev{color:var(--txt)}

/* SIGNAL COUNTER */
.sgb{position:absolute;top:8px;right:8px;z-index:30;
      display:none;gap:5px;pointer-events:none}
.sp{display:flex;align-items:center;gap:5px;
    background:rgba(11,15,23,.9);border:1px solid var(--bdr);
    border-radius:5px;padding:3px 9px;
    font-family:'Courier New',monospace;font-size:10px;font-weight:700;
    backdrop-filter:blur(4px)}
.sp.b{border-color:rgba(38,201,126,.35)}
.sp.s{border-color:rgba(240,79,92,.35)}
.spd{width:7px;height:7px;border-radius:50%}
.sp.b .spd{background:var(--green)}.sp.s .spd{background:var(--red)}
.spc.b{color:var(--green)}.spc.s{color:var(--red)}

/* LOADER */
.ldr{position:absolute;inset:0;z-index:100;
     background:rgba(11,15,23,.92);
     display:flex;flex-direction:column;align-items:center;
     justify-content:center;gap:14px}
.ldr.off{display:none}
.spin{width:28px;height:28px;border:2.5px solid var(--bdr);
       border-top-color:var(--blue);border-radius:50%;
       animation:spin .7s linear infinite}
@keyframes spin{to{transform:rotate(360deg)}}
.ltxt{font-family:'Courier New',monospace;font-size:11px;color:var(--muted)}

/* NO DATA */
.nd{position:absolute;inset:0;display:none;flex-direction:column;
     align-items:center;justify-content:center;gap:10px;
     color:var(--muted);font-size:13px;pointer-events:none}

/* TOAST */
.tst{position:fixed;bottom:14px;right:14px;z-index:9999;
     background:#1a0f12;border:1px solid var(--red);color:var(--red);
     padding:8px 14px;border-radius:7px;font-size:11px;max-width:340px;
     font-family:'Courier New',monospace;
     opacity:0;transform:translateY(6px);transition:all .2s;pointer-events:none}
.tst.on{opacity:1;transform:none}
</style>
</head>
<body>

<div class="bar">
  <span class="sym" id="sym">NIFTY</span>
  <div class="pg" id="symToggle">
    <button data-sym="spot" class="on">SPOT</button>
    <button data-sym="fut">FUT</button>
  </div>
  <div class="pg" id="tfToggle">
    <button data-tf="1">1m</button>
    <button data-tf="5" class="on">5m</button>
    <button data-tf="15">15m</button>
  </div>
  <span class="px"   id="px">—</span>
  <span class="chg"  id="chg"  style="display:none"></span>
  <div  class="ohlcv" id="ohv" style="display:none">
    O<b id="oO">—</b>&nbsp;H<b id="oH">—</b>&nbsp;L<b id="oL">—</b>&nbsp;C<b id="oC">—</b>&nbsp;V<b id="oV">—</b>
  </div>
  <span class="fexp" id="fexp" style="display:none"></span>
  <div class="spacer"></div>
  <div  class="sdot" id="dot"></div>
  <span class="slbl" id="lbl">—</span>
</div>

<div class="cw">
  <div class="eld" id="eld">
    <div class="eb"><div class="es" style="background:#38bdf8"></div><span class="el">EMA 25</span><span class="ev" id="v25">—</span></div>
    <div class="eb"><div class="es" style="background:#f59e0b"></div><span class="el">EMA 33</span><span class="ev" id="v33">—</span></div>
    <div class="eb"><div class="es" style="background:#e879a0;height:1px"></div><span class="el">EMA 21</span><span class="ev" id="v21">—</span></div>
    <div class="eb"><div class="es" style="background:#fb923c;height:1px"></div><span class="el">EMA 39</span><span class="ev" id="v39">—</span></div>
    <div class="eb"><div class="es" style="background:#a78bfa"></div><span class="el">VWAP</span><span class="ev" id="vVW">—</span></div>
  </div>
  <div class="sgb" id="sgb">
    <div class="sp b"><div class="spd"></div><span style="color:var(--muted)">BUY&nbsp;</span><span class="spc b" id="nB">0</span></div>
    <div class="sp s"><div class="spd"></div><span style="color:var(--muted)">SELL&nbsp;</span><span class="spc s" id="nS">0</span></div>
  </div>
  <div id="cd"></div>
  <div id="vd"></div>
  <div id="rd"></div>
  <div class="rl" id="rl"><span class="el">RSI 14</span> <span class="ev" id="vRSI">—</span></div>
  <div class="ldr" id="ldr"><div class="spin"></div><div class="ltxt" id="ltxt">Loading chart…</div></div>
  <div class="nd"  id="nd"><div style="font-size:32px;opacity:.2">📭</div><div id="ndm">No data</div></div>
</div>
<div class="tst" id="tst"></div>

<script>
"use strict";

// ── State ──────────────────────────────────────────────────────────────────
let _symbol = 'spot';
let _tf     = 5;
let _date   = null;     // not used for epoch math anymore (server sends epoch),
                         // kept for potential future use
let _first  = true;
let _loaded = false;
let _pollTimer = null;

// Chart instances
let chart=null, cs=null, vs=null, vc=null, rc=null;
let e25=null, e33=null, e21=null, e39=null, vwapS=null, rsiS=null;
// Tracks the time of the most recent bar actually plotted in the series.
// See render() below for why this exists (lightweight-charts Series.update()
// requires non-decreasing times; this prevents feeding it a stale time).
let _lastBarTime = null;

function _destroyCharts(){
  try{if(chart)chart.remove();}catch(e){}
  try{if(vc)vc.remove();}catch(e){}
  try{if(rc)rc.remove();}catch(e){}
  chart=null;cs=null;vs=null;vc=null;rc=null;
  e25=null;e33=null;e21=null;e39=null;vwapS=null;rsiS=null;
  _lastBarTime=null;
}

function _isReady(){return !!(chart&&cs&&vs&&vc&&rc&&e25&&e33&&e21&&e39&&vwapS&&rsiS);}

// ── Init charts ────────────────────────────────────────────────────────────
function init(){
  const cd=document.getElementById('cd');
  const vd=document.getElementById('vd');
  const rd=document.getElementById('rd');

  const cdH=cd.clientHeight>10?cd.clientHeight:cd.parentElement.clientHeight||420;
  const cdW=cd.clientWidth >10?cd.clientWidth :cd.parentElement.clientWidth ||800;

  _destroyCharts();

  const base={
    layout:{background:{color:'#0b0f17'},textColor:'#5a6b82',
            fontFamily:"'Courier New',monospace",fontSize:11},
    grid:{vertLines:{color:'#1e2a3a',style:1},horzLines:{color:'#1e2a3a',style:1}},
    crosshair:{mode:1,
      vertLine:{color:'#4f8ef7',width:1,style:2,labelBackgroundColor:'#1e2a3a'},
      horzLine:{color:'#4f8ef7',width:1,style:2,labelBackgroundColor:'#1e2a3a'}},
    rightPriceScale:{borderColor:'#1e2a3a',textColor:'#5a6b82'},
    timeScale:{borderColor:'#1e2a3a',timeVisible:true,secondsVisible:false,
               rightOffset:8,barSpacing:8},
    handleScroll:{mouseWheel:true,pressedMouseMove:true},
    handleScale:{axisPressedMouseMove:true,mouseWheel:true,pinch:true},
  };

  try{
    chart=LightweightCharts.createChart(cd,{...base,height:cdH,width:cdW});
    cs=chart.addCandlestickSeries({
      upColor:'#26c97e',downColor:'#f04f5c',
      borderUpColor:'#26c97e',borderDownColor:'#f04f5c',
      wickUpColor:'#26c97e',wickDownColor:'#f04f5c'});
    const ln=(c,d)=>({color:c,lineWidth:1.5,priceLineVisible:false,
      lastValueVisible:false,crosshairMarkerVisible:false,lineStyle:d?2:0});
    e25=chart.addLineSeries(ln('#38bdf8',false));
    e33=chart.addLineSeries(ln('#f59e0b',false));
    e21=chart.addLineSeries(ln('#e879a0',true));
    e39=chart.addLineSeries(ln('#fb923c',true));
    vwapS=chart.addLineSeries({...ln('#a78bfa',false),lineWidth:1});

    chart.subscribeCrosshairMove(p=>{
      if(!p||!p.time||!cs)return;
      const d=p.seriesData.get(cs);
      if(d)ohv(d.open,d.high,d.low,d.close,0);
      const gv=s=>{if(!s)return null;const v=p.seriesData.get(s);return v?fmt(v.value):null};
      const a=gv(e25);if(a)document.getElementById('v25').textContent=a;
      const b=gv(e33);if(b)document.getElementById('v33').textContent=b;
      const c=gv(e21);if(c)document.getElementById('v21').textContent=c;
      const d2=gv(e39);if(d2)document.getElementById('v39').textContent=d2;
      const vw=gv(vwapS);if(vw)document.getElementById('vVW').textContent=vw;
    });

    vc=LightweightCharts.createChart(vd,{...base,height:60,width:vd.clientWidth||cdW,
      rightPriceScale:{borderColor:'#1e2a3a',textColor:'#5a6b82',scaleMargins:{top:.1,bottom:0}},
      timeScale:{visible:false}});
    vs=vc.addHistogramSeries({color:'rgba(79,142,247,.3)',
      priceFormat:{type:'volume'},priceScaleId:'vol'});
    vc.priceScale('vol').applyOptions({scaleMargins:{top:.1,bottom:0}});

    rc=LightweightCharts.createChart(rd,{...base,height:70,width:rd.clientWidth||cdW,
      rightPriceScale:{borderColor:'#1e2a3a',textColor:'#5a6b82',
                        scaleMargins:{top:.1,bottom:.1}},
      timeScale:{borderColor:'#1e2a3a',timeVisible:true,secondsVisible:false}});
    rsiS=rc.addLineSeries({color:'#4f8ef7',lineWidth:1.5,priceLineVisible:false,
      lastValueVisible:false,crosshairMarkerVisible:false});
    // 70 / 30 reference bands: drawn as price-lines on the RSI series — no
    // setData([]) call which would throw before candle data establishes the
    // time scale.
    rsiS.createPriceLine({price:70,color:'rgba(240,79,92,.4)',lineWidth:1,lineStyle:2,
      axisLabelVisible:true,title:''});
    rsiS.createPriceLine({price:30,color:'rgba(38,201,126,.4)',lineWidth:1,lineStyle:2,
      axisLabelVisible:true,title:''});

    rc.subscribeCrosshairMove(p=>{
      if(!p||!p.time)return;
      const v=p.seriesData.get(rsiS);
      if(v)document.getElementById('vRSI').textContent=fmt(v.value);
    });

    // Sync time scales across all three charts
    const sync=src=>r=>{
      if(!r)return;
      if(src!==chart)chart.timeScale().setVisibleLogicalRange(r);
      if(src!==vc)vc.timeScale().setVisibleLogicalRange(r);
      if(src!==rc)rc.timeScale().setVisibleLogicalRange(r);
    };
    chart.timeScale().subscribeVisibleLogicalRangeChange(sync(chart));
    vc.timeScale().subscribeVisibleLogicalRangeChange(sync(vc));
    rc.timeScale().subscribeVisibleLogicalRangeChange(sync(rc));

  }catch(err){
    console.error('[Chart] createChart failed:',err);
    _destroyCharts();
    return;
  }

  const ro=new ResizeObserver(()=>requestAnimationFrame(()=>{
    if(chart)chart.applyOptions({width:cd.clientWidth,height:cd.clientHeight});
    if(vc)   vc.applyOptions({width:vd.clientWidth});
    if(rc)   rc.applyOptions({width:rd.clientWidth});
  }));
  ro.observe(cd);ro.observe(vd);ro.observe(rd);
}

// ── Render ─────────────────────────────────────────────────────────────────
// _lastBarTime (declared above with the other chart state) tracks the time
// of the most recent bar actually plotted in the series.
// lightweight-charts' Series.update() requires every call's `time` to be
// >= the time of the last point already in that series (it replaces the
// last point if equal, appends if greater — but THROWS if lower). The old
// code called update() on the last 5 resampled candles on every poll
// without tracking this, so any poll after the first would replay 4
// candles older than what was already plotted and crash — destroying the
// whole chart. This is fixed by only ever calling update() with
// non-decreasing times; anything else triggers a full setData() resync
// instead of throwing.

function render(data, first){
  if(!_isReady()){console.warn('[Chart] render called but series not ready — skipping');return;}

  const candles = data.candles||[];
  if(!candles.length){return;}

  try{
    const toCandle=c=>({time:c.time,open:c.open,high:c.high,low:c.low,close:c.close});
    const toVol=c=>({time:c.time,value:c.volume,
      color:c.close>=c.open?'rgba(38,201,126,.28)':'rgba(240,79,92,.28)'});

    // Decide whether we can safely do an incremental update() or need a
    // full setData() resync: only incremental if we have a known last bar
    // time AND the new data's oldest relevant point doesn't go backward
    // past it in a way update() can't handle.
    const newest = candles[candles.length-1];
    const needsFullResync = first || _lastBarTime==null ||
      candles[0].time > _lastBarTime + 1;  // gap: new data starts after
                                            // where we left off — we'd be
                                            // missing bars in between.

    if(needsFullResync){
      cs.setData(candles.map(toCandle));
      vs.setData(candles.map(toVol));
      if(first){
        chart.timeScale().fitContent();
        rc.timeScale().fitContent();
      }
      _lastBarTime = newest.time;
    }else{
      // Only feed update() candles whose time is >= the last bar we
      // actually plotted — never older. This is what update() requires;
      // anything older would throw and destroy the chart (the original
      // bug — see comment above _lastBarTime).
      const toApply = candles.filter(c=>c.time>=_lastBarTime);
      for(const c of toApply){
        cs.update(toCandle(c));
        vs.update(toVol(c));
      }
      if(toApply.length) _lastBarTime = toApply[toApply.length-1].time;
    }

    const ema=data.ema||{};
    e25.setData(ema.bs||[]);e33.setData(ema.bl||[]);
    e21.setData(ema.ss||[]);e39.setData(ema.sl||[]);
    vwapS.setData(data.vwap||[]);
    rsiS.setData(data.rsi||[]);

    const sigs=data.signals||{buys:[],sells:[]};
    cs.setMarkers([
      ...(sigs.buys||[]).map(s=>({time:s.time,position:'belowBar',color:'#26c97e',shape:'arrowUp',text:'BUY',size:1.2})),
      ...(sigs.sells||[]).map(s=>({time:s.time,position:'aboveBar',color:'#f04f5c',shape:'arrowDown',text:'SELL',size:1.2})),
    ].sort((a,b)=>a.time-b.time));

    document.getElementById('nB').textContent=(sigs.buys||[]).length;
    document.getElementById('nS').textContent=(sigs.sells||[]).length;
  }catch(err){
    console.error('[Chart] render error:',err);
    _destroyCharts();
    _first=true;_loaded=false;
    return;
  }

  document.getElementById('eld').style.display='flex';
  document.getElementById('sgb').style.display='flex';
  document.getElementById('rl').style.display='block';

  const ema=data.ema||{};
  const lastVal=arr=>{if(!arr||!arr.length)return null;return arr[arr.length-1].value;};
  const v25=lastVal(ema.bs),v33=lastVal(ema.bl),v21=lastVal(ema.ss),v39=lastVal(ema.sl);
  const vvw=lastVal(data.vwap),vrsi=lastVal(data.rsi);
  if(v25!=null)document.getElementById('v25').textContent=fmt(v25);
  if(v33!=null)document.getElementById('v33').textContent=fmt(v33);
  if(v21!=null)document.getElementById('v21').textContent=fmt(v21);
  if(v39!=null)document.getElementById('v39').textContent=fmt(v39);
  if(vvw!=null)document.getElementById('vVW').textContent=fmt(vvw);
  if(vrsi!=null)document.getElementById('vRSI').textContent=fmt(vrsi);

  const last=candles[candles.length-1], fst=candles[0];
  const chg=last.close-fst.open, pct=fst.open?chg/fst.open*100:0;
  const pe=document.getElementById('px');
  let priceToShow=last.close;
  if(data.ltp!=null && data.symbol==='spot') priceToShow=data.ltp;
  pe.textContent=fmt(priceToShow);pe.className='px '+(chg>=0?'up':'dn');
  const ce=document.getElementById('chg');
  ce.style.display='';ce.className='chg '+(chg>=0?'up':'dn');
  ce.textContent=(chg>=0?'+':'')+fmt(chg)+' ('+(pct>=0?'+':'')+pct.toFixed(2)+'%)';
  ohv(last.open,last.high,last.low,last.close,last.volume);

  // Futures expiry badge
  const fexp=document.getElementById('fexp');
  if(data.symbol==='fut' && data.contract && data.contract.trading_symbol){
    fexp.style.display='inline-block';
    fexp.textContent=data.contract.trading_symbol+' · exp '+data.contract.expiry;
  }else{
    fexp.style.display='none';
  }
}

// ── Fetch loop ─────────────────────────────────────────────────────────────
async function load(silent){
  if(!silent){ldr(true,'Loading chart…');}
  try{
    const r=await fetch(`/charts/api/candles?symbol=${_symbol}&tf=${_tf}&count=400`);
    if(!r.ok){toerr('Server '+r.status);return;}
    const j=await r.json();
    const data=j.data||{};
    if(j.status!=='ok'){nd(data.error||j.message||'No data');return;}
    if(!data.candles||!data.candles.length){
      nd(data.error||(data.market_open?'Waiting for first candle…':'No data — check login'));return;
    }
    const first=_first;if(_first)_first=false;
    render(data,first);_loaded=true;

    const live=!!(data.market_open&&!data.market_closed);
    document.getElementById('dot').className='sdot '+(live?'live':'closed');
    document.getElementById('lbl').textContent=live?'LIVE':'CLOSED';
    document.getElementById('sym').textContent=data.label||'NIFTY';
    ldr(false);
    document.getElementById('nd').style.display='none';
  }catch(e){
    if(e.name==='AbortError')return;
    toerr('Network: '+(e.message||e));
  }finally{
    if(!silent)ldr(false);
  }
}

const fmt=n=>Number(n).toLocaleString('en-IN',{minimumFractionDigits:2,maximumFractionDigits:2});
const fmtV=n=>n>=1e7?(n/1e7).toFixed(1)+'Cr':n>=1e5?(n/1e5).toFixed(1)+'L':n>=1e3?(n/1e3).toFixed(1)+'K':String(n);

function ohv(o,h,l,c,v){
  document.getElementById('ohv').style.display='flex';
  document.getElementById('oO').textContent=fmt(o);
  document.getElementById('oH').textContent=fmt(h);
  document.getElementById('oL').textContent=fmt(l);
  document.getElementById('oC').textContent=fmt(c);
  document.getElementById('oV').textContent=fmtV(v||0);
}
function ldr(on,txt){
  const e=document.getElementById('ldr');
  if(on){document.getElementById('ltxt').textContent=txt||'Loading…';e.classList.remove('off');}
  else e.classList.add('off');
}
function nd(msg){
  ldr(false);
  document.getElementById('ndm').textContent=msg||'No data';
  document.getElementById('nd').style.display='flex';
}
function toerr(msg){
  ldr(false);
  const t=document.getElementById('tst');
  t.textContent=msg;t.classList.add('on');
  setTimeout(()=>t.classList.remove('on'),6000);
  if(!_loaded)nd('Error: '+msg);
}

function _startPoll(){
  if(_pollTimer)clearInterval(_pollTimer);
  _pollTimer=setInterval(()=>{
    load(true);
    if(_loaded&&_pollTimer){
      clearInterval(_pollTimer);
      _pollTimer=setInterval(()=>load(true),15000);
    }
  },10000);
}

function _reload(){
  _first=true;_loaded=false;_lastBarTime=null;
  document.getElementById('nd').style.display='none';
  load(false).then(()=>{if(!_pollTimer)_startPoll();}).catch(()=>{if(!_pollTimer)_startPoll();});
}

// ── Toggles ────────────────────────────────────────────────────────────────
document.getElementById('symToggle').addEventListener('click',e=>{
  const b=e.target.closest('button');if(!b)return;
  if(b.dataset.sym===_symbol)return;
  _symbol=b.dataset.sym;
  document.querySelectorAll('#symToggle button').forEach(x=>x.classList.toggle('on',x===b));
  _reload();
});
document.getElementById('tfToggle').addEventListener('click',e=>{
  const b=e.target.closest('button');if(!b)return;
  const tf=parseInt(b.dataset.tf,10);
  if(tf===_tf)return;
  _tf=tf;
  document.querySelectorAll('#tfToggle button').forEach(x=>x.classList.toggle('on',x===b));
  _reload();
});

// retryLoad: called by parent dashboard when user clicks Chart tab again.
window.retryLoad=function(){
  if(!_isReady()){
    init();
  }
  if(!_loaded){
    load(false).then(()=>{if(!_pollTimer)_startPoll();}).catch(()=>{if(!_pollTimer)_startPoll();});
  }
};

window.addEventListener('DOMContentLoaded',()=>{
  requestAnimationFrame(()=>requestAnimationFrame(()=>{
    init();
    if(!_isReady()){
      setTimeout(()=>{
        init();
        if(_isReady()){
          load(false).then(()=>{_startPoll();}).catch(()=>{_startPoll();});
        }else{
          // Distinguish "library script never loaded" (e.g. CDN blocked by
          // network/firewall) from a generic init exception, so the message
          // is actually actionable instead of just "try refreshing".
          if(typeof LightweightCharts==='undefined'){
            toerr('Chart library failed to load from CDN — check internet/firewall access to cdn.jsdelivr.net');
          }else{
            toerr('Chart init failed — try refreshing the page');
          }
          _startPoll();
        }
      },200);
    }else{
      load(false).then(()=>{_startPoll();}).catch(()=>{_startPoll();});
    }
  }));
});
</script>
</body>
</html>
"""