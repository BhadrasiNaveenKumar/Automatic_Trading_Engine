# -*- coding: utf-8 -*-
"""
CANDLE ENGINE v4.0 — Tick-Driven Real-Time 1-Min + 5-Min Candle Builder
========================================================================
Replaces REST-polled candle fetching with a fully tick-accurate system.

Problems eliminated:
  - 5-minute candles processed late (e.g., 09:15 candle arriving at 09:25)
  - Signal lag due to delayed REST candle delivery
  - EMA computed on stale/resampled data

Architecture:
  WebSocket tick
       │
       ▼
  on_tick(ltp)  ──► updates 1-min OHLC in-memory
       │
       ▼ (at exact :00 minute boundary ± <100ms)
  _close_1min() ──► fires 1-min close event
       │
       ▼
  _aggregate_5min() ──► updates 5-min OHLC from 1-min candle
       │
       ▼ (at exact 5-min IST grid boundary ± <100ms: 09:20, 09:25, ...)
  _close_5min() ──► fires 5-min close callbacks
       │
       ▼
  Subscribers: signal layer, EMA updater, monitoring
              (all run immediately — zero polling delay)

Guarantees:
  - Candle finalized < 100ms after time boundary
  - EMA updated instantly on 5-min close (no lag)
  - Startup: REST candles fetched ONCE to seed EMA buffer
  - After startup: REST never called again for prices
  - Thread-safe: all state guarded by RLock
"""

import logging
import threading
import time
import math
from collections import deque
from datetime import datetime, timedelta
from typing import Callable, Optional

log = logging.getLogger("candle_engine")

# ─── IST helper ───────────────────────────────────────────────────────────────
try:
    from zoneinfo import ZoneInfo
    _IST = ZoneInfo("Asia/Kolkata")
    def _now_ist() -> datetime:
        return datetime.now(_IST)
    def _make_ist(naive_dt: datetime) -> datetime:
        """Attach IST timezone to a naive datetime from fromisoformat()."""
        return naive_dt.replace(tzinfo=_IST)
except ImportError:
    from datetime import timezone
    _IST_OFFSET = timezone(timedelta(hours=5, minutes=30))
    def _now_ist() -> datetime:
        return datetime.now(_IST_OFFSET)
    def _make_ist(naive_dt: datetime) -> datetime:
        """Attach IST timezone to a naive datetime from fromisoformat()."""
        return naive_dt.replace(tzinfo=_IST_OFFSET)


def _new_candle(open_: float, ts: datetime) -> dict:
    return {"open": open_, "high": open_, "low": open_, "close": open_, "ts": ts, "volume": 0}


# ══════════════════════════════════════════════════════════════════════════════
# CANDLE ENGINE
# ══════════════════════════════════════════════════════════════════════════════

class CandleEngine:
    """
    Tick-driven 1-min and 5-min OHLC candle builder.

    Quickstart:
        engine = CandleEngine()
        engine.on_5min_close(my_callback)  # fires instantly at 5-min boundary
        engine.start_warmup()              # fetch historical candles once
        engine.start()                     # begin boundary thread
        engine.on_tick(ltp)               # call from WebSocket thread
    """

    def __init__(self, close_buf_size: int = 200):
        self._lock = threading.RLock()

        # ── 1-min state ───────────────────────────────────────────────────────
        self._1min: Optional[dict]        = None
        self._1min_close_at: Optional[datetime] = None   # boundary timestamp

        # ── 5-min aggregator ──────────────────────────────────────────────────
        self._5min_agg: Optional[dict]    = None
        self._5min_close_at: Optional[datetime] = None   # next 5-min boundary
        self._5min_mins_collected: int    = 0             # 1-min bars in current 5-min
        self._last_5min_fired_at: Optional[datetime] = None  # dedup: last boundary fired

        # ── Completed close buffer (feeds EMA / signal thread) ────────────────
        self._close_buf: deque = deque(maxlen=close_buf_size)
        self._5min_history: deque = deque(maxlen=close_buf_size)

        # ── Callbacks ────────────────────────────────────────────────────────
        self._on_1min_cbs: list[Callable] = []
        self._on_5min_cbs: list[Callable] = []
        self._on_tick_cbs: list[Callable] = []

        # ── Control ──────────────────────────────────────────────────────────
        self._running  = False
        self._boundary_thread: Optional[threading.Thread] = None

    # ─── Subscription API ─────────────────────────────────────────────────────
    # ─── Subscription API ────────────────────────────────────────────────────
    def on_1min_close(self, cb: Callable):
        """Subscribe: cb(candle: dict) — fires on 1-min close."""
        if cb not in self._on_1min_cbs:
            self._on_1min_cbs.append(cb)

    def on_5min_close(self, cb: Callable):
        """Subscribe: cb(candle: dict, closes: list) — fires on 5-min close."""
        if cb not in self._on_5min_cbs:
            self._on_5min_cbs.append(cb)

    def on_tick_received(self, cb: Callable):
        """Subscribe: cb(ltp: float, ts: datetime) — fires on every tick."""
        if cb not in self._on_tick_cbs:
            self._on_tick_cbs.append(cb)

    # ─── Unsubscription API ───────────────────────────────────────────────────
    def off_1min_close(self, cb: Callable):
        """Unregister a 1-min close callback."""
        try: self._on_1min_cbs.remove(cb)
        except ValueError: pass

    def off_5min_close(self, cb: Callable):
        """Unregister a 5-min close callback."""
        try: self._on_5min_cbs.remove(cb)
        except ValueError: pass

    def off_tick_received(self, cb: Callable):
        """Unregister a tick callback."""
        try: self._on_tick_cbs.remove(cb)
        except ValueError: pass

    def clear_strategy_callbacks(self):
        """
        Remove ALL strategy-registered callbacks (5-min + tick).
        Call this before registering a new strategy so stale callbacks
        from the previously active engine do not continue firing.
        Preserves any non-strategy (infrastructure) 1-min callbacks.
        """
        import logging as _lg
        _lg.getLogger("candle_engine").info(
            "[CandleEngine] Clearing strategy callbacks — 5min:%d tick:%d",
            len(self._on_5min_cbs), len(self._on_tick_cbs)
        )
        self._on_5min_cbs.clear()
        self._on_tick_cbs.clear()

    # ─── Tick ingestion (called from WebSocket thread) ────────────────────────
    def on_tick(self, ltp: float):
        """Feed a new tick. Call from WebSocket thread on every price update."""
        if ltp <= 0:
            return
        now = _now_ist()
        with self._lock:
            self._update_1min(ltp, now)
            self._update_5min_from_tick(ltp)  # real-time H/L/C update

        for cb in self._on_tick_cbs:
            try:
                cb(ltp, now)
            except Exception as e:
                log.debug("[CandleEngine] tick callback error: %s", e)

    # ─── 1-min OHLC updater ───────────────────────────────────────────────────
    def _update_1min(self, ltp: float, now: datetime):
        """Update current 1-min candle. Called under lock."""
        if self._1min is None:
            bar_ts = now.replace(second=0, microsecond=0)
            self._1min = _new_candle(ltp, bar_ts)
            self._1min_close_at = bar_ts + timedelta(minutes=1)
            return
        c = self._1min
        if ltp > c["high"]: c["high"] = ltp
        if ltp < c["low"]:  c["low"]  = ltp
        c["close"] = ltp

    def _update_5min_from_tick(self, ltp: float):
        """Update running 5-min H/L/C from tick (before 1-min close). Under lock."""
        if self._5min_agg is None:
            return
        a = self._5min_agg
        if ltp > a["high"]: a["high"] = ltp
        if ltp < a["low"]:  a["low"]  = ltp
        a["close"] = ltp

    # ─── 1-min candle close ───────────────────────────────────────────────────
    def _close_1min(self, now: datetime):
        """Called at minute boundary. Finalises 1-min candle, feeds 5-min agg."""
        with self._lock:
            if self._1min is None:
                return
            closed = dict(self._1min)
            closed["closed_at"] = now
            # Start new 1-min candle
            bar_ts = now.replace(second=0, microsecond=0)
            self._1min = _new_candle(closed["close"], bar_ts)
            self._1min_close_at = bar_ts + timedelta(minutes=1)
            # Aggregate into 5-min
            self._aggregate_1min(closed, now)

        log.debug("[1min] CLOSE %s | O=%.2f H=%.2f L=%.2f C=%.2f",
                  closed["ts"].strftime("%H:%M"), closed["open"],
                  closed["high"], closed["low"], closed["close"])

        for cb in self._on_1min_cbs:
            try:
                cb(closed)
            except Exception as e:
                log.debug("[CandleEngine] 1min callback error: %s", e)

    # ─── 5-min aggregator ─────────────────────────────────────────────────────
    def _5min_ts_for(self, dt: datetime) -> datetime:
        """Return 5-min bar open timestamp aligned to IST 09:15 grid."""
        total_sec = dt.hour * 3600 + dt.minute * 60
        grid_sec  = 9 * 3600 + 15 * 60   # 09:15
        offset    = (total_sec - grid_sec) % 300
        bar_sec   = total_sec - offset
        h = bar_sec // 3600
        m = (bar_sec % 3600) // 60
        return dt.replace(hour=h, minute=m, second=0, microsecond=0)

    def _5min_boundary_for(self, dt: datetime) -> datetime:
        """Return next 5-min IST grid boundary after dt."""
        total_sec = dt.hour * 3600 + dt.minute * 60
        grid_sec  = 9 * 3600 + 15 * 60
        offset    = (total_sec - grid_sec) % 300
        wait_sec  = (300 - offset) if offset != 0 else 300
        return dt.replace(second=0, microsecond=0) + timedelta(seconds=wait_sec)

    def _aggregate_1min(self, one_min: dict, now: datetime):
        """Feed closed 1-min candle into 5-min aggregator. Called under lock."""
        if self._5min_agg is None:
            # Use `now` (actual wall-clock time) not one_min["ts"] (bar open time).
            # Example: 1-min bar ts=13:59 triggers a new 5-min window at 14:00.
            # _5min_ts_for(13:59) = 13:55 (wrong). _5min_ts_for(now=14:00:xx) = 14:00 (correct).
            bar_ts = self._5min_ts_for(now)
            self._5min_agg = _new_candle(one_min["open"], bar_ts)
            self._5min_agg["high"]  = one_min["high"]
            self._5min_agg["low"]   = one_min["low"]
            self._5min_agg["close"] = one_min["close"]
            # Only set _5min_close_at if boundary thread hasn't already set it.
            # If _5min_close_at is already set, it means the boundary thread just
            # fired _close_5min and we're starting a new window — don't overwrite
            # because that would re-trigger the same boundary and cause duplicate fires.
            if self._5min_close_at is None:
                next_boundary = self._5min_boundary_for(now)
                # Guard: only accept the boundary if it's strictly in the future.
                # If it equals `now` it means we just fired _close_5min at this
                # boundary and the first tick of the NEW candle is triggering
                # _aggregate_1min — set boundary 5 min ahead, not to same instant.
                if next_boundary <= now:
                    next_boundary = next_boundary + timedelta(minutes=5)
                self._5min_close_at = next_boundary
            self._5min_mins_collected = 1
            return

        a = self._5min_agg
        if one_min["high"]  > a["high"]: a["high"] = one_min["high"]
        if one_min["low"]   < a["low"]:  a["low"]  = one_min["low"]
        a["close"] = one_min["close"]
        self._5min_mins_collected += 1

    # ─── 5-min candle close ───────────────────────────────────────────────────
    def _close_5min(self, now: datetime):
        """
        Called at 5-min IST grid boundary (< 100ms after boundary).
        Finalises 5-min candle, fires all subscribers instantly.
        Dedup guard: if the same boundary already fired within 1 second, skip.
        """
        with self._lock:
            if self._5min_agg is None:
                return
            # ── Dedup guard ───────────────────────────────────────────────────
            # Prevents duplicate close when both the boundary thread AND a
            # REST-poll tick hit the same 5-min boundary within milliseconds.
            # A boundary is identified by its truncated-to-minute timestamp.
            boundary_id = now.replace(second=0, microsecond=0)
            if (self._last_5min_fired_at is not None
                    and abs((boundary_id - self._last_5min_fired_at).total_seconds()) < 60):
                return  # same boundary already fired — skip
            self._last_5min_fired_at = boundary_id
            closed = dict(self._5min_agg)
            closed["closed_at"] = now
            closed["n_1min"]    = self._5min_mins_collected

            self._close_buf.append(closed["close"])
            self._5min_history.append(closed)

            # Reset aggregator
            self._5min_agg           = None
            self._5min_close_at      = None
            self._5min_mins_collected = 0

            closes_snapshot = list(self._close_buf)

        log.info("[5min] CLOSE %s | O=%.2f H=%.2f L=%.2f C=%.2f | buf=%d",
                 closed["ts"].strftime("%H:%M"),
                 closed["open"], closed["high"], closed["low"], closed["close"],
                 len(closes_snapshot))

        for cb in self._on_5min_cbs:
            try:
                cb(closed, closes_snapshot)
            except Exception as e:
                log.error("[CandleEngine] 5min callback error: %s", e)

    # ─── Boundary thread ─────────────────────────────────────────────────────
    def _boundary_loop(self):
        """
        Sleeps in 50ms increments, fires candle closes at exact boundaries.
        Guarantees < 100ms latency from time boundary to callback.
        """
        log.info("[CandleEngine] Boundary thread started")
        while self._running:
            now = _now_ist()

            with self._lock:
                close_1min_at = self._1min_close_at
                close_5min_at = self._5min_close_at

            # Fire 5-min close first (higher priority)
            if close_5min_at and now >= close_5min_at - timedelta(milliseconds=50):
                self._close_5min(now)
                # DO NOT call _close_1min here — doing so causes a duplicate 5-min fire:
                # _close_1min → _aggregate_1min → sets _5min_close_at to same boundary
                # → boundary thread fires _close_5min again on next iteration.
                # The 1-min candle at the 5-min boundary will be handled by either:
                #   a) its own 1-min close_at trigger 50ms later, or
                #   b) the next tick opening a fresh 1-min candle naturally.
                time.sleep(0.1)   # small sleep to avoid re-triggering same boundary
                continue

            # Fire 1-min close
            if close_1min_at and now >= close_1min_at - timedelta(milliseconds=50):
                self._close_1min(now)
                time.sleep(0.05)
                continue

            time.sleep(0.05)   # 50ms sleep — guarantees < 100ms boundary latency

        log.info("[CandleEngine] Boundary thread stopped")

    # ─── Historical warmup (REST, one-time at startup) ────────────────────────
    def start_warmup(self) -> int:
        """
        Fetch historical 5-min closes via REST to seed the EMA buffer AND
        reconstruct in-progress candle state.

        LATE-LOGIN SAFE: Can be called at any time — 09:15 OR 10:30 OR 14:50.
        Regardless of login time it will:
          1. Seed EMA close buffer with prior-day + today completed 5-min bars
          2. Reconstruct the current (partial) 5-min aggregator with correct OHLC
          3. Count _5min_mins_collected from actual 1-min bars in current 5-min window
          4. Seed the current 1-min candle so the first WS tick updates correctly
          5. Set _5min_close_at to the correct NEXT boundary (not from last_ts)

        After this call, REST is NEVER used again for prices.
        Returns number of closes loaded.
        """
        return self._do_warmup(label="Warmup")

    def re_warmup(self) -> int:
        """
        Re-run warmup at any point during the session (e.g. after WS reconnect,
        or when the engine detects stale candle state). Thread-safe — resets all
        in-progress candle state and reseeds from REST.
        """
        log.info("[CandleEngine] Re-warmup requested — reseeding all state from REST")
        return self._do_warmup(label="Re-warmup")

    def _do_warmup(self, label: str = "Warmup") -> int:
        """
        Internal warmup implementation — fully late-login aware.
        Reconstructs ALL candle state from REST 1-min bars regardless of time.
        """
        from auth import API, TOKEN_MANAGER
        from config import INDEX_TOKEN
        import urllib.parse

        if not TOKEN_MANAGER.is_valid():
            log.warning("[CandleEngine] No token for %s — skipping REST warmup", label)
            return 0

        encoded = urllib.parse.quote(INDEX_TOKEN, safe="")
        now     = _now_ist()
        today   = now.date()
        all_closes: list[float] = []   # final list of completed 5-min close prices

        # ── STEP 1: Prior-day seed (for EMA history) ───────────────────────────
        try:
            to_seed   = (today - timedelta(days=1)).isoformat()
            from_seed = (today - timedelta(days=7)).isoformat()
            resp = API.get(f"/historical-candle/{encoded}/1minute/{to_seed}/{from_seed}")
            raw  = list(reversed(resp.get("data", {}).get("candles", [])))
            if raw:
                import pandas as _pd
                df1 = _pd.DataFrame(
                    [[datetime.fromisoformat(c[0][:19]), float(c[4])] for c in raw],
                    columns=["ts", "close"],
                ).set_index("ts").sort_index()
                df5 = df1["close"].resample("5min", offset="15min").last().dropna()
                all_closes.extend(df5.tolist())
                log.info("[CandleEngine] [%s] Historical seed: %d prior-day 5-min bars",
                         label, len(df5))
        except Exception as e:
            log.warning("[CandleEngine] [%s] Historical seed failed: %s", label, e)

        # ── STEP 2: Today's intraday 1-min bars ───────────────────────────────
        from datetime import time as _t
        is_market = now.weekday() < 5 and _t(9, 15) <= now.time() <= _t(15, 30)

        today_1min_bars: list = []   # all of today's raw 1-min candles (IST-aware)
        try:
            if is_market:
                resp    = API.get(f"/historical-candle/intraday/{encoded}/1minute")
                raw_intra = resp.get("data", {}).get("candles", [])
            else:
                from_d = (today - timedelta(days=10)).isoformat()
                resp   = API.get(f"/historical-candle/{encoded}/1minute/{today.isoformat()}/{from_d}")
                raw_intra_full = list(reversed(resp.get("data", {}).get("candles", [])))
                if raw_intra_full:
                    last_date = datetime.fromisoformat(raw_intra_full[-1][0][:19]).date()
                    raw_intra = [c for c in raw_intra_full
                                 if datetime.fromisoformat(c[0][:19]).date() == last_date]
                else:
                    raw_intra = []

            # Parse into list of (ts_aware, open, high, low, close) tuples
            today_1min_bars = [
                (_make_ist(datetime.fromisoformat(c[0][:19])),
                 float(c[1]), float(c[2]), float(c[3]), float(c[4]))
                for c in raw_intra
            ]
            today_1min_bars.sort(key=lambda x: x[0])   # ensure ascending time
            log.info("[CandleEngine] [%s] Fetched %d intraday 1-min bars (up to %s)",
                     label, len(today_1min_bars),
                     today_1min_bars[-1][0].strftime("%H:%M") if today_1min_bars else "N/A")
        except Exception as e:
            log.warning("[CandleEngine] [%s] Intraday fetch failed: %s", label, e)

        # ── STEP 3: Partition today's bars into completed 5-min windows + current partial
        # We need to know which 5-min window each 1-min bar belongs to.
        # A 5-min window [T, T+5) is COMPLETE if its boundary T+5 < now.
        # The partial window is the one containing now.
        # ─────────────────────────────────────────────────────────────────────
        completed_5min_closes_today: list[float] = []
        partial_1min_bars: list      = []   # 1-min bars in the CURRENT (open) 5-min window
        current_5min_bar_ts: Optional[datetime] = None

        if today_1min_bars:
            import pandas as _pd
            # Build a DataFrame for easy resampling
            df1 = _pd.DataFrame(
                [(ts, o, h, l, c) for ts, o, h, l, c in today_1min_bars],
                columns=["ts", "open", "high", "low", "close"],
            ).set_index("ts").sort_index()

            # Completed 5-min windows: resample to 5-min, keep only windows whose
            # boundary (ts + 5min) is strictly in the past
            df5_close = df1["close"].resample("5min", offset="15min").last().dropna()
            df5_open  = df1["open"].resample("5min", offset="15min").first().dropna()
            df5_high  = df1["high"].resample("5min", offset="15min").max().dropna()
            df5_low   = df1["low"].resample("5min", offset="15min").min().dropna()

            # Convert now to a plain naive datetime for comparison.
            # bar_ts from pandas resample index is always naive (we parsed with
            # fromisoformat(c[0][:19]) which strips tz), but pandas.Timestamp
            # arithmetic can produce tz-aware results on some pandas versions.
            # Solution: strip tzinfo from both sides explicitly before comparing.
            now_naive = now.replace(tzinfo=None)

            for bar_ts in df5_close.index:
                # to_pydatetime() converts pandas.Timestamp → Python datetime.
                # .replace(tzinfo=None) guarantees naive regardless of pandas version.
                bar_dt_naive = bar_ts.to_pydatetime().replace(tzinfo=None)
                boundary     = bar_dt_naive + timedelta(minutes=5)
                if boundary <= now_naive:
                    # This 5-min window is fully closed
                    completed_5min_closes_today.append(float(df5_close[bar_ts]))
                else:
                    # This is the current open 5-min window — attach IST for internal use
                    current_5min_bar_ts = _make_ist(bar_dt_naive)
                    break

            log.info("[CandleEngine] [%s] Today completed 5-min bars: %d | current window starts: %s",
                     label, len(completed_5min_closes_today),
                     current_5min_bar_ts.strftime("%H:%M") if current_5min_bar_ts else "N/A")

            # Find 1-min bars that belong to the CURRENT (open) 5-min window
            if current_5min_bar_ts:
                window_open  = current_5min_bar_ts.replace(tzinfo=None)
                window_close = window_open + timedelta(minutes=5)
                partial_1min_bars = [
                    (ts, o, h, l, c) for ts, o, h, l, c in today_1min_bars
                    if window_open <= ts.replace(tzinfo=None) < window_close
                ]
                log.info("[CandleEngine] [%s] Partial 5-min window: %d 1-min bars collected",
                         label, len(partial_1min_bars))

        # ── STEP 4: Merge all completed 5-min closes and load into EMA buffer ──
        all_closes.extend(completed_5min_closes_today)

        with self._lock:
            self._close_buf.clear()
            self._5min_history.clear()
            self._last_5min_fired_at = None  # reset dedup on warmup
            for c in all_closes[-self._close_buf.maxlen:]:
                self._close_buf.append(c)

        log.info("[CandleEngine] [%s] EMA buffer loaded: %d 5-min closes total",
                 label, len(self._close_buf))

        # ── STEP 5: Reconstruct current partial 5-min aggregator ──────────────
        # This is the KEY late-login fix: rebuild 5-min agg from ALL partial 1-min bars
        # so the first WS tick after login immediately continues a correct candle.
        if is_market and partial_1min_bars:
            agg_open  = partial_1min_bars[0][1]   # open of first 1-min bar in window
            agg_high  = max(b[2] for b in partial_1min_bars)
            agg_low   = min(b[3] for b in partial_1min_bars)
            agg_close = partial_1min_bars[-1][4]  # close of last 1-min bar

            with self._lock:
                # Reset any stale state from previous run
                self._5min_agg           = None
                self._5min_close_at      = None
                self._5min_mins_collected = 0
                self._1min               = None
                self._1min_close_at      = None

                # Rebuild 5-min aggregator
                self._5min_agg = _new_candle(agg_open, current_5min_bar_ts)
                self._5min_agg["high"]  = agg_high
                self._5min_agg["low"]   = agg_low
                self._5min_agg["close"] = agg_close
                # CRITICAL: set close_at from NOW (not from last_ts) so boundary thread
                # fires at the correct next 5-min grid boundary regardless of login time
                self._5min_close_at      = self._5min_boundary_for(now)
                self._5min_mins_collected = len(partial_1min_bars)

                # Seed current 1-min candle from the LAST 1-min bar's data
                # so the very first tick after WS connect updates a valid bar
                last_bar_ts, lb_o, lb_h, lb_l, lb_c = partial_1min_bars[-1]
                self._1min = {
                    "open": lb_o, "high": lb_h, "low": lb_l, "close": lb_c,
                    "ts": last_bar_ts, "volume": 0,
                }
                # Next 1-min close = start of last bar + 1 minute
                self._1min_close_at = last_bar_ts.replace(second=0, microsecond=0) + timedelta(minutes=1)

            log.info(
                "[CandleEngine] [%s] 5-min agg rebuilt: window=%s | bars=%d | "
                "O=%.2f H=%.2f L=%.2f C=%.2f | next_close=%s",
                label,
                current_5min_bar_ts.strftime("%H:%M"),
                len(partial_1min_bars),
                agg_open, agg_high, agg_low, agg_close,
                self._5min_close_at.strftime("%H:%M:%S"),
            )
            log.info(
                "[CandleEngine] [%s] 1-min candle seeded: bar=%s | C=%.2f | closes_at=%s",
                label,
                last_bar_ts.strftime("%H:%M"),
                lb_c,
                self._1min_close_at.strftime("%H:%M:%S"),
            )

        elif is_market and not partial_1min_bars:
            # Market is open but no partial bars yet (e.g. exactly on 5-min boundary)
            # Reset all partial state — first tick will create fresh candles
            with self._lock:
                self._5min_agg            = None
                self._5min_close_at       = None
                self._5min_mins_collected  = 0
                self._1min                = None
                self._1min_close_at       = None
            log.info("[CandleEngine] [%s] On 5-min boundary — partial state cleared, "
                     "ready for first tick", label)

        log.info("[CandleEngine] [%s] Complete: %d 5-min closes | market=%s | "
                 "partial_bars=%d",
                 label, len(self._close_buf), is_market, len(partial_1min_bars))
        return len(self._close_buf)

    # ─── Start / Stop ─────────────────────────────────────────────────────────
    def start(self):
        """Start the boundary thread (after warmup). Idempotent — safe to call multiple times."""
        # Guard: if already running and thread is alive, do not spawn a second thread.
        # This prevents duplicate candle fires when main.py and the engine both call start().
        if self._running and self._boundary_thread and self._boundary_thread.is_alive():
            log.info("[CandleEngine] Already running — start() ignored (idempotent)")
            return
        self._running = True
        self._boundary_thread = threading.Thread(
            target=self._boundary_loop, daemon=True, name="candle-boundary"
        )
        self._boundary_thread.start()
        log.info("[CandleEngine] Started (boundary thread running)")

    def stop(self):
        self._running = False
        # Clear callbacks so re-registering on next start is clean.
        # Without this, every paper trading stop/restart appends a new callback
        # and old stale callbacks (pointing to destroyed PaperTrader objects)
        # accumulate and fire on every candle close.
        self._on_5min_cbs.clear()
        self._on_tick_cbs.clear()
        self._on_1min_cbs.clear()
        log.info("[CandleEngine] Stopped")

    # ─── Read API ─────────────────────────────────────────────────────────────
    def get_closes(self) -> list:
        """Thread-safe snapshot of completed 5-min close prices."""
        with self._lock:
            return list(self._close_buf)

    def get_5min_history(self) -> list:
        """Thread-safe snapshot of completed 5-min OHLC candles."""
        with self._lock:
            return list(self._5min_history)

    def current_5min(self) -> Optional[dict]:
        """Live view of currently forming 5-min candle."""
        with self._lock:
            return dict(self._5min_agg) if self._5min_agg else None

    def current_ltp(self) -> float:
        """Latest price from forming 1-min candle."""
        with self._lock:
            return self._1min["close"] if self._1min else 0.0

    def buf_len(self) -> int:
        with self._lock:
            return len(self._close_buf)


# ─── Module-level singleton ───────────────────────────────────────────────────
CANDLE_ENGINE = CandleEngine(close_buf_size=200)