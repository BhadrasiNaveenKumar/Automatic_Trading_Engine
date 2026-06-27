# -*- coding: utf-8 -*-
"""
STRATEGY: SuperTrend + EMA  (ST_EMA)
=====================================
Instruments : NIFTY 50 spot for signal, NIFTY Futures for execution
Indicators  :
    1. SuperTrend (10, 3)  on 5-minute candles
    2. 100 EMA             on 15-minute candles

Signal rules :
    BUY  when 5-min bar CLOSES with
        • 15-min price is ABOVE 100 EMA
        • 5-min SuperTrend gives BUY  (price > ST lower band / uptrend)

    SELL when 5-min bar CLOSES with
        • 15-min price is BELOW 100 EMA
        • 5-min SuperTrend gives SELL (price < ST upper band / downtrend)

    EXIT when ST reverses on 5-min candle (or 15:15 force-exit)

Execution : Entry on NIFTY Futures (auto-contract rollover on expiry)
Capital   : 50% of assigned capital (paper or live)

Performance: All indicator math vectorised with numpy; EMA/ST cached per bar.
"""

import math
import logging
import numpy as np
from collections import deque
from datetime import time, datetime, date
from typing import Optional

log = logging.getLogger("strategy_st_ema")

# ── Strategy constants ─────────────────────────────────────────────────────────
ST_PERIOD          = 10
ST_MULTIPLIER      = 3.0
EMA_15M_BUY_PERIOD  = 100   # 100 EMA on 15-min — BUY filter (price must be ABOVE)
EMA_15M_SELL_PERIOD = 200   # 200 EMA on 15-min — SELL filter (price must be BELOW)
# Backward-compat alias used in paper_trading_st warmup calc
EMA_15M_PERIOD      = EMA_15M_SELL_PERIOD   # use the larger (200) for warmup sizing
TRADE_START   = time(9, 30)
TRADE_END     = time(15, 15)
FORCE_EXIT    = time(15, 15)
STRATEGY_ID   = "st_ema"
STRATEGY_NAME = "SuperTrend + EMA"

# ─────────────────────────────────────────────────────────────────────────────
# LOW-LATENCY SUPERTREND (incremental, O(1) per bar)
# ─────────────────────────────────────────────────────────────────────────────

class SuperTrendState:
    """
    Rolling incremental SuperTrend calculator.
    Maintains only the last value — O(1) update on each new bar.
    Uses Wilder smoothed ATR (same as most platforms).
    """
    __slots__ = (
        "period", "multiplier",
        "_atr", "_prev_close",
        "upper_band", "lower_band",
        "direction",          # +1 = uptrend (BUY), -1 = downtrend (SELL)
        "_prev_upper", "_prev_lower",
        "_initialized", "_warmup_highs", "_warmup_lows",
        "_warmup_closes", "_warmup_trs",
    )

    def __init__(self, period: int = ST_PERIOD, multiplier: float = ST_MULTIPLIER):
        self.period      = period
        self.multiplier  = multiplier
        self._atr        = None
        self._prev_close = None
        self.upper_band  = None
        self.lower_band  = None
        self.direction   = 0        # 0 = undetermined
        self._prev_upper = None
        self._prev_lower = None
        self._initialized = False
        self._warmup_highs  = []
        self._warmup_lows   = []
        self._warmup_closes = []
        self._warmup_trs    = []

    def update(self, high: float, low: float, close: float) -> Optional[int]:
        """
        Update with a new completed bar.
        Returns:
            +1  if SuperTrend direction is BUY  (uptrend)
            -1  if SuperTrend direction is SELL (downtrend)
            None if still in warmup
        """
        # True Range
        if self._prev_close is not None:
            tr = max(high - low,
                     abs(high - self._prev_close),
                     abs(low  - self._prev_close))
        else:
            tr = high - low

        if not self._initialized:
            self._warmup_highs.append(high)
            self._warmup_lows.append(low)
            self._warmup_closes.append(close)
            self._warmup_trs.append(tr)
            self._prev_close = close
            if len(self._warmup_trs) >= self.period:
                # Bootstrap ATR as simple average of first N bars
                self._atr = sum(self._warmup_trs) / self.period
                mid = (self._warmup_highs[-1] + self._warmup_lows[-1]) / 2
                self.upper_band = mid + self.multiplier * self._atr
                self.lower_band = mid - self.multiplier * self._atr
                self._prev_upper = self.upper_band
                self._prev_lower = self.lower_band
                self.direction   = +1 if close > self.lower_band else -1
                self._initialized = True
            return None

        # Wilder ATR update: ATR = (ATR*(N-1) + TR) / N
        self._atr = (self._atr * (self.period - 1) + tr) / self.period

        mid  = (high + low) / 2
        raw_upper = mid + self.multiplier * self._atr
        raw_lower = mid - self.multiplier * self._atr

        # Band locking: prevent bands from moving against position
        final_upper = (min(raw_upper, self._prev_upper)
                       if self._prev_close > self._prev_upper else raw_upper)
        final_lower = (max(raw_lower, self._prev_lower)
                       if self._prev_close < self._prev_lower else raw_lower)

        # Direction flip
        if self.direction == +1:
            if close < final_lower:
                self.direction = -1
        else:
            if close > final_upper:
                self.direction = +1

        self.upper_band  = final_upper
        self.lower_band  = final_lower
        self._prev_upper = final_upper
        self._prev_lower = final_lower
        self._prev_close = close
        return self.direction

    def is_buy(self)  -> bool: return self.direction == +1
    def is_sell(self) -> bool: return self.direction == -1
    def is_ready(self)-> bool: return self._initialized

    def reset(self):
        self.__init__(self.period, self.multiplier)


# ─────────────────────────────────────────────────────────────────────────────
# 15-MINUTE EMA STATE  (rolling from 5-min closes, resampled)
# ─────────────────────────────────────────────────────────────────────────────

class EMA15MState:
    """
    Maintains 100-period EMA on 15-minute candles.
    Fed from 5-min closes: every 3 bars → one 15-min bar.
    Tracks an in-progress 15-min candle close (uses last 5-min close = 15-min close).
    """
    __slots__ = (
        "period", "_ema", "_count_5min", "_current_15m_close",
        "_initialized", "_warmup_closes",
    )

    def __init__(self, period: int = EMA_15M_PERIOD):
        self.period              = period
        self._ema                = None
        self._count_5min         = 0
        self._current_15m_close  = None
        self._initialized        = False
        self._warmup_closes      = []

    def update_5min(self, close_5m: float, bar_ts: datetime) -> Optional[float]:
        """
        Call on every 5-min close.
        Returns current 15-min EMA value (or None if in warmup).
        15-min bar completes at: 09:30, 09:45, 10:00, 10:15, ...
        We align on IST minute: minute % 15 == 0 (after the 3rd 5-min bar).
        """
        minute = bar_ts.minute
        # 5-min bars land at :00,:05,:10,:15,:20,:25,:30,:35,:40,:45,:50,:55
        # A 15-min bar closes at :15, :30, :45, :00
        # Simplest: count mod 3 from 09:15 open
        self._count_5min += 1
        self._current_15m_close = close_5m

        # Every 3rd 5-min bar = one completed 15-min bar
        if self._count_5min % 3 != 0:
            return self._ema  # partial 15m candle, return last EMA

        c = close_5m

        if not self._initialized:
            self._warmup_closes.append(c)
            if len(self._warmup_closes) >= self.period:
                arr  = np.array(self._warmup_closes, dtype=float)
                k    = 2 / (self.period + 1)
                ema  = arr[0]
                for v in arr[1:]:
                    ema = v * k + ema * (1 - k)
                self._ema         = ema
                self._initialized = True
            return self._ema
        else:
            k = 2 / (self.period + 1)
            self._ema = c * k + self._ema * (1 - k)
            return self._ema

    @property
    def value(self) -> Optional[float]:
        return self._ema

    def is_ready(self) -> bool:
        return self._initialized

    def reset(self):
        self.__init__(self.period)


# ─────────────────────────────────────────────────────────────────────────────
# SIGNAL ENGINE  (stateful, thread-safe-via-caller)
# ─────────────────────────────────────────────────────────────────────────────

class StEmaSignalEngine:
    """
    Combines SuperTrend (5-min) + dual EMA on 15-min for signal generation.

    Rules (from RULES sheet):
        BUY  : 5-min ST = BUY  AND 15-min price ABOVE 100 EMA
        SELL : 5-min ST = SELL AND 15-min price BELOW 200 EMA
        EXIT : ST reverses on 5-min candle  OR  15:15 force-exit

    Usage (called by paper_trading_st.py / live_trading_st.py):
        engine = StEmaSignalEngine()
        signal = engine.on_5min_bar(high, low, close, bar_ts)
        # signal: "BUY" | "SELL" | "EXIT_LONG" | "EXIT_SHORT" | None
    """

    def __init__(self):
        self.st     = SuperTrendState(ST_PERIOD, ST_MULTIPLIER)
        self.ema100 = EMA15MState(EMA_15M_BUY_PERIOD)   # 100-period 15-min EMA → BUY filter
        self.ema200 = EMA15MState(EMA_15M_SELL_PERIOD)  # 200-period 15-min EMA → SELL filter
        # backward-compat alias so existing code referencing .ema15 still works
        self.ema15  = self.ema100
        self._prev_direction = 0   # previous ST direction to detect reversal

    def on_5min_bar(self,
                    high:   float,
                    low:    float,
                    close:  float,
                    bar_ts: datetime,
                    current_position: Optional[str] = None  # "LONG"|"SHORT"|None
                    ) -> Optional[str]:
        """
        Process a completed 5-min bar.
        Updates:
          • SuperTrend (5-min, every bar)
          • EMA100 on 15-min (updates every 3 bars — BUY filter)
          • EMA200 on 15-min (updates every 3 bars — SELL filter)

        Signal rules (per RULES sheet):
          BUY  : ST=BUY  AND spot > EMA100(15-min)
          SELL : ST=SELL AND spot < EMA200(15-min)
          EXIT : ST reverses  (EXIT_LONG / EXIT_SHORT)

        Returns: "BUY" | "SELL" | "EXIT_LONG" | "EXIT_SHORT" | None
        """
        st_dir    = self.st.update(high, low, close)
        ema100    = self.ema100.update_5min(close, bar_ts)
        ema200    = self.ema200.update_5min(close, bar_ts)
        cur_t     = bar_ts.time()

        # ── Warmup: need ST + at least one EMA ready ──────────────────────────
        # For BUY we only need ema100; for SELL we need ema200.
        # Report warming status per indicator.
        if st_dir is None:
            log.debug("[ST_EMA] [%s] ST warming (%d/%d bars)",
                      bar_ts.strftime("%H:%M"),
                      len(self.st._warmup_trs), ST_PERIOD)
            self._prev_direction = 0
            return None

        self._prev_direction = st_dir

        # ── Exit detection — only needs ST direction ──────────────────────────
        if current_position == "LONG" and st_dir == -1:
            log.info("[ST_EMA] [%s] EXIT_LONG — ST reversed to SELL. Price=%.2f ST_lower=%.2f",
                     bar_ts.strftime("%H:%M"), close, self.st.lower_band or 0)
            return "EXIT_LONG"

        if current_position == "SHORT" and st_dir == +1:
            log.info("[ST_EMA] [%s] EXIT_SHORT — ST reversed to BUY. Price=%.2f ST_upper=%.2f",
                     bar_ts.strftime("%H:%M"), close, self.st.upper_band or 0)
            return "EXIT_SHORT"

        # ── Entry detection ───────────────────────────────────────────────────
        if current_position is not None:
            return None   # already in trade — no new entry signal

        if not (TRADE_START <= cur_t < TRADE_END):
            return None

        st_buy  = st_dir == +1
        st_sell = st_dir == -1

        # BUY: needs EMA100 ready AND price above EMA100(15-min)
        if st_buy and ema100 is not None and close > ema100:
            log.info(
                "[ST_EMA] [%s] *** BUY SIGNAL *** | SPOT=%.2f | ST=UP | "                "EMA100(15m)=%.2f (price ABOVE) | ST_lower=%.2f",
                bar_ts.strftime("%H:%M"), close, ema100, self.st.lower_band or 0,
            )
            return "BUY"

        # SELL: needs EMA200 ready AND price below EMA200(15-min)
        if st_sell and ema200 is not None and close < ema200:
            log.info(
                "[ST_EMA] [%s] *** SELL SIGNAL *** | SPOT=%.2f | ST=DN | "                "EMA200(15m)=%.2f (price BELOW) | ST_upper=%.2f",
                bar_ts.strftime("%H:%M"), close, ema200, self.st.upper_band or 0,
            )
            return "SELL"

        # Log why no signal was generated
        buy_block  = "" if (ema100 is None) else ("above" if close > ema100 else "below")
        sell_block = "" if (ema200 is None) else ("below" if close < ema200 else "above")
        log.debug(
            "[ST_EMA] [%s] No signal | ST=%s | SPOT=%.2f | "            "EMA100=%s | EMA200=%s | price_vs_e100=%s | price_vs_e200=%s",
            bar_ts.strftime("%H:%M"),
            "UP" if st_buy else "DN",
            close,
            f"{ema100:.2f}" if ema100 else "warming",
            f"{ema200:.2f}" if ema200 else "warming",
            buy_block or "EMA100 warming",
            sell_block or "EMA200 warming",
        )
        return None

    def is_ready(self) -> bool:
        """True once ST is ready AND at least one EMA is ready."""
        return self.st.is_ready() and (self.ema100.is_ready() or self.ema200.is_ready())

    def status(self) -> dict:
        """Snapshot of all indicator state — used by bar log and trade sheet."""
        return {
            # SuperTrend
            "st_ready":     self.st.is_ready(),
            "st_direction":  self._prev_direction,
            "st_upper":      round(self.st.upper_band, 2) if self.st.upper_band else None,
            "st_lower":      round(self.st.lower_band, 2) if self.st.lower_band else None,
            # EMA100 on 15-min (BUY filter)
            "ema100_ready":  self.ema100.is_ready(),
            "ema100_value":  round(self.ema100.value, 2) if self.ema100.value else None,
            # EMA200 on 15-min (SELL filter)
            "ema200_ready":  self.ema200.is_ready(),
            "ema200_value":  round(self.ema200.value, 2) if self.ema200.value else None,
            # backward-compat: keep ema15_value pointing to ema100 (BUY filter)
            "ema_ready":     self.ema100.is_ready(),
            "ema15_value":   round(self.ema100.value, 2) if self.ema100.value else None,
        }

    def warmup_from_history(self, candles: list) -> int:
        """
        Replay historical OHLC candles to prime ST + EMA15 before live bars start.

        candles: list of dicts with keys {ts, open, high, low, close}
                 in ascending time order — as returned by
                 CANDLE_ENGINE.get_5min_history().

        Returns the number of bars replayed.

        This must be called AFTER reset() and BEFORE the first live _on_5min_bar
        call, otherwise ST and EMA15 start from zero and show warming for many bars.
        """
        if not candles:
            log.warning("[ST_EMA] warmup_from_history: no candles supplied — indicators start cold")
            return 0

        self.reset()  # ensure clean state before replaying
        replayed = 0
        for c in candles:
            high  = float(c.get("high",  c.get("close", 0)))
            low   = float(c.get("low",   c.get("close", 0)))
            close = float(c.get("close", 0))
            ts    = c.get("ts")
            if not isinstance(ts, datetime):
                try:
                    ts = datetime.fromisoformat(str(ts))
                except Exception:
                    ts = datetime.now()
            if close <= 0:
                continue
            self.st.update(high, low, close)
            self.ema100.update_5min(close, ts)   # BUY filter — 100-period 15-min EMA
            self.ema200.update_5min(close, ts)   # SELL filter — 200-period 15-min EMA
            if self.st.direction != 0:
                self._prev_direction = self.st.direction
            replayed += 1

        s = self.status()
        log.info(
            "[ST_EMA] Warmup complete: %d bars replayed | "
            "ST=%s (lower=%.2f upper=%.2f) | "
            "EMA100(15m)=%s | EMA200(15m)=%s",
            replayed,
            "READY" if s["st_ready"] else "NOT READY",
            s.get("st_lower") or 0.0,
            s.get("st_upper") or 0.0,
            f"{s['ema100_value']:.2f}" if s["ema100_value"] else "warming",
            f"{s['ema200_value']:.2f}" if s["ema200_value"] else "warming",
        )
        return replayed

    def reset(self):
        self.st.reset()
        self.ema100.reset()
        self.ema200.reset()
        self.ema15 = self.ema100
        self._prev_direction = 0


# ─────────────────────────────────────────────────────────────────────────────
# NIFTY FUTURES HELPER — auto-rollover on expiry
# ─────────────────────────────────────────────────────────────────────────────

class NiftyFuturesManager:
    """
    Auto-resolves the active NIFTY futures contract.
    Rolls over when expiry date is today or in the past.
    Caches instrument_key to avoid repeated API calls.
    """

    FUTURES_UNDERLYING = "NSE_INDEX|Nifty 50"

    def __init__(self):
        self._cache: Optional[dict] = None   # {instrument_key, expiry_date, symbol}
        self._last_check: float     = 0

    def get_active_contract(self, force_refresh: bool = False) -> dict:
        """
        Returns dict: {instrument_key, expiry_date, symbol, lot_size}

        Strategy (fastest-first, no silent API spam):
          1. Serve from cache if valid and < 1 hour old.
          2. Try Upstox /v2/market-quote/ltp to VERIFY a directly-constructed key.
          3. If LTP confirms the key is live, store in cache and return.
          4. If LTP fails (403/WS-only restriction), fall back to computed key
             and CACHE it so no further API retries happen until next day/expiry.

        Why not /option/contract or /market-quote/instruments?
          /option/contract  — requires expiry_date param; only returns CE/PE options.
          /market-quote/instruments — does not exist on Upstox v2 (HTTP 404).
          The correct approach is direct key construction from the known Upstox
          trading symbol format + LTP ping to confirm the key resolves.
        """
        import time as _time
        import requests
        from auth import auth_headers
        from config import UPSTOX_BASE, LOT_SIZE

        today = date.today()
        cache = self._cache

        # ── Cache hit ─────────────────────────────────────────────────────────
        if cache and not force_refresh:
            exp = cache.get("expiry_date")
            # Serve cache if: expiry is in the future AND cache is < 6 hours old
            if exp and exp > today and (_time.time() - self._last_check < 21600):
                return cache

        # ── Step 1: Compute contract from expiry schedule (zero API calls) ───
        # NIFTY futures expiry = last Thursday of every month.
        # Upstox trading symbol: NIFTY<DDMMMYY>FUT  e.g. NIFTY25JUN26FUT
        # Upstox instrument_key: NSE_FO|<trading_symbol>
        exp_date = self._compute_fallback_expiry(today)
        from config import LOT_SIZE as LS
        sym  = f"NIFTY{exp_date.strftime('%d%b%y').upper()}FUT"
        ikey = f"NSE_FO|{sym}"

        # ── Step 2: Verify with a single LTP ping (uses market-quote/ltp) ────
        # This confirms the computed instrument_key is accepted by Upstox.
        # If the LTP returns a valid price the key is correct; if it returns
        # 403/error (WS-only, no static IP) we fall through and cache as-is.
        # Either way we ONLY attempt this ONCE per session (cache stores result).
        verified_ltp = None
        try:
            resp = requests.get(
                f"{UPSTOX_BASE}/market-quote/ltp",
                headers=auth_headers(),
                params={"instrument_key": ikey},
                timeout=5,
            )
            if resp.status_code == 200:
                data = resp.json().get("data", {})
                for v in data.values():
                    lp = float(v.get("last_price", 0) or 0)
                    if lp > 0:
                        verified_ltp = lp
                        break
                log.info("[FUT] Contract verified via LTP: %s | LTP=%.2f | Key=%s",
                         sym, verified_ltp or 0, ikey)
            else:
                # 403 = WebSocket-only account (no static IP), key may still be correct
                log.info("[FUT] LTP ping HTTP %d — caching computed key anyway: %s",
                         resp.status_code, ikey)
        except Exception as e:
            log.info("[FUT] LTP ping error (%s) — caching computed key: %s", e, ikey)

        # ── Store in cache (regardless of LTP result) ─────────────────────────
        # Cache for the rest of the session so we never spam the API per bar.
        self._cache = {
            "instrument_key": ikey,
            "expiry_date":    exp_date,
            "symbol":         sym,
            "lot_size":       LS,
            "verified_ltp":   verified_ltp,
        }
        self._last_check = _time.time()
        log.info("[FUT] Active contract cached: %s | Expiry=%s | Lot=%d | Key=%s%s",
                 sym, exp_date, LS, ikey,
                 f" | LTP=₹{verified_ltp:.2f}" if verified_ltp else " | LTP=unconfirmed (REST restricted)")
        return self._cache

    def _compute_fallback_expiry(self, today: date) -> date:
        """Fallback: NIFTY futures expire on last Thursday of every month."""
        from calendar import monthrange
        year, month = today.year, today.month
        # Last Thursday of current month
        _, last_day = monthrange(year, month)
        for d in range(last_day, 0, -1):
            candidate = date(year, month, d)
            if candidate.weekday() == 3:   # Thursday = 3
                if candidate >= today:
                    return candidate
                break
        # Next month
        if month == 12:
            year, month = year + 1, 1
        else:
            month += 1
        _, last_day = monthrange(year, month)
        for d in range(last_day, 0, -1):
            candidate = date(year, month, d)
            if candidate.weekday() == 3:
                return candidate
        return today  # should never reach here

    def get_ltp(self) -> Optional[float]:
        """
        Get live LTP for the active futures contract.
        Returns float price or None if unavailable (e.g. 403 WS-only account).
        """
        import requests
        from auth import auth_headers
        from config import UPSTOX_BASE
        try:
            contract = self.get_active_contract()
            resp = requests.get(
                f"{UPSTOX_BASE}/market-quote/ltp",
                headers=auth_headers(),
                params={"instrument_key": contract["instrument_key"]},
                timeout=5,
            )
            if resp.status_code == 200:
                data = resp.json().get("data", {})
                for v in data.values():
                    ltp = float(v.get("last_price", 0) or 0)
                    if ltp > 0:
                        return ltp
            elif resp.status_code == 403:
                # 403 = WebSocket-only plan (no static IP) — LTP via REST is blocked.
                # Return the last verified_ltp from cache as a best-effort proxy.
                cached_ltp = (self._cache or {}).get("verified_ltp")
                if cached_ltp:
                    log.debug("[FUT] LTP REST blocked (403) — using cached LTP %.2f", cached_ltp)
                    return cached_ltp
        except Exception as e:
            log.debug("[FUT] LTP fetch failed: %s", e)
        return None

    def is_rolling(self) -> bool:
        """True if today is expiry day — contract will roll at day end."""
        if not self._cache:
            return False
        return self._cache.get("expiry_date") == date.today()


# ─── Module-level shared instances ───────────────────────────────────────────
# One engine per process; paper_trading_st.py and live_trading_st.py import these.
SIGNAL_ENGINE    = StEmaSignalEngine()
FUTURES_MANAGER  = NiftyFuturesManager()
