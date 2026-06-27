# -*- coding: utf-8 -*-
"""
STRATEGY MODULE — EMA Crossover, exact same logic as original
Signal rules (unchanged):
    BUY  entry : EMA_39 crosses above EMA_87
    SELL entry : EMA_57 crosses below EMA_61
    BUY  exit  : EMA_39 drops below EMA_87
    SELL exit  : EMA_57 rises above EMA_61
    Force exit : 15:15 or next-day open
"""

import numpy as np
import pandas as pd
import talib
import logging
from datetime import time

from config import (
    EMA_BUY_SHORT, EMA_BUY_LONG, EMA_SELL_SHORT, EMA_SELL_LONG,
    LOT_SIZE, STRIKE_OFFSET_BUY, STRIKE_OFFSET_SELL, STRIKE_STEP,
)

log = logging.getLogger("strategy")

TRADE_START  = time(9, 30)
TRADE_END    = time(15, 15)
FORCE_EXIT   = time(15, 15)

# ─── EMA computation ──────────────────────────────────────────────────────────
def compute_emas(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    c = df["Close"].values
    df[f"EMA_{EMA_BUY_SHORT}"]  = talib.EMA(c, EMA_BUY_SHORT)
    df[f"EMA_{EMA_BUY_LONG}"]   = talib.EMA(c, EMA_BUY_LONG)
    df[f"EMA_{EMA_SELL_SHORT}"] = talib.EMA(c, EMA_SELL_SHORT)
    df[f"EMA_{EMA_SELL_LONG}"]  = talib.EMA(c, EMA_SELL_LONG)
    return df

def compute_live_emas(closes: list) -> dict:
    """
    Compute EMA values on a rolling close list (for live/paper trading).
    BUG FIX: Returns float('nan') for each key if the array is too short
    for TA-Lib (instead of crashing or returning a partial array), so callers
    can safely guard with math.isnan() checks.
    """
    arr = np.array(closes, dtype=float)
    result = {}
    for period, key in [
        (EMA_BUY_SHORT,  f"EMA_{EMA_BUY_SHORT}"),
        (EMA_BUY_LONG,   f"EMA_{EMA_BUY_LONG}"),
        (EMA_SELL_SHORT, f"EMA_{EMA_SELL_SHORT}"),
        (EMA_SELL_LONG,  f"EMA_{EMA_SELL_LONG}"),
    ]:
        if len(arr) < period:
            result[key] = float("nan")
        else:
            val = talib.EMA(arr, period)[-1]
            result[key] = float(val)
    return result

# ─── Signal detection (same conditions as original) ──────────────────────────
def is_buy_entry(emas_now: dict, emas_prev: dict) -> bool:
    """
    EMA_BUY_SHORT crosses ABOVE EMA_BUY_LONG (fast crosses above slow).
    BUG FIX: Use .get() with NaN default and guard against NaN values from
    TA-Lib (returned for early/warmup bars), matching the same pattern as
    is_sell_entry. Previously bare dict access could KeyError or silently
    misfire when NaN comparisons return False unpredictably.
    """
    import math
    e_short_now  = emas_now.get(f"EMA_{EMA_BUY_SHORT}",  float("nan"))
    e_long_now   = emas_now.get(f"EMA_{EMA_BUY_LONG}",   float("nan"))
    e_short_prev = emas_prev.get(f"EMA_{EMA_BUY_SHORT}", float("nan"))
    e_long_prev  = emas_prev.get(f"EMA_{EMA_BUY_LONG}",  float("nan"))

    # Guard against NaN (TA-Lib returns NaN for early bars)
    if any(math.isnan(v) for v in [e_short_now, e_long_now, e_short_prev, e_long_prev]):
        return False

    crossed_above_now = e_short_now  > e_long_now
    was_below_prev    = e_short_prev <= e_long_prev
    return crossed_above_now and was_below_prev

def is_sell_entry(emas_now: dict, emas_prev: dict) -> bool:
    """
    EMA_57 crosses BELOW EMA_61 (fast crosses below slow).
    BUG FIX: EMA_57 and EMA_61 are very close periods so the crossover
    window can be as short as one 5-min bar. We also allow a 1-bar
    'just-crossed' window: if prev was above/equal AND now is below,
    signal fires. Additionally we guard against NaN values that TA-Lib
    can return when the close array is too short.
    """
    e_short_now  = emas_now.get(f"EMA_{EMA_SELL_SHORT}", float("nan"))
    e_long_now   = emas_now.get(f"EMA_{EMA_SELL_LONG}",  float("nan"))
    e_short_prev = emas_prev.get(f"EMA_{EMA_SELL_SHORT}", float("nan"))
    e_long_prev  = emas_prev.get(f"EMA_{EMA_SELL_LONG}",  float("nan"))

    # Guard against NaN (TA-Lib returns NaN for early bars)
    import math
    if any(math.isnan(v) for v in [e_short_now, e_long_now, e_short_prev, e_long_prev]):
        return False

    crossed_below_now = e_short_now  < e_long_now
    was_above_prev    = e_short_prev >= e_long_prev
    return crossed_below_now and was_above_prev

def is_buy_exit(emas_now: dict) -> bool:
    """
    EMA_BUY_SHORT drops below EMA_BUY_LONG.
    BUG FIX: Use .get() with NaN default and guard against NaN,
    matching the same pattern as is_sell_exit.
    """
    import math
    e_short = emas_now.get(f"EMA_{EMA_BUY_SHORT}", float("nan"))
    e_long  = emas_now.get(f"EMA_{EMA_BUY_LONG}",  float("nan"))
    if math.isnan(e_short) or math.isnan(e_long):
        return False
    return e_short < e_long

def is_sell_exit(emas_now: dict) -> bool:
    """EMA_57 rises back above EMA_61."""
    e_short = emas_now.get(f"EMA_{EMA_SELL_SHORT}", float("nan"))
    e_long  = emas_now.get(f"EMA_{EMA_SELL_LONG}",  float("nan"))
    import math
    if math.isnan(e_short) or math.isnan(e_long):
        return False
    return e_short > e_long

# ─── Strike calc ──────────────────────────────────────────────────────────────
def calc_strike(price: float, trade_type: str) -> int:
    atm = round(price / STRIKE_STEP) * STRIKE_STEP
    return atm + (STRIKE_OFFSET_BUY if trade_type == "BUY" else STRIKE_OFFSET_SELL)

# ─── PnL ──────────────────────────────────────────────────────────────────────
def calc_pnl(trade_type: str, ce_entry: float, pe_entry: float,
             ce_exit: float, pe_exit: float) -> tuple:
    if trade_type == "BUY":
        pnl_pts = (ce_exit - ce_entry) - (pe_exit - pe_entry)
    else:
        pnl_pts = -(ce_exit - ce_entry) + (pe_exit - pe_entry)
    pnl_inr = pnl_pts * LOT_SIZE
    pnl_pct = pnl_pts / (ce_entry + pe_entry) * 100
    return pnl_pts, pnl_inr, pnl_pct

# ─── Margin ───────────────────────────────────────────────────────────────────
def calculate_margin(spot: float, ce_price: float, pe_price: float) -> float:
    from config import MARGIN_PCT, MARGIN_MULTIPLIER
    m1 = MARGIN_PCT * spot * LOT_SIZE
    m2 = (ce_price + pe_price) * LOT_SIZE * MARGIN_MULTIPLIER
    return max(m1, m2)

# ─── Exit reason checker ─────────────────────────────────────────────────────
def check_exit_reason(
    pos_type:   str,
    emas_now:   dict,
    cur_time:   time,
    entry_date,
    trade_date,
) -> str | None:
    if pos_type == "BUY"  and is_buy_exit(emas_now):
        return "EMA CROSS"
    if pos_type == "SELL" and is_sell_exit(emas_now):
        return "EMA CROSS"
    if trade_date != entry_date:
        return "FORCE EXIT (NEXT DAY OPEN)"
    if cur_time >= FORCE_EXIT:
        return "FORCE EXIT 15:15"
    return None

# ─── Backtest loop (original logic, minimal changes) ─────────────────────────
def run_backtest(df: pd.DataFrame, opt_map: dict) -> list[dict]:
    """
    Original strategy loop — uses prebuilt opt_map for historical prices.
    Returns list of completed trade dicts.
    """
    df = compute_emas(df)
    ema_buy_s  = df[f"EMA_{EMA_BUY_SHORT}"].values
    ema_buy_l  = df[f"EMA_{EMA_BUY_LONG}"].values
    ema_sell_s = df[f"EMA_{EMA_SELL_SHORT}"].values
    ema_sell_l = df[f"EMA_{EMA_SELL_LONG}"].values

    trades = []
    pos    = 0
    trade  = None

    for i in range(1, len(df)):
        row  = df.iloc[i]
        dt   = row["Datetime"]
        price      = row["Close"]
        expiry     = row["Expiry"]
        cur_time   = row["Time"]

        # ── ENTRY ─────────────────────────────────────────────────────
        if pos == 0 and TRADE_START <= cur_time < TRADE_END:

            buy_sig  = ema_buy_s[i]  > ema_buy_l[i]  and ema_buy_s[i-1]  <= ema_buy_l[i-1]
            sell_sig = ema_sell_s[i] < ema_sell_l[i] and ema_sell_s[i-1] >= ema_sell_l[i-1]

            if buy_sig or sell_sig:
                t_type  = "BUY" if buy_sig else "SELL"
                strike  = calc_strike(price, t_type)
                ce      = opt_map.get((dt, expiry, strike, "CE"), np.nan)
                pe      = opt_map.get((dt, expiry, strike, "PE"), np.nan)

                if np.isnan(ce) or np.isnan(pe):
                    continue

                margin = calculate_margin(price, ce, pe)
                trade  = {
                    "Type":        t_type,
                    "Entry":       dt,
                    "Entry Date":  dt.date(),
                    "Spot":        price,
                    "Strike":      strike,
                    "CE Entry":    ce,
                    "PE Entry":    pe,
                    "Expiry":      expiry,
                    "EMA":         f"{EMA_BUY_SHORT}-{EMA_BUY_LONG}" if buy_sig
                                   else f"{EMA_SELL_SHORT}-{EMA_SELL_LONG}",
                    "Margin":      margin,
                }
                pos = 1 if buy_sig else -1

        # ── EXIT ──────────────────────────────────────────────────────
        elif pos != 0:
            exit_flag = False
            reason    = ""

            if pos == 1 and ema_buy_s[i] < ema_buy_l[i]:
                exit_flag, reason = True, "EMA CROSS"
            elif pos == -1 and ema_sell_s[i] > ema_sell_l[i]:
                exit_flag, reason = True, "EMA CROSS"
            elif dt.date() != trade["Entry Date"]:
                exit_flag, reason = True, "FORCE EXIT (NEXT DAY OPEN)"
            elif cur_time >= FORCE_EXIT:
                exit_flag, reason = True, "FORCE EXIT 15:15"

            if exit_flag:
                ce_exit = opt_map.get((dt, trade["Expiry"], trade["Strike"], "CE"), np.nan)
                pe_exit = opt_map.get((dt, trade["Expiry"], trade["Strike"], "PE"), np.nan)

                if np.isnan(ce_exit) or np.isnan(pe_exit):
                    continue

                pnl_pts, pnl_inr, pnl_pct = calc_pnl(
                    trade["Type"], trade["CE Entry"], trade["PE Entry"], ce_exit, pe_exit
                )
                trade.update({
                    "Exit":              dt,
                    "CE Exit":           ce_exit,
                    "PE Exit":           pe_exit,
                    "Exit Reason":       reason,
                    "PnL":               round(pnl_inr, 2),
                    "PnL%":              round(pnl_pct, 4),
                    "Return on Margin%": round(pnl_inr / trade["Margin"] * 100, 4),
                })
                trades.append(trade)
                pos   = 0
                trade = None

    log.info("Backtest done: %d trades", len(trades))
    return trades