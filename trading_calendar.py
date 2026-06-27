# -*- coding: utf-8 -*-
"""
TRADING CALENDAR  — NSE weekday + holiday guard
=================================================
Single source of truth for "is today an actual NSE trading day".

WHY THIS EXISTS:
  Previously, no strategy entry path checked the day of week or holiday
  calendar at all — only time-of-day (TRADE_START <= now_t < TRADE_END).
  On a Saturday/Sunday/NSE holiday, if the candle engine produced any
  5-min bar (e.g. from cached/replayed data), strategies would still
  evaluate signals and could enter trades.

  This module uses the `holidays` library's NSE (National Stock Exchange
  of India) calendar — a maintained, accurate list of actual NSE trading
  holidays — instead of the previous ad-hoc Upstox API call (which hit
  the wrong endpoint and never actually gated entries).

USAGE:
    from trading_calendar import is_trading_day
    if not is_trading_day():
        # skip entry evaluation entirely
        ...

Falls back to weekday-only logic if the `holidays` package is not
installed, so this never hard-crashes the trading engines.
"""

import logging
from datetime import date

log = logging.getLogger("trading_calendar")

try:
    import holidays as _holidays_lib
    _HOLIDAYS_AVAILABLE = True
except ImportError:
    _HOLIDAYS_AVAILABLE = False
    log.warning(
        "[TradingCalendar] 'holidays' package not installed — falling back "
        "to weekday-only checks (Sat/Sun blocked, but NSE holidays will NOT "
        "be detected). Run: pip install holidays"
    )

# Cache one NSE holiday calendar per year so we don't rebuild it on every call.
_NSE_CALENDAR_CACHE: dict = {}


def _get_nse_calendar(year: int):
    if not _HOLIDAYS_AVAILABLE:
        return None
    cal = _NSE_CALENDAR_CACHE.get(year)
    if cal is None:
        cal = _holidays_lib.NSE(years=year)
        _NSE_CALENDAR_CACHE[year] = cal
    return cal


def is_trading_day(d: date = None) -> bool:
    """
    Returns True only if `d` (default: today) is a real NSE trading day:
      - Mon-Fri (weekday < 5)
      - Not a declared NSE holiday (per the `holidays` library's NSE calendar)
    """
    if d is None:
        d = date.today()

    if d.weekday() >= 5:   # Saturday=5, Sunday=6
        return False

    cal = _get_nse_calendar(d.year)
    if cal is not None and d in cal:
        return False

    return True


def trading_day_block_reason(d: date = None) -> str | None:
    """
    Returns a human-readable reason string if `d` is NOT a trading day,
    or None if it IS a trading day. Useful for log messages.
    """
    if d is None:
        d = date.today()

    if d.weekday() >= 5:
        return f"Non-trading day ({d.strftime('%A')})"

    cal = _get_nse_calendar(d.year)
    if cal is not None and d in cal:
        return f"NSE holiday ({cal.get(d)})"

    return None
