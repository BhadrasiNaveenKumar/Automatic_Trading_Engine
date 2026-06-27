# -*- coding: utf-8 -*-
"""
REMINDERS MODULE v4.0 — Heartbeat, EOD Summary, Non-Blocking Telegram
======================================================================
Changes from v3.0:
  1. All _send() calls are non-blocking background daemon threads
  2. Heartbeat every HEARTBEAT_INTERVAL_MIN during market hours
     (WS status, position, daily PnL, tick age)
  3. EOD summary at 15:31 queries real trade stats from order_book

All existing reminders (pre-market, market-open, expiry warn, weekly): UNCHANGED
"""

import logging
import threading
import time
from datetime import datetime, date, timedelta

import requests

from config import (
    TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
    REMINDER_RELOGIN_HOUR, REMINDER_RELOGIN_MIN,
    REMINDER_MARKET_OPEN_H, REMINDER_MARKET_OPEN_M,
    REMINDER_EOD_HOUR, REMINDER_EOD_MIN,
    EXPIRY_WARN_DAYS_BEFORE,
    HEARTBEAT_INTERVAL_MIN,
)

log = logging.getLogger("reminders")


# ─── Non-blocking Telegram ────────────────────────────────────────────────────
def _send(msg: str):
    """Fire-and-forget Telegram send — never blocks caller."""
    def _do():
        if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
            log.info("[REMINDER] %s", msg.replace("\n", " | "))
            return
        try:
            requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "Markdown"},
                timeout=5,
            )
        except Exception as e:
            log.warning("[REMINDER] Telegram send failed: %s", e)
    threading.Thread(target=_do, daemon=True, name="tg-reminder").start()


# ─── Scheduler helpers ────────────────────────────────────────────────────────
def _secs_until(hour: int, minute: int, second: int = 0) -> float:
    now   = datetime.now()
    today = now.replace(hour=hour, minute=minute, second=second, microsecond=0)
    if today <= now:
        today += timedelta(days=1)
    return (today - now).total_seconds()


def _run_daily(hour: int, minute: int, callback, name: str):
    def _loop():
        while True:
            wait = _secs_until(hour, minute)
            log.debug("[REMINDER] '%s' fires in %.0fs (%02d:%02d)", name, wait, hour, minute)
            time.sleep(wait)
            try:
                callback()
            except Exception as e:
                log.error("[REMINDER] '%s' error: %s", name, e)
    threading.Thread(target=_loop, daemon=True, name=f"reminder_{name}").start()
    log.info("[REMINDER] '%s' scheduled daily at %02d:%02d", name, hour, minute)


def _run_weekly(weekday: int, hour: int, minute: int, callback, name: str):
    def _loop():
        while True:
            now  = datetime.now()
            days = (weekday - now.weekday()) % 7 or 7
            nxt  = now.replace(hour=hour, minute=minute, second=0, microsecond=0) + timedelta(days=days)
            time.sleep(max(0, (nxt - datetime.now()).total_seconds()))
            try:
                callback()
            except Exception as e:
                log.error("[REMINDER] '%s' error: %s", name, e)
    threading.Thread(target=_loop, daemon=True, name=f"reminder_{name}").start()


# ─── Individual reminders ─────────────────────────────────────────────────────

def reminder_relogin():
    """08:30 — Trigger pre-market automated login."""
    log.info("[REMINDER] Pre-market login trigger")
    try:
        from auth import automated_login
        automated_login(timeout=120)
    except Exception as e:
        log.error("[REMINDER] Pre-market login failed: %s", e)
        _send(f"⚠️ Pre-market login FAILED: {e}")


def reminder_market_open(expiry_str: str = ""):
    """09:10 — Market open alert with WS status."""
    ws_ok    = False
    position = None
    try:
        from live_trading import ENGINE_STATE
        ws_ok    = ENGINE_STATE.get("ws_connected", False)
        position = ENGINE_STATE.get("position")
    except ImportError:
        pass
    pos_str = f"{position['trade_type']} {position['strike']}" if position else "None"
    _send(
        f"🔔 *Market Opening in 5 min*\n"
        f"Expiry: {expiry_str}\n"
        f"WS: {'✅ Connected' if ws_ok else '🔴 Disconnected'}\n"
        f"Position: {pos_str}"
    )


def reminder_eod():
    """15:31 — Full EOD summary with real trade stats."""
    try:
        from order_book import get_trade_stats, get_daily_pnl

        today  = date.today().isoformat()
        stats  = get_trade_stats()
        daily  = get_daily_pnl(days=1)
        day    = daily[0] if daily else {}

        n  = day.get("trades", 0)
        w  = day.get("wins", 0)
        gp = day.get("gross_pnl", 0.0)
        wr = f"{w/n*100:.0f}%" if n > 0 else "—"

        _send(
            f"📊 *EOD Summary — {today}*\n"
            f"Trades: {n} | Wins: {w} | Win rate: {wr}\n"
            f"Today Gross PnL: ₹{gp:+.2f}\n"
            f"───────────────\n"
            f"All-time trades: {stats.get('total', 0)}\n"
            f"All-time PnL: ₹{(stats.get('total_pnl', 0) or 0):+.2f}\n"
            f"Avg PnL/trade: ₹{(stats.get('avg_pnl', 0) or 0):+.2f}"
        )
        log.info("[REMINDER] EOD summary sent for %s", today)
    except Exception as e:
        log.error("[REMINDER] EOD summary error: %s", e)
        _send(f"📊 EOD: summary unavailable ({e})")


def reminder_expiry_check(expiry_str: str):
    """Check if expiry is approaching — warn N days before."""
    try:
        try:
            exp_dt = datetime.strptime(expiry_str, "%d%b%Y")
        except ValueError:
            exp_dt = datetime.strptime(expiry_str, "%Y-%m-%d")
        days_left = (exp_dt.date() - date.today()).days
        if days_left <= EXPIRY_WARN_DAYS_BEFORE:
            _send(
                f"⚠️ *Expiry Warning*\n"
                f"Current: {expiry_str}\n"
                f"Days remaining: {days_left}\n"
                f"Update EXPIRY_STR before next session!"
            )
    except Exception as e:
        log.warning("[REMINDER] Expiry check error: %s", e)


def reminder_weekly_summary():
    """Sunday 20:00 — Weekly P&L summary."""
    try:
        from order_book import get_trade_stats, get_daily_pnl
        stats     = get_trade_stats()
        daily     = get_daily_pnl(days=7)
        week_pnl  = sum(d.get("gross_pnl", 0) for d in daily)
        _send(
            f"📈 *Weekly Summary*\n"
            f"Week PnL: ₹{week_pnl:+.2f}\n"
            f"All-time: ₹{(stats.get('total_pnl', 0) or 0):+.2f}\n"
            f"Best: ₹{(stats.get('best_trade', 0) or 0):+.2f}\n"
            f"Worst: ₹{(stats.get('worst_trade', 0) or 0):+.2f}"
        )
    except Exception as e:
        log.warning("[REMINDER] Weekly summary error: %s", e)


# ─── Heartbeat (NEW v4.0) ─────────────────────────────────────────────────────
def _heartbeat_loop(expiry_str: str):
    """Every HEARTBEAT_INTERVAL_MIN during market hours — WS + PnL + position."""
    from datetime import time as _t
    MARKET_OPEN  = _t(9, 15)
    MARKET_CLOSE = _t(15, 30)

    while True:
        time.sleep(HEARTBEAT_INTERVAL_MIN * 60)
        now_t = datetime.now().time()
        if not (MARKET_OPEN <= now_t <= MARKET_CLOSE):
            continue

        ws_ok     = False
        position  = None
        daily_pnl = 0.0
        last_tick = 0.0
        try:
            from live_trading import ENGINE_STATE, TICK_STATE, TICK_LOCK
            ws_ok     = ENGINE_STATE.get("ws_connected", False)
            position  = ENGINE_STATE.get("position")
            daily_pnl = ENGINE_STATE.get("daily_pnl", 0.0)
            with TICK_LOCK:
                last_tick = TICK_STATE.get("last_tick", 0)
        except ImportError:
            pass

        tick_age = f"{time.time() - last_tick:.0f}s ago" if last_tick > 0 else "unknown"
        pos_str  = (
            f"{position['trade_type']} {position['strike']} ×{position.get('lots',1)}"
            if position else "None"
        )
        _send(
            f"💓 *Algo Alive* | {datetime.now().strftime('%H:%M IST')}\n"
            f"WS: {'✅' if ws_ok else '🔴'} | Last tick: {tick_age}\n"
            f"Position: {pos_str}\n"
            f"Daily PnL: ₹{daily_pnl:+.0f}"
        )


# ─── Start all ────────────────────────────────────────────────────────────────

def start_all(expiry_str: str = ""):
    """Start all reminder threads. Call once from main() at startup."""

    # 1. Pre-market refresh at 08:30
    _run_daily(REMINDER_RELOGIN_HOUR, REMINDER_RELOGIN_MIN,
               reminder_relogin, "premarket")

    # 2. Market-open alert at 09:10
    _run_daily(REMINDER_MARKET_OPEN_H, REMINDER_MARKET_OPEN_M,
               lambda: reminder_market_open(expiry_str), "market_open")

    # 3. EOD summary at 15:31
    _run_daily(REMINDER_EOD_HOUR, REMINDER_EOD_MIN,
               reminder_eod, "eod_summary")

    # 4. Expiry warning check at 09:10
    if expiry_str:
        _run_daily(REMINDER_MARKET_OPEN_H, REMINDER_MARKET_OPEN_M,
                   lambda: reminder_expiry_check(expiry_str), "expiry_warn")

    # 5. Heartbeat every HEARTBEAT_INTERVAL_MIN during market hours (NEW)
    t = threading.Thread(
        target=_heartbeat_loop, args=(expiry_str,),
        daemon=True, name="heartbeat-reminder"
    )
    t.start()
    log.info("[REMINDER] Heartbeat started (every %dmin)", HEARTBEAT_INTERVAL_MIN)

    # 6. Weekly summary Sunday 20:00
    _run_weekly(6, 20, 0, reminder_weekly_summary, "weekly_summary")

    log.info("[REMINDER] All reminders scheduled. EOD at %02d:%02d",
             REMINDER_EOD_HOUR, REMINDER_EOD_MIN)
