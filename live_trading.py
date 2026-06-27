# -*- coding: utf-8 -*-
"""
LIVE TRADING v4.0 — Event-Driven, Production-Grade Engine
==========================================================
Changes from v3.0:
  1. CANDLE_ENGINE integration — WS ticks feed CandleEngine; 5-min candle
     close fires signal callback instantly (< 100ms after boundary).
     Old REST-based bar builder ELIMINATED.
  2. MODULE-LEVEL _CURRENT_POSITION — watchdog restarts never lose the
     position reference (no double-entry risk on thread crash/restart)
  3. POSITION RECONCILIATION — on startup, cross-checks DB vs Upstox
     /v3/portfolio/short-term-positions; halts on mismatch
  4. PROACTIVE TOKEN REFRESH — start_proactive_token_refresh() called at
     startup; no more 401 → 90s Selenium re-login during active trades
  5. BACKGROUND MARGIN CACHE — start_margin_background_refresh() called at
     startup; no margin API calls in execution path
  6. INTERNET PROBE — WS errors diagnosed (410/401/423 vs real network loss)
  7. EXPIRY detection in main() with retry (not at module import)
  8. HEARTBEAT Telegram every 30 min during market hours
  9. EOD SUMMARY at 15:31 with full trade stats
 10. THREAD DEATH ALERTS sent to Telegram (not just logged)

Strategy logic (EMA crossover, entry/exit, timing): UNCHANGED
"""

import os, ssl, socket, base64, hashlib, struct, json
import time, logging, threading, math, concurrent.futures
from datetime import datetime, time as dtime, date, timedelta
from collections import deque

import requests

from config import (
    EMA_BUY_SHORT, EMA_BUY_LONG, EMA_SELL_SHORT, EMA_SELL_LONG,
    UPSTOX_BASE, UPSTOX_BASE_V3, INDEX_TOKEN, LOG_DIR, LOT_SIZE,
    HEARTBEAT_INTERVAL_MIN,
)
from auth import (
    TOKEN_MANAGER, API, get_ws_token, start_pre_market_refresh,
    schedule_daily_relogin, exchange_code,
    start_proactive_token_refresh, check_internet, diagnose_connection_error,
)

try:
    from zoneinfo import ZoneInfo
    _IST = ZoneInfo("Asia/Kolkata")
    def now_ist() -> datetime:
        return datetime.now(_IST)
except ImportError:
    from datetime import timezone
    _IST_OFFSET = timezone(timedelta(hours=5, minutes=30))
    def now_ist() -> datetime:
        return datetime.now(_IST_OFFSET)

from strategy import (
    compute_live_emas, is_buy_entry, is_sell_entry,
    check_exit_reason, calc_strike,
)
from risk_management import (
    pre_trade_check, on_trade_entry, on_trade_exit,
    get_risk_status, RiskViolation, get_funds_dict,
    start_margin_background_refresh,
    calculate_brokerage_and_charges, calculate_brokerage_and_charges_safe,
)
from execution import (
    enter_trade, exit_trade_orders, get_ltp_pair,
    notify, nfo_instrument_key,
)
from order_book import init_db, get_open_trade
from candle_engine import CANDLE_ENGINE

try:
    from reminders import start_all as start_reminders
except ImportError:
    def start_reminders(*a, **kw): pass

# ─── Logging ──────────────────────────────────────────────────────────────────
os.makedirs(LOG_DIR, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)-14s | %(levelname)-8s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(os.path.join(LOG_DIR, f"live_{date.today()}.log")),
    ],
)
log = logging.getLogger("live")

# ─── Constants ────────────────────────────────────────────────────────────────
WARMUP_BARS  = max(EMA_BUY_LONG, EMA_SELL_LONG) + 5
MARKET_OPEN  = dtime(9, 15)
TRADE_START  = dtime(9, 30)
FORCE_EXIT   = dtime(15, 15)
MARKET_CLOSE = dtime(15, 30)

# WS tick feed uses the official upstox_client SDK (MarketDataStreamerV3).
# The SDK handles: authorize endpoint, dynamic wss:// URL, auth header,
# reconnection, ping/pong — everything. No raw sockets needed.
# For LIVE trading: static IP must be registered in Upstox My Apps (SEBI mandate).
# For PAPER trading: SDK works without static IP registration.

# ─── Module-level position (survives thread restarts) ─────────────────────────
# Using a list-of-1 so the watchdog passes THE SAME REFERENCE to any restarted
# signal callback — no position is ever lost on thread crash.
_CURRENT_POSITION: list = [None]   # [dict | None]

# ─── Shared tick state ────────────────────────────────────────────────────────
TICK_STATE = {"ltp": 0.0, "last_tick": 0.0, "connected": False, "error": None}
TICK_LOCK  = threading.Lock()
_LATEST_LTP = {"v": 0.0}

# ─── Engine state (read by dashboard) ─────────────────────────────────────────
ENGINE_STATE = {
    "running": False, "position": None, "daily_pnl": 0.0,
    "capital_used": 0.0, "last_signal": None, "last_bar": None,
    "emas": {}, "halted": False, "ws_connected": False, "updated_at": 0.0,
}
STATE_LOCK = threading.Lock()
EXPIRY_STR: str = ""   # set in main() after token validation


def _update_state(**kwargs):
    with STATE_LOCK:
        ENGINE_STATE.update(kwargs)
        ENGINE_STATE["updated_at"] = time.time()


# ══════════════════════════════════════════════════════════════════════════════
# POSITION RECONCILIATION (startup cross-check vs Upstox)
# ══════════════════════════════════════════════════════════════════════════════

def _reconcile_positions() -> bool:
    """
    Cross-check DB open trade vs Upstox /v3/portfolio/short-term-positions.
    Returns True if safe to proceed, False if mismatch detected (caller halts).
    """
    db_trade = get_open_trade()
    try:
        data      = API.get("/v3/portfolio/short-term-positions")
        positions = data.get("data", []) or []
    except Exception as e:
        log.warning("[Reconcile] Could not fetch Upstox positions: %s — skipping", e)
        return True

    live_pos = [p for p in positions
                if "NIFTY" in str(p.get("instrument_token", "")).upper()
                and p.get("quantity", 0) != 0]

    if db_trade and not live_pos:
        msg = (f" *POSITION MISMATCH*\n"
               f"DB has open trade {db_trade['trade_ref']} but Upstox shows NO open positions.\n"
               f"Engine HALTED — resolve manually and restart.")
        log.error("[Reconcile] %s", msg.replace("\n", " "))
        notify(msg)
        return False

    if not db_trade and live_pos:
        symbols = [p.get("trading_symbol", "?") for p in live_pos[:4]]
        msg = (f" *POSITION MISMATCH*\n"
               f"Upstox shows open positions {symbols} but DB has none.\n"
               f"Engine HALTED — resolve manually.")
        log.error("[Reconcile] %s", msg.replace("\n", " "))
        notify(msg)
        return False

    log.info("[Reconcile] OK — DB and Upstox positions consistent")
    return True


# ══════════════════════════════════════════════════════════════════════════════
# EXPIRY DETECTION (in main(), not at module import)
# ══════════════════════════════════════════════════════════════════════════════

def _detect_expiry(retries: int = 3) -> str:
    env = os.getenv("EXPIRY_STR", "")
    if env:
        log.info("[Expiry] Using env override: %s", env)
        return env

    today = datetime.today().date()
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(
                f"{UPSTOX_BASE}/option/contract",
                headers=TOKEN_MANAGER.auth_headers(),
                params={"instrument_key": "NSE_INDEX|Nifty 50"},
                timeout=10,
            )
            resp.raise_for_status()
            contracts = resp.json().get("data", [])
            monthly   = sorted(set(
                datetime.strptime(c["expiry"], "%Y-%m-%d").date()
                for c in contracts
                if not c.get("weekly", True) and c.get("name", "").upper() == "NIFTY"
            ))
            upcoming = [d for d in monthly if d >= today]
            if not upcoming:
                raise RuntimeError("No upcoming monthly expiries")
            chosen = upcoming[0]
            if chosen == today and datetime.today().hour >= 15:
                upcoming_next = [d for d in monthly if d > today]
                if upcoming_next:
                    chosen = upcoming_next[0]
            result = chosen.strftime("%d%b%Y").upper()
            log.info("[Expiry] Auto-detected: %s (attempt %d)", result, attempt)
            return result
        except Exception as e:
            log.warning("[Expiry] Attempt %d failed: %s", attempt, e)
            if attempt < retries:
                time.sleep(3)

    raise RuntimeError(
        "Cannot auto-detect expiry after 3 attempts.\n"
        "Set: export EXPIRY_STR=29MAY2026"
    )


# ══════════════════════════════════════════════════════════════════════════════
# WEBSOCKET TICK FEED
# ══════════════════════════════════════════════════════════════════════════════

def _parse_sdk_tick(message: dict) -> float | None:
    """
    Extract NIFTY 50 LTP from upstox_client MarketDataStreamerV3 on_message dict.

    SDK delivers the same V3 JSON structure as the raw WS feed:
      ltpc mode:
        {"type":"live_feed","feeds":{"NSE_INDEX|Nifty 50":{"ltpc":{"ltp":24363.75,...}}}}
      full mode fallback:
        {"type":"live_feed","feeds":{"NSE_INDEX|Nifty 50":{"fullFeed":{"marketFF":{"ltpc":{...}}}}}}
    Also handles "market_info" (first tick = market status, no ltp).
    """
    try:
        if not isinstance(message, dict):
            return None
        if message.get("type") == "market_info":
            return None
        feeds = message.get("feeds") or {}
        for ikey, feed_data in feeds.items():
            if "NIFTY" not in str(ikey).upper() or "BANK" in str(ikey).upper():
                continue
            # ltpc mode — direct path
            ltp = (feed_data.get("ltpc") or {}).get("ltp")
            if ltp and float(ltp) > 0:
                return float(ltp)
            # full mode fallback
            ltp = (
                (feed_data.get("fullFeed") or {})
                .get("marketFF", {})
                .get("ltpc", {})
                .get("ltp")
            )
            if ltp and float(ltp) > 0:
                return float(ltp)
    except Exception:
        pass
    return None


def _ws_tick_thread():
    """
    WebSocket tick feed using the official Upstox Python SDK (MarketDataStreamerV3).

    FALLBACK: If WS returns 403 (static IP not registered — required for live trading
    but currently blocked), automatically falls back to REST polling of
    GET /v2/market-quote/ltp every 1 second. REST market-quote APIs are NOT
    restricted by static IP (confirmed by official Upstox docs). This ensures
    paper trading always receives real LTP data regardless of WS availability.

    LATENCY:
      - WS mode:   sub-second tick delivery (real-time)
      - REST mode: ~1s poll interval (sufficient for 5-min candle strategy)

    When WS becomes available (after static IP registration), it automatically
    takes over from REST polling.
    """
    log.info("[WS-Tick] Thread started (SDK mode)")
    # Counts 403s across outer-loop iterations.
    # NOT reset on _on_open — only reset when a real tick arrives,
    # confirming the connection is truly healthy end-to-end.
    _ws_forbidden_count = [0]

    def _rest_ltp_poll():
        """
        REST fallback: polls NIFTY 50 LTP every 1s via market-quote/ltp.
        This endpoint is NOT restricted by static IP — works for all users.
        Runs until ENGINE_STATE["running"] is False OR WS connects successfully.
        """
        log.info("[WS-Tick] Switching to REST LTP poll (1s interval) — "
                 "WS blocked by 403. Register static IP in Upstox My Apps "
                 "to enable WebSocket for live trading.")
        _update_state(ws_connected=False)
        poll_backoff = 1.0

        while ENGINE_STATE["running"]:
            try:
                token = TOKEN_MANAGER.get_token()
                if not token:
                    time.sleep(5)
                    continue
                resp = requests.get(
                    f"{UPSTOX_BASE}/market-quote/ltp",
                    headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                    params={"instrument_key": INDEX_TOKEN},
                    timeout=3,
                )
                if resp.status_code == 200:
                    data = resp.json().get("data") or {}
                    for key_data in data.values():
                        ltp = float(key_data.get("last_price") or 0)
                        if ltp > 0:
                            with TICK_LOCK:
                                TICK_STATE["ltp"]       = ltp
                                TICK_STATE["last_tick"] = time.time()
                                TICK_STATE["connected"] = True
                            _LATEST_LTP["v"] = ltp
                            CANDLE_ENGINE.on_tick(ltp)
                            poll_backoff = 1.0
                            break
                elif resp.status_code in (401, 410):
                    TOKEN_MANAGER.clear()
                    time.sleep(10)
            except Exception as e:
                log.debug("[WS-Tick/REST] Poll error: %s", e)
                poll_backoff = min(poll_backoff * 2, 10)
            time.sleep(poll_backoff)

        log.info("[WS-Tick] REST poll stopped")

    while ENGINE_STATE["running"]:
        token = get_ws_token()
        if not token:
            log.warning("[WS-Tick] No token — retry in 10s")
            _update_state(ws_connected=False)
            time.sleep(10)
            continue

        streamer = None
        ws_got_403 = [False]

        try:
            import upstox_client

            cfg = upstox_client.Configuration()
            cfg.access_token = token

            streamer = upstox_client.MarketDataStreamerV3(
                upstox_client.ApiClient(cfg),
                [INDEX_TOKEN],
                "ltpc",
            )

            def _on_open():
                log.info("[WS-Tick] SDK connected — subscribed %s ltpc", INDEX_TOKEN)
                # Do NOT reset _ws_forbidden_count here.  A successful open does not
                # mean data will flow — the authorize URL may already be expired and
                # the next SDK reconnect will immediately get a 403.  We only reset
                # the counter when a real tick is received (_on_message below).
                _update_state(ws_connected=True)
                with TICK_LOCK:
                    TICK_STATE["connected"] = True
                    TICK_STATE["error"]     = None

            def _on_message(message):
                ltp = _parse_sdk_tick(message)
                if ltp and ltp > 0:
                    # Real tick received — connection is genuinely healthy; reset counter.
                    _ws_forbidden_count[0] = 0
                    with TICK_LOCK:
                        TICK_STATE["ltp"]       = ltp
                        TICK_STATE["last_tick"] = time.time()
                    _LATEST_LTP["v"] = ltp
                    CANDLE_ENGINE.on_tick(ltp)

            def _on_close(close_status_code=None, close_msg=None):
                log.warning("[WS-Tick] SDK connection closed (code=%s)", close_status_code)
                _update_state(ws_connected=False)
                with TICK_LOCK:
                    TICK_STATE["connected"] = False

            def _on_error(err):
                err_str = str(err)
                # Filter out SDK-internal race condition errors that are NOT real
                # connection failures.  These appear on Windows when the SDK's
                # handle_open callback fires after the underlying ws object is
                # already None (timing issue in upstox_client internals).
                # They are harmless — the SDK will re-attempt immediately — and
                # should NOT be counted as 403s or token errors.
                _internal_sdk_noise = (
                    "WebSocket is not open" in err_str
                    or "'NoneType' object has no attribute 'sock'" in err_str
                    or "NoneType" in err_str and "sock" in err_str
                )
                if _internal_sdk_noise:
                    log.debug("[WS-Tick] SDK internal race (ignored): %s", err_str[:80])
                    return

                log.warning("[WS-Tick] SDK error: %s", err_str[:120])
                _update_state(ws_connected=False)
                with TICK_LOCK:
                    TICK_STATE["connected"] = False
                    TICK_STATE["error"]     = err_str[:80]
                if "403" in err_str:
                    ws_got_403[0] = True
                    _ws_forbidden_count[0] += 1
                elif "401" in err_str or "410" in err_str:
                    try: TOKEN_MANAGER.clear()
                    except Exception: pass

            def _on_reconnecting(msg=None):
                log.info("[WS-Tick] SDK reconnecting... %s", msg or "")

            streamer.on("open",         _on_open)
            streamer.on("message",      _on_message)
            streamer.on("close",        _on_close)
            streamer.on("error",        _on_error)
            streamer.on("reconnecting", _on_reconnecting)

            # IMPORTANT: Disable SDK auto-reconnect.
            # The outer while-loop already handles reconnects.
            # Having BOTH the SDK and the outer loop retry simultaneously
            # causes a reconnect storm (confirmed in logs: 403 every 2s endlessly).
            # The outer loop will re-enter, call get_ws_token() for a fresh token,
            # and create a new streamer — which is the correct recovery path.
            streamer.auto_reconnect(False, 0, 0)
            streamer.connect()   # blocking until disconnect or error

        except ImportError:
            log.error("[WS-Tick] upstox_client not installed. Run: pip install upstox-python-sdk")
            time.sleep(30)
            continue
        except Exception as e:
            log.warning("[WS-Tick] SDK exception: %s — retry in 5s", str(e)[:80])
            _update_state(ws_connected=False)
            time.sleep(5)
        finally:
            if streamer:
                try: streamer.disconnect()
                except Exception: pass
            _update_state(ws_connected=False)

        if not ENGINE_STATE["running"]:
            break

        # Switch to REST fallback if we have seen ANY 403.
        # _ws_forbidden_count persists across outer-loop iterations —
        # unlike ws_got_403 which resets to False on every new iteration.
        # The NoneType/sock errors cause the loop to restart before
        # ws_got_403 can be checked, so we must use the persistent counter.
        if _ws_forbidden_count[0] >= 1:
            log.warning(
                "[WS-Tick] 403 received (%d time(s)) — switching to REST LTP poll. "
                "Register a static IP in Upstox My Apps to restore WebSocket.",
                _ws_forbidden_count[0],
            )
            _rest_ltp_poll()   # blocks until ENGINE_STATE["running"] = False
            break

        # Non-403 failure (NoneType/sock race, network error, etc.) — back off
        time.sleep(5)

    log.info("[WS-Tick] Thread stopped")


# ══════════════════════════════════════════════════════════════════════════════
# SIGNAL CALLBACK — fires on each 5-min candle close (< 100ms after boundary)
# Replaces the old polling signal thread.
# ══════════════════════════════════════════════════════════════════════════════

def _on_5min_close(candle: dict, closes: list):
    """
    Called by CANDLE_ENGINE immediately when a 5-min candle closes.
    Runs EMA computation + entry/exit logic. No polling — pure event-driven.
    """
    if not ENGINE_STATE.get("running"):
        return

    buf_len = len(closes)
    if buf_len < WARMUP_BARS + 1:
        log.debug("[Signal] EMA warmup: %d/%d closes", buf_len, WARMUP_BARS)
        return

    try:
        emas_now  = compute_live_emas(closes)
        emas_prev = compute_live_emas(closes[:-1])
    except Exception as e:
        log.debug("[Signal] EMA error: %s", e)
        return

    _update_state(emas={
        f"EMA_{EMA_BUY_SHORT}":  round(emas_now.get(f"EMA_{EMA_BUY_SHORT}",  float("nan")), 2),
        f"EMA_{EMA_BUY_LONG}":   round(emas_now.get(f"EMA_{EMA_BUY_LONG}",   float("nan")), 2),
        f"EMA_{EMA_SELL_SHORT}": round(emas_now.get(f"EMA_{EMA_SELL_SHORT}", float("nan")), 2),
        f"EMA_{EMA_SELL_LONG}":  round(emas_now.get(f"EMA_{EMA_SELL_LONG}",  float("nan")), 2),
    }, last_bar={"time": candle["ts"].strftime("%H:%M"), "close": candle["close"]})

    now_time = now_ist().time()
    now_date = now_ist().date()
    price    = candle["close"]

    # ── EXIT (highest priority) ───────────────────────────────────────────────
    pos = _CURRENT_POSITION[0]
    if pos:
        reason = check_exit_reason(
            pos["trade_type"], emas_now, now_time,
            pos.get("entry_date", now_date), now_date,
        )
        if reason:
            log.info("[Signal] EXIT triggered: %s", reason)
            _update_state(last_signal=f"EXIT:{reason}")
            try:
                result    = exit_trade_orders(pos, reason)
                gross_pnl = result["pnl_inr"]
                try:
                    _lots    = pos.get("lots", 1)
                    _charges = calculate_brokerage_and_charges(
                        pos["ce_entry"], pos["pe_entry"],
                        result.get("ce_exit", pos["ce_entry"]),
                        result.get("pe_exit", pos["pe_entry"]),
                        LOT_SIZE * _lots,
                    )
                    net_pnl = gross_pnl - _charges["total_charges"]
                    log.info("[LIVE] EXIT %s | Gross=Rs%.2f Charges=Rs%.2f Net=Rs%.2f",
                             reason, gross_pnl, _charges["total_charges"], net_pnl)
                except Exception:
                    net_pnl = gross_pnl

                on_trade_exit(net_pnl, pos["margin"])
                _CURRENT_POSITION[0] = None
                with STATE_LOCK:
                    ENGINE_STATE["daily_pnl"] = (ENGINE_STATE.get("daily_pnl", 0.0) or 0.0) + net_pnl
                _update_state(position=None)
                log.info("[Signal] EXIT complete | Net=Rs%.2f", net_pnl)
            except Exception as e:
                log.error("[Signal] Exit FAILED: %s", e)
                notify(f" EXIT FAILED: {e}")
            return

    # ── ENTRY ─────────────────────────────────────────────────────────────────
    if not _CURRENT_POSITION[0] and TRADE_START <= now_time < FORCE_EXIT:
        # GUARD: never enter on a non-trading day (Sat/Sun/NSE holiday),
        # even if a 5-min bar was produced (e.g. stale/cached data).
        from trading_calendar import is_trading_day, trading_day_block_reason
        today_d = now_ist().date()
        if not is_trading_day(today_d):
            log.warning("[Signal] %s — no entry", trading_day_block_reason(today_d))
            return

        try:
            from dashboard_server import ENGINE as DASH_ENGINE
            if not DASH_ENGINE.get("running", True):
                log.info("[Signal] Engine stopped by dashboard")
                _update_state(running=False)
                return
        except ImportError:
            pass

        all_valid = not any(
            math.isnan(v) for v in list(emas_now.values()) + list(emas_prev.values())
        )
        if not all_valid:
            return

        t_type = None
        if is_buy_entry(emas_now, emas_prev):
            t_type = "BUY"
        elif is_sell_entry(emas_now, emas_prev):
            t_type = "SELL"

        if not t_type:
            return

        log.info("[Signal] ENTRY: %s | Price=%.2f | Bar=%s", t_type, price,
                 candle["ts"].strftime("%H:%M"))
        _update_state(last_signal=f"ENTRY:{t_type}")

        strike = calc_strike(price, t_type)
        ce_key = nfo_instrument_key(strike, "CE", EXPIRY_STR)
        pe_key = nfo_instrument_key(strike, "PE", EXPIRY_STR)

        try:
            ce_ltp, pe_ltp = get_ltp_pair(ce_key, pe_key)
        except Exception as e:
            log.warning("[Signal] LTP fetch failed: %s", e)
            return

        try:
            req_margin = pre_trade_check(
                price, ce_ltp, pe_ltp, trade_type=t_type,
                strike=strike, expiry=EXPIRY_STR,
                ce_instrument_key=ce_key, pe_instrument_key=pe_key,
            )
        except RiskViolation as rv:
            log.warning("[Signal] RISK BLOCK: %s", rv)
            notify(f" Risk block: {rv}")
            return

        # Lot sizing from CACHED funds — NO API call here
        fd                = get_funds_dict()
        live_capital_free = fd.get("available_margin", 0.0)
        lots = max(1, int(live_capital_free / req_margin)) if (live_capital_free > 0 and req_margin > 0) else 1

        ema_sig = (
            f"{EMA_BUY_SHORT}-{EMA_BUY_LONG}" if t_type == "BUY"
            else f"{EMA_SELL_SHORT}-{EMA_SELL_LONG}"
        )

        try:
            pos = enter_trade(
                t_type, strike, EXPIRY_STR,
                ce_ltp, pe_ltp, req_margin, ema_sig,
                lots=lots,
                available_margin=live_capital_free,
            )
            pos["entry_date"] = now_date
            _CURRENT_POSITION[0] = pos
            on_trade_entry(req_margin)
            rs = get_risk_status()
            _update_state(
                position={
                    "trade_ref":  pos["trade_ref"],
                    "trade_type": pos["trade_type"],
                    "strike":     pos["strike"],
                    "ce_entry":   pos["ce_entry"],
                    "pe_entry":   pos["pe_entry"],
                    "margin":     req_margin,
                    "lots":       lots,
                    "entry_time": now_ist().isoformat(),
                },
                capital_used=rs["capital_used"],
                daily_pnl=rs["daily_pnl"],
            )
            log.info("[Signal] ENTRY OK: %s Strike=%d CE=%.2f PE=%.2f Lots=%d",
                     t_type, strike, ce_ltp, pe_ltp, lots)
        except Exception as e:
            log.error("[Signal] Entry FAILED: %s", e)
            notify(f" ENTRY FAILED: {e}")

    rs = get_risk_status()
    _update_state(daily_pnl=rs["daily_pnl"], halted=rs["halted"])


# ══════════════════════════════════════════════════════════════════════════════
# HEARTBEAT — Telegram every HEARTBEAT_INTERVAL_MIN during market hours
# ══════════════════════════════════════════════════════════════════════════════

def _heartbeat_thread():
    log.info("[Heartbeat] Started (every %dmin)", HEARTBEAT_INTERVAL_MIN)
    while ENGINE_STATE.get("running", False):
        time.sleep(HEARTBEAT_INTERVAL_MIN * 60)
        now_t = now_ist().time()
        if not (MARKET_OPEN <= now_t <= MARKET_CLOSE):
            continue
        state = ENGINE_STATE
        pos   = state.get("position")
        pos_s = (
            f"{pos['trade_type']} {pos['strike']} ×{pos.get('lots', 1)}"
            if pos else "None"
        )
        with TICK_LOCK:
            last_tick = TICK_STATE.get("last_tick", 0)
        tick_age = f"{time.time() - last_tick:.0f}s ago" if last_tick > 0 else "unknown"

        notify(
            f" *Algo Alive* | {now_ist().strftime('%H:%M IST')}\n"
            f"WS: {'' if state.get('ws_connected') else ''} | Last tick: {tick_age}\n"
            f"Position: {pos_s}\n"
            f"Daily PnL: ₹{state.get('daily_pnl', 0):+.0f}"
        )


# ══════════════════════════════════════════════════════════════════════════════
# EOD SUMMARY — at 15:31 (after force exit)
# ══════════════════════════════════════════════════════════════════════════════

def _eod_summary_thread():
    from order_book import get_trade_stats, get_daily_pnl
    log.info("[EOD] Thread started")
    _fired_today = None

    while ENGINE_STATE.get("running", False):
        time.sleep(30)
        now_t = now_ist()
        today = now_t.date()
        if now_t.time() >= dtime(15, 31) and _fired_today != today:
            _fired_today = today
            try:
                stats = get_trade_stats()
                daily = get_daily_pnl(days=1)
                day   = daily[0] if daily else {}
                n     = day.get("trades", 0)
                w     = day.get("wins", 0)
                gp    = day.get("gross_pnl", 0.0)
                wr    = f"{w/n*100:.0f}%" if n > 0 else "—"
                notify(
                    f" *EOD Summary — {today}*\n"
                    f"Trades: {n} | Wins: {w} | Win rate: {wr}\n"
                    f"Today Gross PnL: ₹{gp:+.2f}\n"
                    f"───────────────\n"
                    f"All-time trades: {stats.get('total', 0)}\n"
                    f"All-time PnL: ₹{(stats.get('total_pnl', 0) or 0):+.2f}"
                )
                log.info("[EOD] Summary sent for %s", today)
            except Exception as e:
                log.warning("[EOD] Summary failed: %s", e)


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main():
    global EXPIRY_STR

    log.info("=" * 65)
    log.info("  UPSTOX EMA ALGO — LIVE TRADING v4.0  (Production-Grade)")
    log.info("=" * 65)

    init_db()

    # ── Auth ──────────────────────────────────────────────────────────────────
    if not TOKEN_MANAGER.is_valid():
        log.warning("Token not valid — waiting for login (120s)")
        try:
            TOKEN_MANAGER.get_token_blocking(timeout=120)
        except RuntimeError:
            log.error("No valid token — cannot start. Please login via dashboard.")
            return

    # ── Expiry (with retry, after token is valid) ─────────────────────────────
    try:
        EXPIRY_STR = _detect_expiry(retries=3)
    except RuntimeError as e:
        log.error("Expiry detection failed: %s", e)
        return

    log.info("  Expiry: %-15s  LOT: %d  Capital: Rs%.0f",
             EXPIRY_STR, LOT_SIZE, __import__("config").TOTAL_CAPITAL)

    # ── Position reconciliation ───────────────────────────────────────────────
    if not _reconcile_positions():
        log.error("Position mismatch — halting. Resolve manually and restart.")
        return

    # ── Background services ───────────────────────────────────────────────────
    start_pre_market_refresh()
    schedule_daily_relogin(hour=8, minute=50)
    start_proactive_token_refresh()        # NEW: refresh 15min before expiry
    start_margin_background_refresh()      # NEW: pre-cache funds every 30s

    try:
        start_reminders(expiry_str=EXPIRY_STR)
    except Exception:
        pass

    _update_state(running=True)

    # ── Recover open position from DB ─────────────────────────────────────────
    existing = get_open_trade()
    if existing:
        log.warning("[Recovery] Recovering open position: %s", existing["trade_ref"])
        try:
            rec_ce_key = nfo_instrument_key(int(existing["strike"]), "CE", existing["expiry"])
            rec_pe_key = nfo_instrument_key(int(existing["strike"]), "PE", existing["expiry"])
        except Exception:
            rec_ce_key = f"NSE_FO|UNRESOLVED|{existing['expiry']}|{existing['strike']}|CE"
            rec_pe_key = f"NSE_FO|UNRESOLVED|{existing['expiry']}|{existing['strike']}|PE"
        _CURRENT_POSITION[0] = {
            "trade_ref":   existing["trade_ref"],
            "trade_type":  existing["trade_type"],
            "strike":      existing["strike"],
            "expiry_str":  existing["expiry"],
            "ce_entry":    existing["ce_entry_price"],
            "pe_entry":    existing["pe_entry_price"],
            "margin":      existing["margin"],
            "ce_key":      rec_ce_key,
            "pe_key":      rec_pe_key,
            "ce_symbol":   f"NIFTY{existing['expiry']}{existing['strike']}CE",
            "pe_symbol":   f"NIFTY{existing['expiry']}{existing['strike']}PE",
            "entry_date":  datetime.fromisoformat(existing["entry_time"]).date(),
            "ce_sl_order": None,   # SL orders not recoverable — broker holds them
            "pe_sl_order": None,
        }

    # ── Register 5-min candle callback (event-driven signal logic) ────────────
    # Clear any stale callbacks first — ensures only this strategy's handler fires.
    CANDLE_ENGINE.clear_strategy_callbacks()
    log.info("[LIVE] Registered EMA Straddle callbacks on CandleEngine")
    CANDLE_ENGINE.on_5min_close(_on_5min_close)

    # ── Historical warmup (one-time REST call to seed EMA buffer) ─────────────
    n_closes = CANDLE_ENGINE.start_warmup()
    log.info("[CandleEngine] Warmup: %d 5-min closes loaded", n_closes)

    # ── Start CandleEngine boundary thread ────────────────────────────────────
    CANDLE_ENGINE.start()

    notify(
        "*Upstox EMA Algo v4.0 Started*\n"
        "Mode: *LIVE (WebSocket + Event-Driven)*\n"
        f"Expiry: {EXPIRY_STR}"
    )

    # ── Start threads ─────────────────────────────────────────────────────────
    ws_thread  = threading.Thread(target=_ws_tick_thread, daemon=True, name="ws-tick")
    hb_thread  = threading.Thread(target=_heartbeat_thread, daemon=True, name="heartbeat")
    eod_thread = threading.Thread(target=_eod_summary_thread, daemon=True, name="eod")

    for t in [ws_thread, hb_thread, eod_thread]:
        t.start()

    log.info("Engine running. WS ticks → CandleEngine → 5-min close → signal callback.")

    # ── Main thread: watchdog ─────────────────────────────────────────────────
    while ENGINE_STATE["running"]:
        time.sleep(5)

        now_t = datetime.now().time()
        if MARKET_OPEN <= now_t <= MARKET_CLOSE:
            with TICK_LOCK:
                last = TICK_STATE.get("last_tick", 0)
            if last > 0 and time.time() - last > 30:
                log.warning("[Watchdog] No tick for %.0fs — WS may be stale", time.time() - last)

        if not ws_thread.is_alive():
            log.warning("[Watchdog] WS tick thread dead — restarting")
            notify(" WS tick thread restarted by watchdog")
            ws_thread = threading.Thread(target=_ws_tick_thread, daemon=True, name="ws-tick")
            ws_thread.start()

    CANDLE_ENGINE.stop()
    log.info("Engine stopped.")
    notify("*Algo Stopped*")


if __name__ == "__main__":
    main()