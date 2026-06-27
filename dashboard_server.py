# -*- coding: utf-8 -*-
"""
DASHBOARD SERVER v3.1 — Flask REST API
Fixes in v3.1:
    - /api/chart/candles   — Fixed 400 error: use urllib.parse.quote() for
                             INDEX_TOKEN so "NSE_INDEX|Nifty 50" encodes
                             correctly as NSE_INDEX%7CNifty%2050 in the path.
    - /api/optionchain     — Fixed "Cannot read properties of undefined (reading
                             'spot')" by catching get_spot_ltp() failure
                             gracefully and always returning a valid JSON
                             structure with spot=0 on error instead of raising.
"""

import logging
import os
import glob
import csv
import json
import threading
import time
import requests
import urllib.parse

from flask import Flask, jsonify, request as freq, render_template, redirect, url_for
from flask_cors import CORS
from datetime import datetime, date, time as dtime

from auth import exchange_code
from flask import request
from datetime import timedelta


# ─── OPTION CHAIN WEBSOCKET — additional stdlib imports ──────────────────────
import ssl
import socket
import base64
import hashlib
import struct
import queue

# ─── ENGINE CONTROL ──────────────────────────────────────────────────────────
# MULTI-STRATEGY: previously a single ENGINE dict tracked one running engine
# at a time. Now each strategy_id gets its own independent slot so both
# strategies can be started/stopped separately without affecting each other.
# Shape of each slot is identical to the old single ENGINE dict so all
# existing read/write patterns (ENGINE["running"], etc.) still work —
# just accessed as ENGINES[strategy_id]["running"].
ENGINES = {
    "ema_straddle": {"running": False, "thread": None, "mode": None, "stop_flag": False},
    "st_ema":       {"running": False, "thread": None, "mode": None, "stop_flag": False},
}

# Backward-compat alias: code or external tooling that still references the
# old singular ENGINE name resolves to the EMA Straddle slot (the original
# single-strategy engine), so nothing importing ENGINE directly breaks.
ENGINE = ENGINES["ema_straddle"]

OPTION_CACHE  = {"data": None, "time": 0}

# ═══════════════════════════════════════════════════════════════════════════════
# ─── WEBSOCKET OPTION CHAIN SYSTEM ────────────────────────────────────────────
# Replaces REST-based fetch_option_chain_for_expiry for live data.
# All logic is self-contained in this block — nothing outside is touched.
# ═══════════════════════════════════════════════════════════════════════════════

# ── Global live option chain store ────────────────────────────────────────────
# Structure: { strike_float: {"CE": {ltp, oi, volume}, "PE": {ltp, oi, volume}} }
LIVE_OPTION_CHAIN: dict = {}
_OC_LOCK = threading.Lock()

# ── WebSocket manager state ───────────────────────────────────────────────────
_WS_STATE = {
    "thread":          None,       # background daemon thread
    "stop_flag":       False,      # set True to kill the WS thread
    "connected":       False,
    "current_expiry":  None,       # expiry the WS is currently subscribed to
    "subscribed_keys": [],         # list of instrument_key strings
    "spot":            0.0,        # last known spot used to compute ATM
    "error":           None,       # last WS error string
}
_WS_LOCK = threading.Lock()

# ── Upstox WebSocket constants ────────────────────────────────────────────────
# v3 WebSocket — old v2 endpoint (api-v2.upstox.com) returns 410 Gone.
# New v3: wss://api-v3.upstox.com/feeds/market-data-feed/v3
# Official Upstox V3 WS flow (two-step):
#   Step 1: REST GET /v3/feed/market-data-feed/authorize  → one-time wss:// URL
#   Step 2: Connect WS to that dynamic URL (no Auth header — code is in the URL)
_WS_AUTHORIZE_PATH = "/v3/feed/market-data-feed/authorize"
_WS_REST_HOST      = "api.upstox.com"


# ─── Instrument key loader ─────────────────────────────────────────────────────
def _load_instrument_keys_for_expiry(expiry_date: str, spot: float) -> list[str]:
    """
    Fetch ATM ±10 instrument_keys for a given expiry via Upstox /option/contract.
    Returns list like ["NFO_OPT|NIFTY26APR24250CE", ...]
    """
    try:
        from auth import auth_headers
        from config import INDEX_TOKEN, UPSTOX_BASE

        url    = f"{UPSTOX_BASE}/option/contract"
        params = {"instrument_key": INDEX_TOKEN, "expiry_date": expiry_date}
        resp   = requests.get(url, headers=auth_headers(), params=params, timeout=10)

        if resp.status_code != 200:
            log.warning("_load_instrument_keys: API %d — %s",
                        resp.status_code, resp.text[:120])
            return []

        data = resp.json().get("data", [])
        if not data:
            return []

        # Build {strike: {CE: key, PE: key}} map
        strike_map: dict[float, dict] = {}
        for rec in data:
            strike = float(rec.get("strike_price", 0) or 0)
            otype  = str(rec.get("option_type", "")).upper()      # CE / PE
            ikey   = rec.get("instrument_key", "")
            if strike <= 0 or otype not in ("CE", "PE") or not ikey:
                continue
            if strike not in strike_map:
                strike_map[strike] = {}
            strike_map[strike][otype] = ikey

        strikes = sorted(strike_map.keys())
        if not strikes:
            return []

        # ATM ± 10
        if spot and spot > 0:
            atm = min(strikes, key=lambda s: abs(s - spot))
        else:
            atm = strikes[len(strikes) // 2]

        atm_idx = strikes.index(atm)
        lo      = max(0, atm_idx - 10)
        hi      = min(len(strikes), atm_idx + 11)
        selected = strikes[lo:hi]

        keys = []
        for s in selected:
            for otype in ("CE", "PE"):
                k = strike_map[s].get(otype, "")
                if k:
                    keys.append(k)

        log.info("_load_instrument_keys: expiry=%s atm=%.0f keys=%d",
                 expiry_date, atm, len(keys))
        return keys

    except Exception as e:
        log.error("_load_instrument_keys_for_expiry failed: %s", e)
        return []


# ─── Raw stdlib WebSocket handshake + frame codec ─────────────────────────────

def _ws_handshake_headers(host: str, path: str) -> bytes:
    """
    Build HTTP/1.1 WebSocket upgrade request bytes.
    V3: No Authorization header — auth is embedded in the dynamic URL's ?code= param.
    """
    key_bytes = base64.b64encode(hashlib.sha1(
        b"upstox-ws-" + str(time.time()).encode()
    ).digest()).decode()
    headers = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}\r\n"
        f"Upgrade: websocket\r\n"
        f"Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key_bytes}\r\n"
        f"Sec-WebSocket-Version: 13\r\n"
        f"Accept: */*\r\n"
        f"\r\n"
    )
    return headers.encode()


def _get_ws_authorized_url_oc(token: str):
    """
    Step 1 of Upstox V3 WS: REST call to get one-time wss:// URL.
    Returns (ws_host, ws_path_with_query) or None on failure.
    """
    import urllib.request as _req
    import urllib.parse   as _parse
    import json as _json
    import ssl  as _ssl

    url = f"https://{_WS_REST_HOST}{_WS_AUTHORIZE_PATH}"
    try:
        req = _req.Request(url, headers={
            "Authorization": f"Bearer {token}",
            "Accept":        "application/json",
        })
        ctx = _ssl.create_default_context()
        with _req.urlopen(req, context=ctx, timeout=10) as resp:
            body = _json.loads(resp.read().decode())
        ws_url = (body.get("data") or {}).get("authorized_redirect_uri", "")
        if not ws_url.startswith("wss://"):
            log.error("[WS-OC] Unexpected authorize response: %s", body)
            return None
        parsed  = _parse.urlparse(ws_url)
        ws_host = parsed.hostname
        ws_path = parsed.path + ("?" + parsed.query if parsed.query else "")
        log.info("[WS-OC] Authorized URL obtained — host=%s", ws_host)
        return (ws_host, ws_path)
    except Exception as e:
        log.warning("[WS-OC] Failed to get authorized URL: %s", e)
        return None


def _ws_recv_frame(sock) -> bytes | None:
    """Read one complete WebSocket frame from sock. Returns payload bytes or None."""
    try:
        # Read first 2 bytes
        header = b""
        while len(header) < 2:
            chunk = sock.recv(2 - len(header))
            if not chunk:
                return None
            header += chunk

        fin  = (header[0] & 0x80) != 0      # noqa: F841 (not used but kept for clarity)
        opcode = header[0] & 0x0F
        masked = (header[1] & 0x80) != 0
        plen  = header[1] & 0x7F

        if opcode == 8:  # close frame
            return None

        if plen == 126:
            ext = b""
            while len(ext) < 2:
                ext += sock.recv(2 - len(ext))
            plen = struct.unpack("!H", ext)[0]
        elif plen == 127:
            ext = b""
            while len(ext) < 8:
                ext += sock.recv(8 - len(ext))
            plen = struct.unpack("!Q", ext)[0]

        mask_key = b""
        if masked:
            while len(mask_key) < 4:
                mask_key += sock.recv(4 - len(mask_key))

        payload = b""
        while len(payload) < plen:
            chunk = sock.recv(min(4096, plen - len(payload)))
            if not chunk:
                return None
            payload += chunk

        if masked:
            payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))

        return payload
    except Exception:
        return None


def _ws_send_frame(sock, data: bytes) -> bool:
    """Send a masked client WebSocket text frame."""
    try:
        plen = len(data)
        mask = os.urandom(4)
        masked_data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))

        if plen < 126:
            header = bytes([0x81, 0x80 | plen])
        elif plen < 65536:
            header = bytes([0x81, 0xFE]) + struct.pack("!H", plen)
        else:
            header = bytes([0x81, 0xFF]) + struct.pack("!Q", plen)

        sock.sendall(header + mask + masked_data)
        return True
    except Exception as e:
        log.debug("_ws_send_frame error: %s", e)
        return False


# ─── Tick parser ──────────────────────────────────────────────────────────────

def _parse_tick_sdk(message: dict):
    """
    Parse Upstox V3 full-mode tick from SDK on_message callback.
    SDK delivers a Python dict — same structure as raw V3 JSON feed.

    V3 full mode structure (from official docs):
      {
        "type": "live_feed",
        "feeds": {
          "NFO_OPT|NIFTY26MAY24250CE": {
            "fullFeed": {
              "marketFF": {
                "ltpc": {"ltp": 45.5, ...},
                "oi": 123456,
                "vtt": "78900"
              }
            }
          }
        }
      }
    Also handles market_info (first tick) gracefully.
    """
    if not isinstance(message, dict):
        return
    if message.get("type") == "market_info":
        return   # first tick = market status only, no price data

    feeds = message.get("feeds") or {}
    if not feeds:
        return

    with _OC_LOCK:
        for ikey, feed_data in feeds.items():
            try:
                parts = ikey.split("|")
                if len(parts) < 2:
                    continue
                symbol = parts[-1]  # e.g. NIFTY26MAY24250CE

                otype = symbol[-2:].upper()
                if otype not in ("CE", "PE"):
                    continue

                sym_body = symbol[:-2]
                i = len(sym_body) - 1
                while i >= 0 and sym_body[i].isdigit():
                    i -= 1
                strike_str = sym_body[i+1:]
                if not strike_str:
                    continue
                strike = float(strike_str)

                # V3 full mode: fullFeed → marketFF
                mktFF = (
                    (feed_data.get("fullFeed") or {})
                    .get("marketFF") or {}
                )
                ltpc  = mktFF.get("ltpc") or {}
                ltp   = float(ltpc.get("ltp") or 0)
                oi    = int(mktFF.get("oi")  or 0)
                vtt   = mktFF.get("vtt") or "0"
                volume = int(vtt) if str(vtt).isdigit() else 0

                if strike not in LIVE_OPTION_CHAIN:
                    LIVE_OPTION_CHAIN[strike] = {}
                LIVE_OPTION_CHAIN[strike][otype] = {
                    "ltp":    ltp,
                    "oi":     oi,
                    "volume": volume,
                }

            except Exception as ex:
                log.debug("_parse_tick_sdk key=%s err=%s", ikey, ex)


# ─── Subscription helper ──────────────────────────────────────────────────────

def _ws_subscribe(sock, instrument_keys: list[str]) -> bool:
    """Send Upstox subscription JSON message over the websocket."""
    if not instrument_keys:
        return True
    payload = json.dumps({
        "guid":   "oc-sub",
        "method": "sub",
        "data": {
            "mode":            "full",
            "instrumentKeys": instrument_keys,
        }
    }).encode()
    return _ws_send_frame(sock, payload)


def _ws_unsubscribe(sock, instrument_keys: list[str]) -> bool:
    """Send Upstox unsubscription JSON message."""
    if not instrument_keys:
        return True
    payload = json.dumps({
        "guid":   "oc-unsub",
        "method": "unsub",
        "data": {
            "mode":            "full",
            "instrumentKeys": instrument_keys,
        }
    }).encode()
    return _ws_send_frame(sock, payload)


# ─── WebSocket background thread ──────────────────────────────────────────────

def _ws_option_chain_thread():
    """
    Option chain WebSocket feed using the official upstox_client SDK.
    SDK handles: authorize endpoint, dynamic URL, auth, reconnection, ping/pong.
    Subscribes to all NIFTY option strikes in 'full' mode for ltp + oi + volume.
    Supports mid-run expiry switching via _WS_STATE["subscribed_keys"] changes.
    """
    log.info("[WS-OC] WebSocket option chain thread started (SDK mode)")

    while not _WS_STATE["stop_flag"]:
        # Wait until we have instruments to subscribe to
        with _WS_LOCK:
            has_keys = bool(_WS_STATE["subscribed_keys"])
        if not has_keys:
            time.sleep(5)
            continue

        from auth import get_ws_token, TOKEN_MANAGER
        token = get_ws_token()
        if not token:
            log.warning("[WS-OC] No token — retry in 10s")
            time.sleep(10)
            continue

        streamer = None
        try:
            import upstox_client

            cfg = upstox_client.Configuration()
            cfg.access_token = token

            with _WS_LOCK:
                initial_keys = list(_WS_STATE["subscribed_keys"])

            streamer = upstox_client.MarketDataStreamerV3(
                upstox_client.ApiClient(cfg),
                initial_keys,
                "full",
            )

            last_seen_keys = list(initial_keys)

            def _on_open():
                log.info("[WS-OC] SDK connected — %d instruments subscribed", len(initial_keys))
                with _WS_LOCK:
                    _WS_STATE["connected"] = True
                    _WS_STATE["error"]     = None

            def _on_message(message):
                _parse_tick_sdk(message)
                # Handle mid-run expiry switch
                with _WS_LOCK:
                    current_keys = list(_WS_STATE["subscribed_keys"])
                nonlocal last_seen_keys
                if current_keys != last_seen_keys:
                    if last_seen_keys:
                        try: streamer.unsubscribe(last_seen_keys)
                        except Exception: pass
                    if current_keys:
                        try:
                            streamer.subscribe(current_keys, "full")
                            log.info("[WS-OC] Re-subscribed: %d instruments", len(current_keys))
                        except Exception: pass
                    last_seen_keys = list(current_keys)

            def _on_close(close_status_code=None, close_msg=None):
                log.warning("[WS-OC] SDK connection closed (code=%s)", close_status_code)
                with _WS_LOCK:
                    _WS_STATE["connected"] = False

            def _on_error(err):
                err_str = str(err)
                log.warning("[WS-OC] SDK error: %s", err_str[:120])
                with _WS_LOCK:
                    _WS_STATE["connected"] = False
                    _WS_STATE["error"]     = err_str[:80]
                if "401" in err_str or "410" in err_str:
                    try: TOKEN_MANAGER.clear()
                    except Exception: pass

            def _on_reconnecting(msg=None):
                log.info("[WS-OC] SDK reconnecting... %s", msg or "")

            streamer.on("open",         _on_open)
            streamer.on("message",      _on_message)
            streamer.on("close",        _on_close)
            streamer.on("error",        _on_error)
            streamer.on("reconnecting", _on_reconnecting)
            streamer.auto_reconnect(True, 5, 9999)

            streamer.connect()   # blocking until disconnect/error

        except ImportError:
            log.error("[WS-OC] upstox_client not installed. Run: pip install upstox-python-sdk")
            time.sleep(30)
            continue
        except Exception as e:
            log.warning("[WS-OC] SDK exception: %s — retry in 5s", str(e)[:80])
        finally:
            if streamer:
                try: streamer.disconnect()
                except Exception: pass
            with _WS_LOCK:
                _WS_STATE["connected"] = False

        if _WS_STATE["stop_flag"]:
            break
        time.sleep(5)

    log.info("[WS-OC] WebSocket option chain thread stopped")


# ─── Public API: start / stop / switch expiry ─────────────────────────────────

def start_ws_option_chain(expiry_date: str, spot: float):
    """
    Load instruments for expiry_date, populate _WS_STATE, and launch the
    background WebSocket thread if not already running.
    Safe to call multiple times — idempotent.
    """
    keys = _load_instrument_keys_for_expiry(expiry_date, spot)

    with _WS_LOCK:
        _WS_STATE["current_expiry"]  = expiry_date
        _WS_STATE["subscribed_keys"] = keys
        _WS_STATE["spot"]            = spot

    with _OC_LOCK:
        LIVE_OPTION_CHAIN.clear()

    # Launch thread only if not already alive
    with _WS_LOCK:
        t = _WS_STATE["thread"]
        if t is None or not t.is_alive():
            _WS_STATE["stop_flag"] = False
            new_t = threading.Thread(
                target=_ws_option_chain_thread,
                daemon=True,
                name="ws-option-chain",
            )
            _WS_STATE["thread"] = new_t
            new_t.start()
            log.info("[WS-OC] Thread started for expiry=%s", expiry_date)
        else:
            log.info("[WS-OC] Thread already running — switched to expiry=%s", expiry_date)


def switch_ws_expiry(new_expiry: str, spot: float):
    """
    Switch the live subscription to a new expiry.
    Clears LIVE_OPTION_CHAIN, loads new instrument_keys, and
    lets the running thread re-subscribe automatically.
    """
    log.info("[WS-OC] Switching expiry: %s → %s", _WS_STATE.get("current_expiry"), new_expiry)
    keys = _load_instrument_keys_for_expiry(new_expiry, spot)

    with _OC_LOCK:
        LIVE_OPTION_CHAIN.clear()

    with _WS_LOCK:
        _WS_STATE["current_expiry"]  = new_expiry
        _WS_STATE["subscribed_keys"] = keys
        _WS_STATE["spot"]            = spot

    log.info("[WS-OC] Switched. New instrument count: %d", len(keys))


def stop_ws_option_chain():
    """Gracefully stop the WebSocket thread."""
    with _WS_LOCK:
        _WS_STATE["stop_flag"] = True
    log.info("[WS-OC] Stop flag set")


def get_live_option_chain_snapshot() -> dict:
    """Return a safe copy of LIVE_OPTION_CHAIN for API responses."""
    with _OC_LOCK:
        return {
            str(int(strike)): {
                "CE": dict(data.get("CE", {"ltp": 0, "oi": 0, "volume": 0})),
                "PE": dict(data.get("PE", {"ltp": 0, "oi": 0, "volume": 0})),
            }
            for strike, data in sorted(LIVE_OPTION_CHAIN.items())
        }

# ═══════════════════════════════════════════════════════════════════════════════
# ─── END WEBSOCKET OPTION CHAIN SYSTEM ────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════════

# ─── Strategy registry (in-memory, persisted to JSON) ────────────────────────
STRATEGIES_FILE = os.path.join(os.path.dirname(__file__), "data", "strategies.json")

DEFAULT_STRATEGIES = [
    {
        "id":          "ema_straddle",
        "name":        "EMA Straddle",
        "description": "EMA crossover straddle on NIFTY options (5-min)",
        "instrument":  "NIFTY Options (CE+PE)",
        "active":      True,
    },
    {
        "id":          "st_ema",
        "name":        "SuperTrend + EMA",
        "description": "SuperTrend(10,3) on 5-min + 100 EMA on 15-min | NIFTY Futures",
        "instrument":  "NIFTY Futures (auto-rollover)",
        "active":      True,   # MULTI-STRATEGY: both run by default now
    },
]

# ── Per-strategy DB paths ─────────────────────────────────────────────────────
BASE_DIR_DS = os.path.dirname(__file__)

def _strategy_db(strategy_id: str, mode: str) -> str:
    """Return the sqlite DB path for a given strategy + mode (paper/live)."""
    fname = f"{mode}_trades_{strategy_id}.db"
    return os.path.join(BASE_DIR_DS, "data", fname)

# Convenience aliases
PAPER_DB_ST  = _strategy_db("st_ema", "paper")
LIVE_DB_ST   = _strategy_db("st_ema", "live")

def load_strategies():
    """Load strategies, always merging disk state with DEFAULT_STRATEGIES registry."""
    disk: dict = {}
    if os.path.exists(STRATEGIES_FILE):
        try:
            with open(STRATEGIES_FILE) as f:
                saved = json.load(f)
            disk = {s["id"]: s for s in saved if isinstance(s, dict) and "id" in s}
        except Exception:
            pass
    result = []
    for meta in DEFAULT_STRATEGIES:
        rec = dict(meta)
        if meta["id"] in disk:
            rec["active"] = disk[meta["id"]].get("active", meta["active"])
        result.append(rec)
    return result

def save_strategies(strategies: list):
    """
    Persist strategies as-is.
    MULTI-STRATEGY: mutual exclusion removed — any number of strategies
    (including all of them) may be active at the same time.
    NOTE: this is the function actually used by /api/strategies/<sid>/toggle
    and the other /api/strategies routes below. There is a separate,
    similarly-named module strategy_manager.py with its own registry that
    this file does NOT call into for persistence — that module is only
    used (read-only) by /api/start to resolve a strategy's display name.
    Keeping both in sync (no mutual exclusion in either) avoids the bug
    where toggling here silently re-collapsed back to one active strategy.
    """
    os.makedirs(os.path.dirname(STRATEGIES_FILE), exist_ok=True)
    with open(STRATEGIES_FILE, "w") as f:
        json.dump(strategies, f, indent=2)

# ─── OTP Login state ─────────────────────────────────────────────────────────
OTP_SESSION = {"mobile": None, "otp_token": None}

# ─── Flask app ───────────────────────────────────────────────────────────────
app = Flask(__name__)
CORS(app)

log = logging.getLogger("dashboard")

from order_book import (
    init_db, get_open_trade, get_all_trades,
    get_all_orders, get_daily_pnl, get_trade_stats,
)
from risk_management import get_risk_status, RISK

from config import (
    TOTAL_CAPITAL, DEPLOYED_CAPITAL, TRADING_MODE,
    OUTPUT_DIR, PAPER_DB, UPSTOX_BASE, UPSTOX_BASE_V3, API_KEY, API_SECRET, REDIRECT_URI,
)

init_db()

# ─── Helpers ──────────────────────────────────────────────────────────────────
def ok(data):
    return jsonify({"status": "ok", "data": data})

def err(msg, code=400):
    return jsonify({"status": "error", "message": msg}), code


# ─── NSE Holiday / Trading Day Cache ─────────────────────────────────────────
# Uses the `holidays` library's NSE (National Stock Exchange of India)
# calendar for an accurate, maintained holiday list. Previously this called
# the Upstox /v2/market/timings/NSE endpoint, which returns single-day
# market timing info — not a holiday calendar — so it never actually
# detected holidays. This is a display-only fix (used by /api/status's
# is_trading_day flag); it does not change any engine's entry logic.
def _is_real_trading_day(d: "date") -> bool:
    """
    Returns True if d is a real NSE trading day:
    - Must be Mon-Fri (weekday < 5)
    - Must NOT be an NSE holiday (per the `holidays` library)
    Falls back to weekday-only if the `holidays` package is unavailable.
    """
    from trading_calendar import is_trading_day as _is_trading_day
    return _is_trading_day(d)


def is_market_open() -> bool:
    try:
        from zoneinfo import ZoneInfo
        now = datetime.now(ZoneInfo("Asia/Kolkata"))
    except Exception:
        now = datetime.utcnow() + timedelta(hours=5, minutes=30)
    if not _is_real_trading_day(now.date()):
        return False
    t = now.time()
    return dtime(9, 15) <= t <= dtime(15, 30)

def is_market_closed_today() -> bool:
    try:
        from zoneinfo import ZoneInfo
        now = datetime.now(ZoneInfo("Asia/Kolkata"))
    except Exception:
        now = datetime.utcnow() + timedelta(hours=5, minutes=30)

    if not _is_real_trading_day(now.date()):
        return True

    t = now.time()

    # BEFORE 9:00 → CLOSED
    if t < dtime(9, 0):
        return True

    # 9:00–9:15 → NOT closed (pre-market)
    if dtime(9, 0) <= t < dtime(9, 15):
        return False

    # AFTER 15:30 → CLOSED
    if t > dtime(15, 30):
        return True

    return False


# ─── Last-close price cache (used after market hours) ────────────────────────
_CLOSE_PRICE_CACHE = {"price": None, "date": None}

def get_last_close_price() -> float:
    """
    Returns the last known closing price of NIFTY 50.
    Works after market hours by fetching the last candle from
    Upstox historical-candle API for the most recent trading day.
    Result is cached per calendar day so we don't spam the API.
    """
    global _CLOSE_PRICE_CACHE
    today_str = date.today().isoformat()

    # Return cached value if already fetched today
    if _CLOSE_PRICE_CACHE["date"] == today_str and _CLOSE_PRICE_CACHE["price"]:
        return _CLOSE_PRICE_CACHE["price"]

    try:
        from auth import auth_headers, TOKEN_MANAGER
        from config import INDEX_TOKEN
        from datetime import timedelta

        if not TOKEN_MANAGER.is_valid():
            return 0.0

        # Find last weekday (most recent trading day)
        d = date.today()
        while d.weekday() >= 5:
            d -= timedelta(days=1)

        from_date     = d.isoformat()
        to_date       = d.isoformat()
        encoded_token = urllib.parse.quote(INDEX_TOKEN, safe="")
        url = f"{UPSTOX_BASE}/historical-candle/{encoded_token}/1minute/{to_date}/{from_date}"
        resp = requests.get(url, headers=auth_headers(), timeout=10)

        if resp.status_code != 200:
            log.warning("get_last_close_price: API %d — %s", resp.status_code, resp.text[:200])
            return 0.0

        raw = resp.json().get("data", {}).get("candles", [])
        if not raw:
            return 0.0

        # candles newest-first from historical API; index 0 = last candle of day
        last_candle = raw[0]
        close_price = float(last_candle[4])  # index 4 = close

        _CLOSE_PRICE_CACHE["price"] = close_price
        _CLOSE_PRICE_CACHE["date"]  = today_str
        log.info("Last NIFTY close price: %.2f (date=%s)", close_price, from_date)
        return close_price

    except Exception as e:
        log.warning("get_last_close_price() failed: %s", e)
        return 0.0

# ─── Expiry list helper ───────────────────────────────────────────────────────
_EXPIRY_CACHE = {"expiries": None, "fetched": 0}


def _synthetic_expiries() -> list:
    """
    REMOVED — synthetic/hardcoded expiries are no longer used.
    Stub exists only so accidental calls produce a clear error, not silent fake data.
    """
    raise RuntimeError(
        "_synthetic_expiries() called but synthetic fallback is disabled. "
        "Ensure the Upstox API is reachable and the user is authenticated."
    )


def _synthetic_strikes(spot: float) -> list:
    """
    REMOVED — synthetic/hardcoded strikes are no longer used.
    Stub exists only so accidental calls produce a clear error, not silent fake data.
    """
    raise RuntimeError(
        "_synthetic_strikes() called but synthetic fallback is disabled. "
        "Ensure the Upstox API is reachable and the user is authenticated."
    )


def get_nifty_expiries() -> list[str]:
    """
    Fetch real upcoming NIFTY expiry dates strictly from the Upstox authenticated API.

    Rules:
      - NO synthetic / hardcoded fallback dates.
      - NO weekday-based logic (no Thursday assumption).
      - Only records whose instrument_key contains 'NIFTY' (case-insensitive)
        and whose name/underlying confirms NIFTY (not BANKNIFTY, FINNIFTY, etc.)
        are kept.
      - Returns [] and logs an error if the API call fails or returns no data.
      - Caller is responsible for deciding what to show on empty list.

    Returns:
        Sorted list of date strings: ["2026-04-17", "2026-04-24", ...]
        Up to 6 upcoming expiries.
    """
    global _EXPIRY_CACHE
    # Cache for 1 hour — avoids hammering the API on every poll
    if _EXPIRY_CACHE["expiries"] and time.time() - _EXPIRY_CACHE["fetched"] < 3600:
        return _EXPIRY_CACHE["expiries"]

    from auth import auth_headers, TOKEN_MANAGER
    if not TOKEN_MANAGER.is_valid():
        log.warning("get_nifty_expiries: not authenticated — cannot fetch real expiries")
        return []

    try:
        from config import INDEX_TOKEN      # e.g. "NSE_INDEX|Nifty 50"

        url    = f"{UPSTOX_BASE}/option/contract"
        params = {"instrument_key": INDEX_TOKEN}
        resp   = requests.get(url, headers=auth_headers(), params=params, timeout=10)

        if resp.status_code != 200:
            log.error(
                "get_nifty_expiries: Upstox API returned HTTP %d — %s",
                resp.status_code, resp.text[:200]
            )
            return []

        raw_records = resp.json().get("data", [])
        if not raw_records:
            log.error("get_nifty_expiries: API returned empty data list for %s", INDEX_TOKEN)
            return []

        today = date.today()

        # ── Strict NIFTY-only filter ──────────────────────────────────────────
        # The /option/contract endpoint returns ALL F&O contracts for the
        # underlying index.  When called with NSE_INDEX|Nifty 50 it should
        # already be scoped, but guard against any bleed-in from
        # BANKNIFTY / FINNIFTY / MIDCPNIFTY by validating the instrument key
        # and the 'name' field if present.
        _bad = ("BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT", "NIFTYIT")

        # Separate weekly and monthly contracts
        weekly_expiries:  set[str] = set()
        monthly_expiries: set[str] = set()

        for rec in raw_records:
            expiry_str = rec.get("expiry", "")
            if not expiry_str:
                continue

            try:
                expiry_date = datetime.strptime(expiry_str, "%Y-%m-%d").date()
            except ValueError:
                log.debug("get_nifty_expiries: skipping bad expiry format %r", expiry_str)
                continue

            # Only today or future expiries
            if expiry_date < today:
                continue

            # NIFTY-only guard (no BANKNIFTY / FINNIFTY etc.)
            ikey = str(rec.get("instrument_key", "")).upper()
            name = str(rec.get("name", "") or rec.get("tradingsymbol", "")).upper()
            if any(b in ikey for b in _bad) or not ("NIFTY" in ikey or "NIFTY" in name):
                continue

            # Bucket by weekly flag — Upstox sets this from the exchange calendar
            if rec.get("weekly", True):
                weekly_expiries.add(expiry_str)
            else:
                monthly_expiries.add(expiry_str)

        if not weekly_expiries and not monthly_expiries:
            log.error(
                "get_nifty_expiries: no valid NIFTY expiries found in API response "
                "(got %d total records for %s)", len(raw_records), INDEX_TOKEN
            )
            return []

        # ── Build the expiry list: all contracts in the current month + pin monthly ──
        # Rule:
        #   1. Take all weekly expiries whose month == today's month  (current-month weeklies)
        #   2. Always include the nearest monthly expiry (even if next month)
        #      so the order-execution contract is always visible in the UI
        #   3. Sort the combined set

        this_month_weeklies = sorted(
            e for e in weekly_expiries
            if datetime.strptime(e, "%Y-%m-%d").date().month == today.month
            and datetime.strptime(e, "%Y-%m-%d").date().year  == today.year
        )

        # Nearest upcoming monthly (could be this month or next if this month's passed)
        sorted_monthlies = sorted(monthly_expiries)
        nearest_monthly  = sorted_monthlies[0] if sorted_monthlies else None

        combined = sorted(set(this_month_weeklies) | (
            {nearest_monthly} if nearest_monthly else set()
        ))

        if not combined:
            # Fallback: just return sorted weeklies if somehow nothing matched
            combined = sorted(weekly_expiries | monthly_expiries)

        log.info(
            "NIFTY expiries — this-month weeklies: %s | nearest monthly: %s",
            this_month_weeklies, nearest_monthly
        )
        _EXPIRY_CACHE["expiries"] = combined
        _EXPIRY_CACHE["fetched"]  = time.time()
        log.info("NIFTY expiries fetched from API: %s", combined)
        return combined

    except Exception as e:
        log.error("get_nifty_expiries: unexpected error — %s", e, exc_info=True)
        return []


def fetch_option_chain_for_expiry(expiry_date: str, spot: float) -> list[dict]:
    """
    Fetch NIFTY option chain for a single expiry using Upstox v2 REST API.
    GET /v2/option/chain?instrument_key=NSE_INDEX|Nifty 50&expiry_date=YYYY-MM-DD

    Returns list of {strike, ce_ltp, pe_ltp} sorted by strike, centred on ATM ±10.
    Returns [] (empty list) on any failure — NO synthetic/hardcoded strike fallback.
    Caller must handle an empty list explicitly.
    """
    try:
        from auth import auth_headers
        from config import INDEX_TOKEN

        url    = f"{UPSTOX_BASE}/option/chain"
        params = {"instrument_key": INDEX_TOKEN, "expiry_date": expiry_date}
        resp   = requests.get(url, headers=auth_headers(), params=params, timeout=10)

        if resp.status_code != 200:
            log.error(
                "fetch_option_chain_for_expiry(%s): Upstox API returned HTTP %d — %s",
                expiry_date, resp.status_code, resp.text[:200]
            )
            return []

        data = resp.json().get("data", [])
        if not data:
            log.error(
                "fetch_option_chain_for_expiry(%s): API returned empty data",
                expiry_date
            )
            return []

        strike_map: dict[float, dict] = {}
        for rec in data:
            strike = float(rec.get("strike_price", 0) or 0)
            if strike <= 0:
                continue
            if strike not in strike_map:
                strike_map[strike] = {"ce_ltp": 0.0, "pe_ltp": 0.0}

            co    = rec.get("call_options") or {}
            po    = rec.get("put_options")  or {}
            ce_md = co.get("market_data")   or {}
            pe_md = po.get("market_data")   or {}

            # Primary: live ltp.  Fallback chain: last_price → close_price → prev_close
            ce_ltp = float(ce_md.get("ltp") or 0)
            if ce_ltp == 0:
                ce_ltp = float(
                    co.get("last_price") or ce_md.get("close_price") or
                    ce_md.get("prev_close_price") or 0
                )

            pe_ltp = float(pe_md.get("ltp") or 0)
            if pe_ltp == 0:
                pe_ltp = float(
                    po.get("last_price") or pe_md.get("close_price") or
                    pe_md.get("prev_close_price") or 0
                )

            strike_map[strike]["ce_ltp"] = ce_ltp
            strike_map[strike]["pe_ltp"] = pe_ltp

        strikes = sorted(strike_map.keys())
        if not strikes:
            log.error(
                "fetch_option_chain_for_expiry(%s): no valid strikes parsed from API data",
                expiry_date
            )
            return []

        # Centre on ATM ± 10 strikes
        atm     = min(strikes, key=lambda s: abs(s - spot)) if spot else strikes[len(strikes) // 2]
        atm_idx = strikes.index(atm)
        lo      = max(0, atm_idx - 10)
        hi      = min(len(strikes), atm_idx + 11)

        return [
            {"strike": s, "ce_ltp": strike_map[s]["ce_ltp"], "pe_ltp": strike_map[s]["pe_ltp"]}
            for s in strikes[lo:hi]
        ]

    except Exception as e:
        log.error(
            "fetch_option_chain_for_expiry(%s): unexpected error — %s",
            expiry_date, e, exc_info=True
        )
        return []

# ─── Routes ───────────────────────────────────────────────────────────────────
@app.route("/")
def home():
    return render_template("index.html")

# ── Auth: OAuth2 redirect flow ───────────────────────────────────────────────
@app.route("/api/auth/login_url")
def auth_login_url():
    from auth import get_auth_url
    return ok({"url": get_auth_url()})

@app.route("/callback")
def callback():
    try:
        
        from flask import request
        code = request.args.get("code")
        if not code:
            print("❌ No code received")
            return redirect("/?auth=error")
        exchange_code(code)
        print("✅ Login successful")
        return redirect("/?auth=success")
    except Exception as e:
        print("❌ CALLBACK ERROR:", str(e))
        return redirect("/?auth=error")

@app.route("/api/auth/status")
def auth_status():
    """
    Returns real authentication state.
    Locally valid token is double-checked against Upstox if it looks stale
    (within 30min of expiry or if we've seen recent 401s).
    This prevents the 'Connected' badge showing green when token is actually expired.
    """
    from auth import TOKEN_MANAGER
    authenticated = TOKEN_MANAGER.is_valid()
    secs_left = TOKEN_MANAGER.seconds_until_expiry() if authenticated else 0

    # If locally valid but close to expiry or token age is suspicious,
    # do a quick live Upstox check to confirm it still works
    if authenticated and secs_left < 3600:
        try:
            import requests as _req
            r = _req.get(
                f"{UPSTOX_BASE}/user/profile",
                headers=TOKEN_MANAGER.auth_headers(),
                timeout=5,
            )
            if r.status_code == 401:
                # Token rejected by Upstox — clear it so frontend shows login
                TOKEN_MANAGER.clear()
                authenticated = False
                secs_left = 0
                log.warning("[auth_status] Token rejected by Upstox (401) — cleared")
        except Exception:
            pass  # Network issue — keep local state, don't disrupt

    return ok({
        "authenticated": authenticated,
        "expires_in_seconds": int(secs_left),
        "fail_safe_triggered": False,
    })

@app.route("/api/auth/logout", methods=["POST"])
def auth_logout():
    from auth import clear_tokens
    clear_tokens()
    return ok({"message": "Logged out successfully"})

# ── Capital check helper (live mode only) ────────────────────────────────────
# FIX: No longer makes its own HTTP call — delegates to risk_management's shared
# cache (get_funds_dict) which uses segment="SEC", timeout=8s, and exponential
# back-off.  This eliminates the duplicate Upstox call on every dashboard poll
# and ensures both modules always see the same data.
def _fetch_upstox_available_margin() -> dict:
    """
    Fetch available equity margin using the shared risk_management cache.
    Returns dict:
        {
            "available": float,   # usable cash / available_margin
            "used":      float,   # used_margin
            "total":     float,   # available + used
            "ok":        bool,    # True if data is fresh (not stale/errored)
            "error":     str,     # non-empty on failure
            "is_stale":  bool,    # True when serving last-good cached value
        }
    """
    result = {
        "available": 0.0, "used": 0.0, "total": 0.0,
        "ok": False, "error": "", "is_stale": False,
    }
    try:
        from auth import TOKEN_MANAGER
        if not TOKEN_MANAGER.is_valid():
            result["error"] = "Not authenticated — please login first"
            return result

        # Use the shared, cached fetcher from risk_management
        from risk_management import get_funds_dict
        fd = get_funds_dict()

        if fd.get("error") and not fd.get("is_stale"):
            # Complete failure — no data at all
            result["error"]    = fd["error"]
            result["is_stale"] = False
            return result

        available = fd.get("available_margin", 0.0)
        used      = fd.get("used_margin",      0.0)

        result.update({
            "available": round(available, 2),
            "used":      round(used,      2),
            "total":     round(available + used, 2),
            "ok":        True,
            "is_stale":  fd.get("is_stale", False),
            "error":     fd.get("error") or "",
        })
    except Exception as e:
        result["error"] = f"Capital check failed: {e}"
        log.warning("[capital_check] %s", e)
    return result


_CAPITAL_CHECK_CACHE = {"data": None, "ts": 0.0}
_CAPITAL_CACHE_TTL   = 30   # seconds — avoids hammering Upstox on quick UI re-checks

@app.route("/api/capital/check", methods=["GET"])
def api_capital_check():
    """
    Quick endpoint for the UI to query available margin before activating live toggle.
    Returns: { available, used, total, required, sufficient, ok, error, market_closed }
    Pass ?refresh=1 to force a fresh fetch (e.g. after adding funds).
    """
    from config import DEPLOYED_CAPITAL

    force = freq.args.get("refresh", "0") == "1"
    now   = time.time()

    if not force and _CAPITAL_CHECK_CACHE["data"] and (now - _CAPITAL_CHECK_CACHE["ts"]) < _CAPITAL_CACHE_TTL:
        cached = dict(_CAPITAL_CHECK_CACHE["data"])
        cached["cached"] = True
        return ok(cached)

    cap = _fetch_upstox_available_margin()
    cap["required"] = DEPLOYED_CAPITAL

    # Detect market-closed state: ok=False but not auth error
    err_msg = cap.get("error", "") or ""
    is_auth_err = any(w in err_msg.lower() for w in ("auth", "login", "token", "not authenticated"))
    cap["market_closed"] = not cap["ok"] and not is_auth_err

    if cap["ok"]:
        # Live verification succeeded — allow if any positive balance
        cap["sufficient"] = cap["available"] > 0
    elif cap["market_closed"]:
        # Market is closed so Upstox cannot confirm balance right now.
        # Allow the toggle — the engine enforces market hours internally.
        cap["sufficient"]    = True
        cap["ok"]            = True
        cap["market_closed"] = True
    else:
        cap["sufficient"] = False

    cap["cached"] = False

    if cap["ok"]:
        _CAPITAL_CHECK_CACHE["data"] = dict(cap)
        _CAPITAL_CHECK_CACHE["ts"]   = now

    return ok(cap)


# ── Engine control ────────────────────────────────────────────────────────────
@app.route("/api/start", methods=["POST"])
def api_start():
    data = request.json or {}
    mode = data.get("mode", "live")
    # MULTI-STRATEGY: which strategy this start request targets.
    # Defaults to "ema_straddle" to preserve old behavior for any caller
    # that doesn't pass strategy_id (e.g. legacy frontend code).
    strategy_id = data.get("strategy_id", "ema_straddle")

    if mode not in ("live", "paper"):
        return err("Invalid mode. Use 'live' or 'paper'")

    if strategy_id not in ENGINES:
        return err(f"Unknown strategy_id: {strategy_id}")

    eng = ENGINES[strategy_id]

    # If already running in the SAME mode, treat as no-op (idempotent)
    if eng["running"] and eng["mode"] == mode:
        return ok({"message": f"{mode.upper()} already running"})

    # ── LIVE MODE: verify real capital before allowing start ──────────────────
    if mode == "live":
        # Force a fresh margin fetch (bypass cache) at the moment user turns ON live.
        from risk_management import _FUNDS_CACHE
        _FUNDS_CACHE["ts"] = 0.0   # invalidate cache to force fresh call
        cap = _fetch_upstox_available_margin()

        if not cap["ok"]:
            # If the failure is auth-related, hard block
            err_msg = cap.get("error", "")
            if "auth" in err_msg.lower() or "login" in err_msg.lower() or "token" in err_msg.lower():
                return err(f"Cannot start live trading: {cap['error']}", 400)
            # Any other failure (network, 423 market closed, etc.) — allow start
            log.warning(
                "[engine:%s] Capital check inconclusive (%s) — allowing start; "
                "engine will enforce market hours internally.", strategy_id, err_msg
            )
        elif cap["available"] <= 0:
            # Confirmed zero balance — block with the required popup message
            return err("Please add fund then process will be continue", 402)
        else:
            # Issue 4: Available Capital must equal Total Capital (no deployed positions)
            live_total = cap["available"] + cap["used"]
            if live_total > 0 and abs(cap["available"] - live_total) >= 1.0:
                return err(
                    f"Cannot enable live trading: capital is currently deployed "
                    f"(Available Rs {cap['available']:,.0f} != Total Rs {live_total:,.0f}). "
                    f"Please close all positions first.", 402
                )
            log.info(
                "[engine:%s] Capital check PASSED — available Rs %.0f",
                strategy_id, cap["available"],
            )

    # If THIS strategy's engine is running in a DIFFERENT mode, stop it first.
    # NOTE: this only touches this strategy's own slot — the other strategy's
    # engine (if running) is completely unaffected.
    if eng["running"] or (eng["thread"] and eng["thread"].is_alive()):
        eng["stop_flag"] = True
        eng["running"]   = False
        # Give the thread up to 300 ms to notice the flag; don't block the request
        old_thread = eng["thread"]
        if old_thread and old_thread.is_alive():
            old_thread.join(timeout=0.3)

    def run_engine():
        eng["stop_flag"] = False
        try:
            from strategy_manager import load_strategies
            meta = next((s for s in load_strategies() if s["id"] == strategy_id), None)
            strategy_name = meta["name"] if meta else strategy_id

            log.info("[Engine:%s] Starting mode=%s | strategy=%s (%s)",
                     strategy_id, mode, strategy_id, strategy_name)

            if mode == "live":
                if strategy_id == "st_ema":
                    from live_trading_st import LiveTraderST
                    trader = LiveTraderST()
                    trader.run()
                else:
                    import live_trading
                    live_trading.main()
            else:
                # paper mode
                if strategy_id == "st_ema":
                    from paper_trading_st import PaperTraderST
                    trader = PaperTraderST()
                    trader.run()
                else:
                    from paper_trading import PaperTrader
                    trader = PaperTrader()
                    trader.run()
        except Exception as e:
            log.error("[Engine:%s] crashed: %s", strategy_id, e, exc_info=True)
        finally:
            eng["running"] = False
            eng["mode"]    = None
            eng["stop_flag"] = False

    t = threading.Thread(target=run_engine, daemon=True, name=f"engine-{strategy_id}-{mode}")
    eng["thread"]  = t
    eng["running"] = True
    eng["mode"]    = mode
    t.start()

    from strategy_manager import load_strategies as _ls
    _meta = next((s for s in _ls() if s["id"] == strategy_id), None)
    _sname = _meta["name"] if _meta else strategy_id
    return ok({"message": f"{mode.upper()} started | strategy: {_sname}"})


@app.route("/api/stop", methods=["POST"])
def api_stop():
    data = request.json or {}
    # MULTI-STRATEGY: which strategy this stop request targets.
    # Defaults to "ema_straddle" to preserve old behavior for any caller
    # that doesn't pass strategy_id (e.g. legacy frontend code).
    strategy_id = data.get("strategy_id", "ema_straddle")

    if strategy_id not in ENGINES:
        return err(f"Unknown strategy_id: {strategy_id}")

    eng = ENGINES[strategy_id]

    # Always succeeds — idempotent.  If already stopped, just return ok.
    if not eng["running"] and not (eng["thread"] and eng["thread"].is_alive()):
        eng["running"]   = False
        eng["stop_flag"] = False
        return ok({"message": "Bot already stopped"})

    # 1. Signal the engine loop to exit on its next iteration (non-blocking)
    eng["stop_flag"] = True
    eng["running"]   = False   # UI reflects stopped immediately

    # 2. EMA STRADDLE ONLY: exit any open straddle position in a background
    #    thread so this request returns fast. ST-EMA manages its own position
    #    exits internally (no external force-exit hook exists for it today,
    #    same as before this change) so this step is skipped for st_ema.
    if strategy_id == "ema_straddle":
        def _exit_position_async():
            try:
                pos = get_open_trade()
                if pos:
                    from execution import exit_trade_orders
                    from risk_management import on_trade_exit
                    pos_dict = {
                        "trade_ref":  pos["trade_ref"],
                        "trade_type": pos["trade_type"],
                        "strike":     pos["strike"],
                        "expiry_str": pos["expiry"],
                        "ce_entry":   pos["ce_entry_price"],
                        "pe_entry":   pos["pe_entry_price"],
                        "margin":     pos["margin"],
                        "ce_key":     f"NFO_OPT|NIFTY|{pos['expiry']}|{pos['strike']}|CE",
                        "pe_key":     f"NFO_OPT|NIFTY|{pos['expiry']}|{pos['strike']}|PE",
                        "ce_symbol":  f"NIFTY{pos['expiry']}{pos['strike']}CE",
                        "pe_symbol":  f"NIFTY{pos['expiry']}{pos['strike']}PE",
                    }
                    result = exit_trade_orders(pos_dict, "MANUAL STOP")
                    on_trade_exit(result["pnl_inr"], pos["margin"])
                    log.info("[Engine:ema_straddle] Background position exit complete")
            except Exception as e:
                log.error("[Engine:ema_straddle] Background exit error: %s", e)
            finally:
                eng["stop_flag"] = False

        threading.Thread(target=_exit_position_async, daemon=True, name="stop-exit-ema_straddle").start()
    else:
        eng["stop_flag"] = False

    return ok({"message": "Bot stopped"})

# ── Status / core ─────────────────────────────────────────────────────────────
@app.route("/api/mode")
def api_mode():
    # MULTI-STRATEGY: report both engines. Legacy top-level "mode" key kept
    # pointing at ema_straddle so old frontend code still works unchanged.
    return ok({
        "mode": ENGINES["ema_straddle"]["mode"] or TRADING_MODE,
        "engines": {
            sid: {"mode": e["mode"] or TRADING_MODE, "running": e["running"]}
            for sid, e in ENGINES.items()
        },
    })

def _get_live_engine_state() -> dict:
    """Read ENGINE_STATE from live_trading if available (zero-latency portfolio)."""
    try:
        import live_trading
        with live_trading.STATE_LOCK:
            return dict(live_trading.ENGINE_STATE)
    except Exception:
        return {}

@app.route("/api/ping")
def api_ping():
    """
    Lightweight latency probe — returns server timestamp and byte payload.
    Used by the front-end ping/signal indicator to measure round-trip time
    and compute data throughput without triggering heavy DB/risk queries.
    """
    payload = {
        "pong": True,
        "ts":   time.time(),
        "server_time": datetime.now().strftime("%H:%M:%S.%f")[:-3],
        # ~200 bytes of padding so we can measure KB/s meaningfully
        "info": {
            "ws_connected":  _WS_STATE.get("connected", False),
            "ws_error":      _WS_STATE.get("error"),
            "engine_running": ENGINE.get("running", False),
            "mode":          ENGINE.get("mode") or "unknown",
            # Recommended minimums for smooth algo operation
            "req_ping_ms":   200,   # max acceptable ping
            "opt_ping_ms":   80,    # optimal ping
            "req_speed_kbs": 50,    # min KB/s
            "opt_speed_kbs": 200,   # optimal KB/s
        }
    }
    return ok(payload)


@app.route("/api/status")
def api_status():
    rs    = get_risk_status()
    stats = get_trade_stats()
    try:
        from zoneinfo import ZoneInfo
        now_ist = datetime.now(ZoneInfo("Asia/Kolkata"))
    except Exception:
        now_ist = datetime.utcnow() + timedelta(hours=5, minutes=30)

    t = now_ist.time()
    is_trading_day = _is_real_trading_day(now_ist.date())

    # Determine market phase for rich UI
    if not is_trading_day:
        market_phase = "closed"
    elif t < dtime(9, 0):
        market_phase = "closed"
    elif dtime(9, 0) <= t < dtime(9, 8):
        market_phase = "premarket"          # 09:00–09:08 Pre-Market Open
    elif dtime(9, 8) <= t < dtime(9, 14, 30):
        market_phase = "waiting"            # 09:08–09:14:30 Waiting
    elif dtime(9, 14, 30) <= t < dtime(9, 15):
        # Countdown: 30s window before open
        secs_left = int((dtime(9, 15).hour * 3600 + dtime(9, 15).minute * 60)
                        - (t.hour * 3600 + t.minute * 60 + t.second))
        market_phase = f"countdown:{max(0, secs_left)}"
    elif dtime(9, 15) <= t <= dtime(15, 30):
        market_phase = "open"
    else:
        market_phase = "closed"

    return ok({
        "risk":           rs,
        "stats":          stats,
        "mode":           ENGINES["ema_straddle"]["mode"] or TRADING_MODE,
        "running":        ENGINES["ema_straddle"]["running"],
        # MULTI-STRATEGY: per-strategy engine state, for the dashboard to show
        # independent start/stop status per strategy.
        "engines": {
            sid: {
                "mode":    e["mode"] or TRADING_MODE,
                "running": e["running"],
            }
            for sid, e in ENGINES.items()
        },
        "time":           now_ist.strftime("%H:%M:%S"),
        "date":           now_ist.strftime("%d %b %Y"),
        "market_open":    is_market_open(),
        "market_closed":  is_market_closed_today(),
        "market_phase":   market_phase,
        "is_trading_day": is_trading_day,
    })

# ── Capital ───────────────────────────────────────────────────────────────────
@app.route("/api/capital")
def api_capital():
    rs = get_risk_status()

    # Always fetch live Upstox funds — regardless of mode or market hours.
    from risk_management import get_funds_dict
    fd = {}
    try:
        fd = get_funds_dict()
    except Exception as e:
        log.debug("Capital page funds read error: %s", e)

    mode = ENGINE.get("mode") or TRADING_MODE

    # For paper mode: capital representation is from PaperRisk state.
    paper_total    = None
    paper_deployed = None
    paper_free     = None
    paper_equity   = None
    if mode == "paper":
        try:
            import paper_trading as _pt
            _trader = getattr(_pt, "_RUNNING_TRADER", None)
            if _trader is not None:
                paper_total    = round(_trader.risk.starting_capital, 2)
                paper_deployed = round(_trader.risk.capital_used, 2)
                paper_free     = round(_trader.risk.starting_capital - _trader.risk.capital_used, 2)
                paper_equity   = round(_trader.risk.equity, 2)
        except Exception:
            pass

    # Issue 4: live capital section meta-data
    live_available  = fd.get("available_margin")
    live_total      = (fd.get("available_margin", 0) or 0) + (fd.get("used_margin", 0) or 0)
    # Live Enable guard: available must equal total (no deployed capital)
    live_enable_ok  = (
        live_available is not None and live_total > 0
        and abs(live_available - live_total) < 1.0   # within Rs 1 tolerance
    )

    return ok({
        # ── Internal risk-state fields (always available) ──────────────────
        "total_capital":    rs["total_capital"],
        "deployed_capital": rs["deployed_capital"],
        "capital_used":     rs["capital_used"],
        "capital_free":     rs["capital_free"],
        "utilisation_pct":  rs["utilisation_pct"],
        # ── Daily P&L ──────────────────────────────────────────────────────
        "daily_pnl":        rs["daily_pnl"],
        "daily_loss_limit": rs["daily_loss_limit"],
        # ── Live broker fields (Issue 4: Live Trading Only section) ────────
        "available_margin":   live_available,
        "used_margin_live":   fd.get("used_margin"),
        "opening_balance":    fd.get("opening_balance"),
        "span_margin":        fd.get("span_margin"),
        "exposure_margin":    fd.get("exposure_margin"),
        "available_to_trade": fd.get("available_to_trade"),
        "pledged_margin":     fd.get("pledged_margin"),
        "cash_margin":        fd.get("cash_margin"),
        # Issue 4: expose whether live enable button should be active
        "live_enable_ok":     live_enable_ok,
        "live_enable_reason": (
            "" if mode != "live" and live_enable_ok
            else ("Available capital must equal total capital (no deployed positions)" if not live_enable_ok else "")
        ),
        # ── Paper trading capital fields (Issue 4: separate section) ───────
        "paper_total":    paper_total,
        "paper_deployed": paper_deployed,
        "paper_free":     paper_free,
        "paper_equity":   paper_equity,
        # ── Cache health ───────────────────────────────────────────────────
        "funds_stale":  fd.get("is_stale", False),
        "funds_error":  fd.get("error"),
        "active_mode":  mode,
    })


@app.route("/api/capital/set-paper", methods=["POST"])
def api_capital_set_paper():
    """
    Issue 4: Set the paper trading starting capital on the running PaperTrader instance.
    Body: { "starting_capital": 500000 }
    Only active when mode == "paper".
    """
    mode = ENGINE.get("mode") or TRADING_MODE
    if mode != "paper":
        return err("Paper capital can only be set when trading mode is 'paper'", 400)

    data = request.json or {}
    try:
        new_capital = float(data.get("starting_capital", 0))
    except (TypeError, ValueError):
        return err("starting_capital must be a number", 400)

    if new_capital <= 0:
        return err("starting_capital must be greater than zero", 400)

    try:
        import paper_trading as _pt
        _trader = getattr(_pt, "_RUNNING_TRADER", None)
        if _trader is None:
            return err("Paper trader is not running", 400)
        _trader.risk.starting_capital = new_capital
        log.info("[Dashboard] Paper starting_capital updated to Rs %.0f", new_capital)
        return ok({"starting_capital": new_capital, "message": "Paper capital updated"})
    except Exception as e:
        log.warning("[Dashboard] set-paper capital error: %s", e)
        return err(f"Failed to update paper capital: {e}", 500)


# ── Chart candles ─────────────────────────────────────────────────────────────
@app.route("/api/chart/candles")
def api_chart_candles():
    """
    Returns NIFTY 1-min candles.
    """

    count = int(request.args.get("count", 100))

    today_str     = date.today().isoformat()
    market_open   = is_market_open()
    market_closed = is_market_closed_today()

    try:
        from auth import auth_headers, load_tokens, is_valid
        tokens = load_tokens()
        if not is_valid(tokens):
            return ok({
                "candles": [],
                "market_open":   market_open,
                "market_closed": market_closed,
                "error": "Not authenticated — please login with Upstox first.",
            })

        from config import INDEX_TOKEN
        from datetime import timedelta

        # Upstox requires the instrument key to be URL-encoded when used in a
        # path segment (NSE_INDEX|Nifty 50  →  NSE_INDEX%7CNifty%2050)
        encoded_token = urllib.parse.quote(INDEX_TOKEN, safe="")

        # ── URL BUILD ──
        if market_open:
            # Live intraday candles
            url = f"{UPSTOX_BASE}/historical-candle/intraday/{encoded_token}/1minute"
            resp = requests.get(url, headers=auth_headers(), timeout=10)
            raw_candles = []
            if resp.status_code == 200:
                raw_candles = resp.json().get("data", {}).get("candles", [])
            log.info("Intraday candles: %d", len(raw_candles))

            # Parse — intraday returns oldest-first
            candles = []
            for c in raw_candles:
                try:
                    dt = datetime.fromisoformat(c[0][:19])
                    candles.append({
                        "time":   dt.strftime("%H:%M"),
                        "open":   float(c[1]), "high": float(c[2]),
                        "low":    float(c[3]), "close": float(c[4]),
                        "volume": int(c[5]) if len(c) > 5 else 0,
                    })
                except Exception:
                    continue
            candles = candles[-count:]
            spot_price = candles[-1]["close"] if candles else 0.0

            try:
                from execution import get_spot_ltp
                live_spot = get_spot_ltp()
                if live_spot and live_spot > 0:
                    spot_price = live_spot   # ✅ FORCE LTP even after market
            except Exception:
                pass
            return ok({
                "candles": candles, "spot": round(spot_price, 2),
                "market_open": True, "market_closed": False,
                "date": datetime.now().strftime("%Y-%m-%d"),  # ✅ CORRECT

            })

        else:
            # ── After-hours / weekend: fetch last 7 days and use the most recent day that has data ──
            to_date   = date.today()
            from_date = to_date - timedelta(days=7)
            url = (f"{UPSTOX_BASE}/historical-candle/{encoded_token}/1minute"
                   f"/{to_date.isoformat()}/{from_date.isoformat()}")

            resp = requests.get(url, headers=auth_headers(), timeout=15)

            if resp.status_code != 200:
                log.error("Upstox chart API error %d: %s", resp.status_code, resp.text[:300])
                return ok({
                    "candles": [], "spot": 0,
                    "market_open": False, "market_closed": market_closed,
                    "error": f"Upstox API returned {resp.status_code}: {resp.text[:200]}",
                })

            try:
                data = resp.json()
            except Exception as e:
                return ok({
                    "candles": [], "spot": 0,
                    "market_open": False, "market_closed": market_closed,
                    "error": "Invalid JSON from Upstox",
                })

            raw_candles = data.get("data", {}).get("candles", [])
            log.info("Historical candles fetched: %d (7-day window %s → %s)",
                     len(raw_candles), from_date, to_date)
            if raw_candles:
                log.info("Sample timestamps: first=%s  last=%s",
                         raw_candles[0][0], raw_candles[-1][0])

            # Upstox historical returns newest-first → reverse to oldest-first
            raw_candles = list(reversed(raw_candles))

            # Group candles by date, find the most recent date that has data
            date_groups: dict = {}
            for c in raw_candles:
                try:
                    dt = datetime.fromisoformat(c[0][:19])
                    d  = dt.date()
                    if d not in date_groups:
                        date_groups[d] = []
                    date_groups[d].append((dt, c))
                except Exception:
                    continue

            if not date_groups:
                close_price = get_last_close_price()
                return ok({
                    "candles": [], "spot": round(close_price, 2),
                    "market_open": False, "market_closed": market_closed,
                    "error": "No candle data in 7-day window",
                })

            # Pick the most recent date
            from datetime import timedelta
            today = date.today()
            
            # Prefer today's data if available
            if today in date_groups:
                chart_date = today
            else:
                # fallback to latest available day
                chart_date = max(date_groups.keys())
            
            # Safety: ensure it has enough candles
            if len(date_groups[chart_date]) < 10:
                # fallback to next latest valid day
                valid_days = [d for d in date_groups if len(date_groups[d]) >= 10]
                if valid_days:
                    chart_date = max(valid_days)
            day_candles = sorted(date_groups[chart_date], key=lambda x: x[0])
            log.info("Using chart_date=%s  candles=%d", chart_date, len(day_candles))
            candles = []
            for dt, c in day_candles:
                candles.append({
                    "time":   dt.strftime("%H:%M"),
                    "open":   float(c[1]), "high": float(c[2]),
                    "low":    float(c[3]), "close": float(c[4]),
                    "volume": int(c[5]) if len(c) > 5 else 0,
                })

            candles    = candles[-count:]
            try:
                from execution import get_spot_ltp
                spot_price = get_spot_ltp() or (candles[-1]["close"] if candles else 0)
            except Exception:
                spot_price = candles[-1]["close"] if candles else 0

            return ok({
                "candles":       candles,
                "spot":          round(spot_price, 2),
                "market_open":   False,
                "market_closed": market_closed,
                "date":          date.today().isoformat(),   # Always today's actual date
                "data_date":     chart_date.isoformat(),     # The trading session the candles belong to
            })

    except Exception as e:
        log.error("Chart candles error: %s", e, exc_info=True)
        return ok({
            "candles":       [],
            "spot":          0,
            "market_open":   market_open,
            "market_closed": market_closed,
            "error":         str(e),
        })


# ── Chart WebSocket (live candle streaming) ───────────────────────────────────
# Serves a raw WebSocket at /ws/chart.
# During market hours it streams new candles from Upstox intraday feed every
# ~5 s.  After hours it immediately sends the last session snapshot and closes.
#
# Protocol (server → client, JSON text frames):
#   { "type": "snapshot", "candles": [...], "spot": float, "date": "YYYY-MM-DD",
#     "data_date": "YYYY-MM-DD", "market_open": bool }
#   { "type": "tick",     "candle": {...},  "spot": float }   ← replaces last candle if same time
#   { "type": "closed" }                                       ← market closed / after-hours
#
# The server uses a stdlib raw-socket WS because flask-sockets / flask-sock
# may not be installed.  Falls back gracefully if the upgrade fails.

_CHART_WS_CLIENTS: list = []   # list of raw ssl sockets
_CHART_WS_LOCK = threading.Lock()

def _chart_ws_send(sock, obj: dict) -> bool:
    """Send a JSON text frame to a chart WS client."""
    try:
        data = json.dumps(obj).encode()
        return _ws_send_frame(sock, data)
    except Exception:
        return False


def _chart_ws_handler(sock):
    """
    Per-client thread: stream candle updates to one WS client.
    Polls /api/chart/candles internally every 5 s while market is open.
    """
    try:
        # ── Send initial snapshot ─────────────────────────────────────────────
        snapshot = _build_chart_snapshot()
        if not _chart_ws_send(sock, snapshot):
            return

        if not snapshot.get("market_open"):
            _chart_ws_send(sock, {"type": "closed"})
            return

        # ── Stream ticks while market open ────────────────────────────────────
        last_candle_time = None
        while True:
            time.sleep(5)
            if not is_market_open():
                _chart_ws_send(sock, {"type": "closed"})
                break

            update = _build_chart_tick(last_candle_time)
            if update:
                if not _chart_ws_send(sock, update):
                    break
                if update.get("type") == "tick" and update.get("candle"):
                    last_candle_time = update["candle"].get("time")
    except Exception as e:
        log.debug("[chart-ws] handler error: %s", e)
    finally:
        try:
            sock.close()
        except Exception:
            pass


def _build_chart_snapshot() -> dict:
    """Fetch current candle data and return as a snapshot dict."""
    try:
        from auth import auth_headers, load_tokens, is_valid
        from config import INDEX_TOKEN
        from datetime import timedelta

        tokens = load_tokens()
        if not is_valid(tokens):
            return {"type": "snapshot", "candles": [], "spot": 0,
                    "market_open": False, "market_closed": True, "error": "not_authenticated",
                    "date": date.today().isoformat(), "data_date": date.today().isoformat()}

        encoded_token = urllib.parse.quote(INDEX_TOKEN, safe="")
        market_open   = is_market_open()
        today_str     = date.today().isoformat()

        if market_open:
            url = f"{UPSTOX_BASE}/historical-candle/intraday/{encoded_token}/1minute"
            resp = requests.get(url, headers=auth_headers(), timeout=10)
            raw  = resp.json().get("data", {}).get("candles", []) if resp.status_code == 200 else []
            candles = []
            for c in raw:
                try:
                    dt = datetime.fromisoformat(c[0][:19])
                    candles.append({"time": dt.strftime("%H:%M"), "open": float(c[1]),
                                    "high": float(c[2]), "low": float(c[3]), "close": float(c[4]),
                                    "volume": int(c[5]) if len(c) > 5 else 0})
                except Exception:
                    continue
            candles = candles[-100:]
            try:
                from execution import get_spot_ltp
                spot = get_spot_ltp() or (candles[-1]["close"] if candles else 0)
            except Exception:
                spot = candles[-1]["close"] if candles else 0
            return {"type": "snapshot", "candles": candles, "spot": round(spot, 2),
                    "market_open": True, "market_closed": False,
                    "date": today_str, "data_date": today_str}
        else:
            # After-hours: reuse the REST logic result
            to_dt   = date.today()
            from_dt = to_dt - timedelta(days=7)
            url = (f"{UPSTOX_BASE}/historical-candle/{encoded_token}/1minute"
                   f"/{to_dt.isoformat()}/{from_dt.isoformat()}")
            resp = requests.get(url, headers=auth_headers(), timeout=15)
            if resp.status_code != 200:
                return {"type": "snapshot", "candles": [], "spot": 0,
                        "market_open": False, "market_closed": True,
                        "date": today_str, "data_date": today_str}
            raw = list(reversed(resp.json().get("data", {}).get("candles", [])))
            date_groups: dict = {}
            for c in raw:
                try:
                    dt = datetime.fromisoformat(c[0][:19])
                    d  = dt.date()
                    date_groups.setdefault(d, []).append((dt, c))
                except Exception:
                    continue
            if not date_groups:
                return {"type": "snapshot", "candles": [], "spot": 0,
                        "market_open": False, "market_closed": True,
                        "date": today_str, "data_date": today_str}
            chart_date = to_dt if to_dt in date_groups else max(date_groups.keys())
            valid = [d for d in date_groups if len(date_groups[d]) >= 10]
            if valid and len(date_groups.get(chart_date, [])) < 10:
                chart_date = max(valid)
            day_candles = [{"time": dt.strftime("%H:%M"), "open": float(c[1]),
                            "high": float(c[2]), "low": float(c[3]), "close": float(c[4]),
                            "volume": int(c[5]) if len(c) > 5 else 0}
                           for dt, c in sorted(date_groups[chart_date], key=lambda x: x[0])][-100:]
            try:
                from execution import get_spot_ltp
                spot = get_spot_ltp() or (day_candles[-1]["close"] if day_candles else 0)
            except Exception:
                spot = day_candles[-1]["close"] if day_candles else 0
            return {"type": "snapshot", "candles": day_candles, "spot": round(spot, 2),
                    "market_open": False, "market_closed": True,
                    "date": today_str, "data_date": chart_date.isoformat()}
    except Exception as e:
        log.error("[chart-ws] _build_chart_snapshot error: %s", e)
        return {"type": "snapshot", "candles": [], "spot": 0,
                "market_open": False, "market_closed": True,
                "date": date.today().isoformat(), "data_date": date.today().isoformat(),
                "error": str(e)}


def _build_chart_tick(last_time) -> dict | None:
    """Fetch latest intraday candles and return the newest candle as a tick."""
    try:
        from auth import auth_headers, load_tokens, is_valid
        from config import INDEX_TOKEN

        tokens = load_tokens()
        if not is_valid(tokens):
            return None

        encoded_token = urllib.parse.quote(INDEX_TOKEN, safe="")
        url = f"{UPSTOX_BASE}/historical-candle/intraday/{encoded_token}/1minute"
        resp = requests.get(url, headers=auth_headers(), timeout=8)
        if resp.status_code != 200:
            return None

        raw = resp.json().get("data", {}).get("candles", [])
        if not raw:
            return None

        # newest candle
        c  = raw[-1] if raw else raw[0]
        dt = datetime.fromisoformat(c[0][:19])
        candle = {"time": dt.strftime("%H:%M"), "open": float(c[1]),
                  "high": float(c[2]), "low": float(c[3]), "close": float(c[4]),
                  "volume": int(c[5]) if len(c) > 5 else 0}

        try:
            from execution import get_spot_ltp
            spot = get_spot_ltp() or candle["close"]
        except Exception:
            spot = candle["close"]

        return {"type": "tick", "candle": candle, "spot": round(spot, 2)}
    except Exception as e:
        log.debug("[chart-ws] _build_chart_tick error: %s", e)
        return None


from flask_sock import Sock

sock = Sock(app)

@sock.route('/ws/chart')
def ws_chart(ws):
    try:
        log.info("[chart-ws] Client connected")

        snapshot = _build_chart_snapshot()
        ws.send(json.dumps(snapshot))

        last_time = None

        while True:
            if is_market_open():
                tick = _build_chart_tick(last_time)
                if tick:
                    ws.send(json.dumps(tick))
                    last_time = tick["candle"]["time"]

            time.sleep(2)

    except Exception as e:
        log.error("[chart-ws] websocket error: %s", e)




# ── Position ──────────────────────────────────────────────────────────────────
@app.route("/api/position")
def api_position():
    pos = get_open_trade()
    if not pos:
        return ok(None)
    try:
        from execution import get_ltp
        from strategy import calc_pnl
        ce_key = f"NFO_OPT|NIFTY|{pos['expiry']}|{pos['strike']}|CE"
        pe_key = f"NFO_OPT|NIFTY|{pos['expiry']}|{pos['strike']}|PE"
        ce_ltp = get_ltp(ce_key)
        pe_ltp = get_ltp(pe_key)
        _, live_pnl, live_pct = calc_pnl(
            pos["trade_type"],
            pos["ce_entry_price"], pos["pe_entry_price"],
            ce_ltp, pe_ltp
        )
        pos["live_ce_ltp"]  = round(ce_ltp, 2)
        pos["live_pe_ltp"]  = round(pe_ltp, 2)
        pos["live_pnl"]     = round(live_pnl, 2)
        pos["live_pnl_pct"] = round(live_pct, 4)
    except Exception as e:
        log.debug("Live LTP enrichment failed: %s", e)
        pos["live_pnl"] = 0.0
    return ok(pos)

@app.route("/api/trades")
def api_trades():
    limit = int(freq.args.get("limit", 100))
    return ok(get_all_trades(limit))

@app.route("/api/orders")
def api_orders():
    limit = int(freq.args.get("limit", 200))
    return ok(get_all_orders(limit))

@app.route("/api/pnl/daily")
def api_pnl_daily():
    days = int(freq.args.get("days", 30))
    return ok(list(reversed(get_daily_pnl(days))))

@app.route("/api/pnl/cumulative")
def api_pnl_cumulative():
    days   = int(freq.args.get("days", 60))
    data   = list(reversed(get_daily_pnl(days)))
    cum    = 0
    result = []
    for row in data:
        cum += row["gross_pnl"] or 0
        result.append({"date": row["trade_date"], "cumulative_pnl": round(cum, 2)})
    return ok(result)

@app.route("/api/exit", methods=["POST"])
def api_manual_exit():
    pos = get_open_trade()
    if not pos:
        return err("No open position to exit")
    try:
        from execution import exit_trade_orders
        from risk_management import on_trade_exit
        pos_dict = {
            "trade_ref":  pos["trade_ref"],
            "trade_type": pos["trade_type"],
            "strike":     pos["strike"],
            "expiry_str": pos["expiry"],
            "ce_entry":   pos["ce_entry_price"],
            "pe_entry":   pos["pe_entry_price"],
            "margin":     pos["margin"],
            "ce_key":     f"NFO_OPT|NIFTY|{pos['expiry']}|{pos['strike']}|CE",
            "pe_key":     f"NFO_OPT|NIFTY|{pos['expiry']}|{pos['strike']}|PE",
            "ce_symbol":  f"NIFTY{pos['expiry']}{pos['strike']}CE",
            "pe_symbol":  f"NIFTY{pos['expiry']}{pos['strike']}PE",
        }
        result = exit_trade_orders(pos_dict, "MANUAL EXIT")
        on_trade_exit(result["pnl_inr"], pos["margin"])
        return ok({"message": "Exit placed", "pnl": result["pnl_inr"]})
    except Exception as e:
        log.error("Manual exit error: %s", e)
        return err(str(e), 500)

# ── Pre-trade margin calculator ───────────────────────────────────────────────
@app.route("/api/margin/calculate", methods=["POST"])
def api_margin_calculate():
    """
    Pre-trade real margin + charges breakdown.

    Request body (JSON):
        {
            "ce_instrument_key": "NFO_OPT|NIFTY|...|CE",
            "pe_instrument_key": "NFO_OPT|NIFTY|...|PE",
            "ce_ltp":  120.5,
            "pe_ltp":   95.0,
            "trade_type": "BUY",   // or "SELL"
            "spot":    22100.0     // optional — used only for synthetic fallback
        }

    Response:
        {
            "required_margin":  float,
            "span_margin":      float,
            "exposure_margin":  float,
            "is_estimated":     bool,   // true = Upstox API failed, synthetic used
            "charges":          { brokerage, stt, exchange_fee, sebi, stamp, gst, total_charges },
            "ce_instrument_key": str,
            "pe_instrument_key": str,
        }
    """
    body = freq.json or {}
    ce_key     = str(body.get("ce_instrument_key", "")).strip()
    pe_key     = str(body.get("pe_instrument_key", "")).strip()
    ce_ltp     = float(body.get("ce_ltp",    0))
    pe_ltp     = float(body.get("pe_ltp",    0))
    trade_type = str(body.get("trade_type", "SELL")).upper()
    spot       = float(body.get("spot",      0))

    if not ce_key or not pe_key:
        return err("ce_instrument_key and pe_instrument_key are required")
    if trade_type not in ("BUY", "SELL"):
        return err("trade_type must be BUY or SELL")
    if ce_ltp <= 0 or pe_ltp <= 0:
        return err("ce_ltp and pe_ltp must be positive")

    try:
        from risk_management import query_margin_for_trade
        result = query_margin_for_trade(
            ce_instrument_key=ce_key,
            pe_instrument_key=pe_key,
            ce_ltp=ce_ltp,
            pe_ltp=pe_ltp,
            trade_type=trade_type,
            spot=spot,
        )
        return ok(result)
    except Exception as e:
        log.error("margin/calculate error: %s", e)
        return err(str(e), 500)

# ── Strategy management ───────────────────────────────────────────────────────
@app.route("/api/strategies")
def api_strategies():
    return ok(load_strategies())

@app.route("/api/strategies", methods=["POST"])
def api_add_strategy():
    data = freq.json or {}
    name = str(data.get("name", "")).strip()
    if not name:
        return err("Strategy name required")
    strategies = load_strategies()
    new_id     = name.lower().replace(" ", "_")
    if any(s["id"] == new_id for s in strategies):
        return err("Strategy already exists")
    strategies.append({"id": new_id, "name": name, "active": True})
    save_strategies(strategies)
    return ok(strategies)

@app.route("/api/strategies/<sid>", methods=["DELETE"])
def api_delete_strategy(sid):
    strategies = load_strategies()
    strategies = [s for s in strategies if s["id"] != sid]
    save_strategies(strategies)
    return ok(strategies)

@app.route("/api/strategies/<sid>/toggle", methods=["POST"])
def api_toggle_strategy(sid):
    """
    MULTI-STRATEGY: toggle a single strategy's active flag independently.
    No mutual exclusion — both strategies can be active at the same time.
    Turning a strategy OFF here only flips its registry flag; if its engine
    is currently running, stop it via /api/stop with that strategy_id.
    """
    strategies = load_strategies()
    target = next((s for s in strategies if s["id"] == sid), None)
    if not target:
        return err(f"Unknown strategy: {sid}")
    new_active = not target.get("active", False)
    target["active"] = new_active
    save_strategies(strategies)
    log.info("[Strategy] %s active=%s", sid, new_active)
    return ok(load_strategies())

# ── Paper trading ─────────────────────────────────────────────────────────────
@app.route("/api/paper/trades")
def api_paper_trades():
    if not os.path.exists(PAPER_DB):
        return ok([])
    import sqlite3
    limit = int(freq.args.get("limit", 100))
    try:
        con  = sqlite3.connect(PAPER_DB)
        con.row_factory = sqlite3.Row
        rows = con.execute(
            "SELECT * FROM paper_trades ORDER BY entry_time DESC LIMIT ?", (limit,)
        ).fetchall()
        con.close()
        return ok([dict(r) for r in rows])
    except Exception as e:
        return err(str(e))

@app.route("/api/paper/equity")
def api_paper_equity():
    if not os.path.exists(PAPER_DB):
        return ok([])
    import sqlite3
    limit = int(freq.args.get("limit", 200))
    try:
        con  = sqlite3.connect(PAPER_DB)
        con.row_factory = sqlite3.Row
        rows = con.execute(
            "SELECT * FROM paper_equity ORDER BY timestamp ASC LIMIT ?", (limit,)
        ).fetchall()
        con.close()
        return ok(list(reversed([dict(r) for r in rows])))
    except Exception as e:
        return err(str(e))

@app.route("/api/paper/stats")
def api_paper_stats():
    if not os.path.exists(PAPER_DB):
        return ok({})
    import sqlite3
    try:
        con = sqlite3.connect(PAPER_DB)
        con.row_factory = sqlite3.Row
        row = con.execute("""
            SELECT COUNT(*) total,
                   SUM(CASE WHEN pnl_inr>0 THEN 1 ELSE 0 END) wins,
                   SUM(pnl_inr) total_pnl,
                   AVG(pnl_inr) avg_pnl,
                   MAX(pnl_inr) best_trade,
                   MIN(CASE WHEN pnl_inr<0 THEN pnl_inr END) worst_trade
            FROM paper_trades WHERE status='CLOSED'
        """).fetchone()
        eq = con.execute(
            "SELECT equity FROM paper_equity ORDER BY id DESC LIMIT 1"
        ).fetchone()
        con.close()
        result = dict(row) if row else {}
        result["current_equity"] = eq["equity"] if eq else None
        return ok(result)
    except Exception as e:
        return err(str(e))


@app.route("/api/paper/position")
def api_paper_position():
    """
    Returns the currently OPEN paper position with live LTP enrichment.
    Used by the dashboard to display active paper trade status.
    """
    if not os.path.exists(PAPER_DB):
        return ok(None)
    import sqlite3
    try:
        con = sqlite3.connect(PAPER_DB)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT * FROM paper_trades WHERE status='OPEN' ORDER BY entry_time DESC LIMIT 1"
        ).fetchone()
        con.close()
        if not row:
            return ok(None)
        pos = dict(row)

        # Enrich with live LTP from Upstox (best-effort)
        try:
            expiry_iso = pos["expiry"]
            # Normalise legacy ddMMMyyyy -> YYYY-MM-DD in case old rows exist
            from datetime import datetime as _dt
            if len(expiry_iso) == 9:
                expiry_iso = _dt.strptime(expiry_iso, "%d%b%Y").strftime("%Y-%m-%d")

            strike = pos["strike"]
            ce_key = f"NFO_OPT|NIFTY|{expiry_iso}|{strike}|CE"
            pe_key = f"NFO_OPT|NIFTY|{expiry_iso}|{strike}|PE"

            from auth import auth_headers
            import requests as _req
            url = f"{UPSTOX_BASE}/market-quote/ltp"

            r1 = _req.get(url, headers=auth_headers(),
                          params={"instrument_key": ce_key}, timeout=5)
            r1.raise_for_status()
            ce_data = r1.json()["data"]
            ce_ltp = float(ce_data[list(ce_data.keys())[0]]["last_price"])

            r2 = _req.get(url, headers=auth_headers(),
                          params={"instrument_key": pe_key}, timeout=5)
            r2.raise_for_status()
            pe_data = r2.json()["data"]
            pe_ltp = float(pe_data[list(pe_data.keys())[0]]["last_price"])

            trade_type = pos["trade_type"]
            lot_val = pos["lot_size"] * pos["lots"]
            if trade_type == "BUY":
                live_pnl = ((ce_ltp - pos["ce_entry_price"]) +
                            (pe_ltp - pos["pe_entry_price"])) * lot_val
            else:
                live_pnl = ((pos["ce_entry_price"] - ce_ltp) +
                            (pos["pe_entry_price"] - pe_ltp)) * lot_val

            pos["live_ce_ltp"]  = round(ce_ltp, 2)
            pos["live_pe_ltp"]  = round(pe_ltp, 2)
            pos["live_pnl"]     = round(live_pnl, 2)
            pos["live_pnl_pct"] = round(
                live_pnl / pos["margin"] * 100, 4) if pos["margin"] else 0
        except Exception as ltp_err:
            log.debug("[PAPER] Live LTP enrichment for position failed: %s", ltp_err)
            pos["live_pnl"] = 0.0

        return ok(pos)
    except Exception as e:
        return err(str(e))


# ══════════════════════════════════════════════════════════════════════════════
# ── ST_EMA STRATEGY — Trade Sheet APIs (paper + live)  ───────────────────────
# Separate DBs per strategy so each strategy has its own trade sheet.
# ══════════════════════════════════════════════════════════════════════════════

def _query_st_db(db_path: str, table: str, query: str, params=()):
    """Generic helper to query any ST strategy DB safely."""
    import sqlite3
    if not os.path.exists(db_path):
        return []
    try:
        con = sqlite3.connect(db_path, timeout=5)
        con.row_factory = sqlite3.Row
        rows = con.execute(query, params).fetchall()
        con.close()
        return [dict(r) for r in rows]
    except Exception as e:
        log.warning("[TradeSheet] %s query error: %s", db_path, e)
        return []

def _query_st_one(db_path: str, query: str, params=()):
    import sqlite3
    if not os.path.exists(db_path):
        return {}
    try:
        con = sqlite3.connect(db_path, timeout=5)
        con.row_factory = sqlite3.Row
        row = con.execute(query, params).fetchone()
        con.close()
        return dict(row) if row else {}
    except Exception as e:
        log.warning("[TradeSheet] one query error: %s", e)
        return {}

# ── Paper ST trade sheet ─────────────────────────────────────────────────────
@app.route("/api/paper/st/trades")
def api_paper_st_trades():
    limit = int(freq.args.get("limit", 200))
    rows = _query_st_db(
        PAPER_DB_ST,
        "paper_trades_st",
        "SELECT * FROM paper_trades_st ORDER BY id DESC LIMIT ?",
        (limit,)
    )
    return ok(rows)

@app.route("/api/paper/st/equity")
def api_paper_st_equity():
    limit = int(freq.args.get("limit", 500))
    rows = _query_st_db(
        PAPER_DB_ST,
        "paper_equity_st",
        "SELECT * FROM paper_equity_st ORDER BY id ASC LIMIT ?",
        (limit,)
    )
    return ok(rows)

@app.route("/api/paper/st/stats")
def api_paper_st_stats():
    row = _query_st_one(
        PAPER_DB_ST,
        """SELECT COUNT(*) total,
                  SUM(CASE WHEN pnl_inr>0 THEN 1 ELSE 0 END) wins,
                  SUM(pnl_inr) total_pnl,
                  AVG(pnl_inr) avg_pnl,
                  MAX(pnl_inr) best_trade,
                  MIN(CASE WHEN pnl_inr<0 THEN pnl_inr END) worst_trade
           FROM paper_trades_st WHERE status='CLOSED'"""
    )
    eq = _query_st_one(
        PAPER_DB_ST,
        "SELECT equity FROM paper_equity_st ORDER BY id DESC LIMIT 1"
    )
    row["current_equity"] = eq.get("equity")
    # Count carry-forward (OPEN) positions - always visible regardless of market hours
    open_rows = _query_st_db(
        PAPER_DB_ST,
        "paper_trades_st",
        "SELECT * FROM paper_trades_st WHERE status='OPEN' ORDER BY id DESC LIMIT 10"
    )
    row["open_positions"] = len(open_rows)
    row["carry_forward"]  = len(open_rows) > 0 and not is_market_open()
    row["market_open"]    = is_market_open()
    return ok(row)

# ── Live ST trade sheet ──────────────────────────────────────────────────────
@app.route("/api/live/st/trades")
def api_live_st_trades():
    limit = int(freq.args.get("limit", 200))
    rows = _query_st_db(
        LIVE_DB_ST,
        "live_trades_st",
        "SELECT * FROM live_trades_st ORDER BY id DESC LIMIT ?",
        (limit,)
    )
    return ok(rows)

@app.route("/api/live/st/equity")
def api_live_st_equity():
    limit = int(freq.args.get("limit", 500))
    rows = _query_st_db(
        LIVE_DB_ST,
        "live_equity_st",
        "SELECT * FROM live_equity_st ORDER BY id ASC LIMIT ?",
        (limit,)
    )
    return ok(rows)

@app.route("/api/live/st/stats")
def api_live_st_stats():
    row = _query_st_one(
        LIVE_DB_ST,
        """SELECT COUNT(*) total,
                  SUM(CASE WHEN pnl_inr>0 THEN 1 ELSE 0 END) wins,
                  SUM(pnl_inr) total_pnl,
                  AVG(pnl_inr) avg_pnl,
                  MAX(pnl_inr) best_trade,
                  MIN(CASE WHEN pnl_inr<0 THEN pnl_inr END) worst_trade
           FROM live_trades_st WHERE status='CLOSED'"""
    )
    eq = _query_st_one(
        LIVE_DB_ST,
        "SELECT equity FROM live_equity_st ORDER BY id DESC LIMIT 1"
    )
    row["current_equity"] = eq.get("equity")
    return ok(row)

# ── Generic strategy trade sheet (by strategy_id + mode) ─────────────────────
@app.route("/api/tradesheet/<mode>/<strategy_id>")
def api_tradesheet(mode: str, strategy_id: str):
    """Unified endpoint: /api/tradesheet/paper/ema_straddle  or /api/tradesheet/live/st_ema"""
    if mode not in ("paper", "live"):
        return err("mode must be paper or live")
    db_path = _strategy_db(strategy_id, mode)
    table   = f"{mode}_trades_st" if strategy_id == "st_ema" else "paper_trades"
    limit   = int(freq.args.get("limit", 200))
    # For ema_straddle paper use existing PAPER_DB
    if strategy_id == "ema_straddle" and mode == "paper":
        db_path = PAPER_DB
        table   = "paper_trades"
    rows = _query_st_db(db_path, table, f"SELECT * FROM {table} ORDER BY id DESC LIMIT ?", (limit,))

    # ── Live P&L enrichment for the OPEN row (st_ema strategy only) ──────────
    # The trade row's pnl_inr is only populated on exit (status=CLOSED).
    # For an OPEN position the dashboard should show a fluctuating
    # mark-to-market P&L based on the current futures LTP, so we ask the
    # running PaperTraderST / LiveTraderST instance for live unrealized P&L
    # and merge it into the matching row here.
    #
    # After-market-hours: if the engine is not running (trader=None), we still
    # read OPEN rows from the DB and mark them as carry-forward so the UI can
    # display them correctly without showing "Error loading data".
    if strategy_id == "st_ema":
        mkt_open = is_market_open()
        try:
            live_info = None
            if mode == "paper":
                from paper_trading_st import get_running_trader
                trader = get_running_trader()
                if trader:
                    live_info = trader.get_unrealized_pnl()
            else:
                try:
                    from live_trading_st import get_running_live_trader
                    trader = get_running_live_trader()
                    if trader:
                        live_info = trader.get_unrealized_pnl()
                except ImportError:
                    pass

            if live_info:
                for r in rows:
                    if r.get("status") == "OPEN" and r.get("trade_ref") == live_info["trade_ref"]:
                        r["live_ltp"]     = live_info["live_ltp"]
                        r["live_pnl"]     = live_info["live_pnl"]
                        r["live_pnl_pct"] = live_info["live_pnl_pct"]
                        r["carry_forward"] = False
                        break
            else:
                # Engine not running (e.g. after market close / server restart)
                # Mark any OPEN rows as carry-forward so the UI shows them properly.
                for r in rows:
                    if r.get("status") == "OPEN":
                        r["carry_forward"] = True
                        r["live_ltp"]      = None
                        r["live_pnl"]      = None
                        r["live_pnl_pct"]  = None
                        r["market_open"]   = mkt_open
        except Exception as e:
            log.debug("[TradeSheet] live P&L enrichment failed: %s", e)
            # Even on exception, still mark OPEN rows as carry-forward
            for r in rows:
                if r.get("status") == "OPEN":
                    r["carry_forward"] = True
                    r["live_ltp"]      = None
                    r["live_pnl"]      = None
                    r["live_pnl_pct"]  = None
                    r["market_open"]   = mkt_open

    eq_table = f"{mode}_equity_st" if strategy_id == "st_ema" else "paper_equity"
    if strategy_id == "ema_straddle" and mode == "paper":
        eq_table = "paper_equity"
    equity = _query_st_db(db_path, eq_table, f"SELECT * FROM {eq_table} ORDER BY id ASC LIMIT 500")

    # ── Equity baseline: prepend starting-capital point so curve starts at floor ──
    # Without this, a single-trade equity table produces only 1 point (no line).
    # With it, the curve always shows: starting_capital → ... → current_equity.
    starting_cap = None
    try:
        if strategy_id == "st_ema":
            from paper_trading_st import get_running_trader
            trader = get_running_trader()
            if trader:
                starting_cap = round(trader.risk.starting_capital, 2)
        if starting_cap is None:
            from config import PAPER_STARTING_CAPITAL
            starting_cap = float(PAPER_STARTING_CAPITAL)
    except Exception:
        pass

    if equity and starting_cap is not None:
        # Only prepend if first equity point is NOT already the starting capital
        first_eq = equity[0].get("equity", 0) if equity else 0
        if abs(first_eq - starting_cap) > 1.0:
            baseline = {
                "id":        0,
                "timestamp": equity[0].get("timestamp", "")[:10] + "T09:15:00" if equity else "",
                "equity":    starting_cap,
                "daily_pnl": 0.0,
                "note":      "START",
            }
            equity = [baseline] + list(equity)

    return ok({"trades": rows, "equity": equity, "market_open": is_market_open()})


# ── Option chain ──────────────────────────────────────────────────────────────

@app.route("/api/set-expiry", methods=["POST"])
def api_set_expiry():
    """
    POST /api/set-expiry  { "expiry": "2026-04-24" }

    Switches the WebSocket option chain to a new expiry:
      a. Clears LIVE_OPTION_CHAIN
      b. Unsubscribes old instruments (handled by thread on next cycle)
      c. Fetches new instrument_keys for the new expiry
      d. Re-subscribes automatically
    """
    try:
        data   = freq.json or {}
        expiry = str(data.get("expiry", "")).strip()

        if not expiry:
            return err("expiry field required (YYYY-MM-DD)")

        try:
            datetime.strptime(expiry, "%Y-%m-%d")
        except ValueError:
            return err("expiry must be in YYYY-MM-DD format")

        # Get current spot for ATM calculation
        spot = 0.0
        try:
            from execution import get_spot_ltp
            spot = get_spot_ltp() or 0.0
        except Exception:
            pass
        if spot <= 0:
            spot = get_last_close_price()

        switch_ws_expiry(expiry, spot)

        return ok({
            "message":         f"Expiry switched to {expiry}",
            "expiry":          expiry,
            "spot_used":       round(spot, 2),
            "ws_connected":    _WS_STATE["connected"],
            "subscribed_keys": len(_WS_STATE["subscribed_keys"]),
        })

    except Exception as e:
        log.error("api_set_expiry error: %s", e, exc_info=True)
        return err(str(e), 500)


@app.route("/api/optionchain")
def api_option_chain():
    """
    v5.0 — WebSocket-backed live option chain.

    Returns LIVE_OPTION_CHAIN built from Upstox market-data-feed WebSocket.
    Falls back to REST (fetch_option_chain_for_expiry) if WS chain is empty
    or not yet connected, so the UI always has data.

    Also auto-starts the WebSocket thread on first call if not running.
    """
    try:
        # Allow forced refresh via ?refresh=1
        force_refresh = freq.args.get("refresh") == "1"
        if force_refresh:
            _EXPIRY_CACHE["expiries"] = None
            OPTION_CACHE["time"] = 0

        from auth import load_tokens, is_valid
        tokens = load_tokens()
        if not is_valid(tokens):
            return ok({
                "chains":        [],
                "spot":          0,
                "ltp_available": False,
                "spot_is_close": False,
                "market_open":   is_market_open(),
                "ws_active":     False,
                "error":         "Not authenticated — please login with Upstox first.",
            })

        # ── Step 1: Get spot price ─────────────────────────────────────────────
        spot          = 0.0
        ltp_available = False
        try:
            from execution import get_spot_ltp
            live_spot = get_spot_ltp()
            if live_spot and live_spot > 0:
                spot          = live_spot
                ltp_available = True
        except Exception as e:
            log.debug("get_spot_ltp() failed: %s", e)

        if not ltp_available:
            try:
                from execution import get_spot_ltp
                live_spot = get_spot_ltp()
                if live_spot and live_spot > 0:
                    spot = live_spot
                    ltp_available = True
            except Exception:
                pass

        # ── Step 2: Get expiry dates from API (no synthetic fallback) ─────────
        expiries = get_nifty_expiries()
        if not expiries:
            # get_nifty_expiries already logged the root cause
            return ok({
                "chains":        [],
                "spot":          round(spot, 2),
                "ltp_available": ltp_available,
                "spot_is_close": not ltp_available and spot > 0,
                "market_open":   is_market_open(),
                "ws_active":     False,
                "error":         "Could not fetch real NIFTY expiry dates from Upstox API. "
                                 "Check authentication and API connectivity.",
            })

        nearest_expiry = expiries[0] if expiries else None

        # ── Step 3: Auto-start WebSocket thread if needed ─────────────────────
        if nearest_expiry:
            ws_running = (
                _WS_STATE["thread"] is not None
                and _WS_STATE["thread"].is_alive()
            )
            if not ws_running:
                # Launch WS for nearest expiry on first GET
                start_ws_option_chain(nearest_expiry, spot)
            elif _WS_STATE["current_expiry"] is None:
                # Thread running but no expiry assigned yet
                switch_ws_expiry(nearest_expiry, spot)

        # ── Step 4: Build response from LIVE_OPTION_CHAIN ─────────────────────
        ws_snapshot = get_live_option_chain_snapshot()
        ws_active   = bool(ws_snapshot) and _WS_STATE["connected"]

        if ws_active:
            # Convert LIVE_OPTION_CHAIN to legacy {strike, ce_ltp, pe_ltp} format
            # so the frontend stays fully compatible
            ws_expiry = _WS_STATE["current_expiry"] or nearest_expiry
            chain_data = []
            for strike_str, sides in sorted(ws_snapshot.items(), key=lambda x: float(x[0])):
                chain_data.append({
                    "strike":   float(strike_str),
                    "ce_ltp":   sides.get("CE", {}).get("ltp", 0.0),
                    "pe_ltp":   sides.get("PE", {}).get("ltp", 0.0),
                    "ce_oi":    sides.get("CE", {}).get("oi", 0),
                    "pe_oi":    sides.get("PE", {}).get("oi", 0),
                    "ce_volume":sides.get("CE", {}).get("volume", 0),
                    "pe_volume":sides.get("PE", {}).get("volume", 0),
                })

            # Remaining expiries use REST (only active expiry is on WS)
            rest_chains = []
            for expiry in expiries:
                if expiry == ws_expiry:
                    rest_chains.append({"expiry": expiry, "data": chain_data})
                else:
                    rest_chain = fetch_option_chain_for_expiry(expiry, spot)
                    rest_chains.append({"expiry": expiry, "data": rest_chain})

            result = {
                "chains":        rest_chains,
                "spot":          round(spot, 2),
                "ltp_available": ltp_available,
                "spot_is_close": not ltp_available and spot > 0,
                "market_open":   is_market_open(),
                "ws_active":     True,
                "ws_expiry":     ws_expiry,
                "ws_error":      _WS_STATE.get("error"),
            }
            OPTION_CACHE["data"] = result
            OPTION_CACHE["time"] = time.time()
            return ok(result)

        # ── Step 5: WS not ready yet — use REST fallback ──────────────────────
        # fetch_option_chain_for_expiry returns [] on API failure (no synthetic data).
        # Use cache if fresh
        if not force_refresh and time.time() - OPTION_CACHE["time"] < 15 and OPTION_CACHE["data"]:
            cached = dict(OPTION_CACHE["data"])
            cached["ws_active"] = False
            cached["ws_fallback"] = True
            return ok(cached)

        final_data = []
        for expiry in expiries:
            chain_data = fetch_option_chain_for_expiry(expiry, spot)
            final_data.append({"expiry": expiry, "data": chain_data})

        result = {
            "chains":        final_data,
            "spot":          round(spot, 2),
            "ltp_available": ltp_available,
            "spot_is_close": not ltp_available and spot > 0,
            "market_open":   is_market_open(),
            "ws_active":     False,
            "ws_fallback":   True,
            "ws_error":      _WS_STATE.get("error"),
        }
        OPTION_CACHE["data"] = result
        OPTION_CACHE["time"] = time.time()
        return ok(result)

    except Exception as e:
        log.error("Option chain error: %s", e, exc_info=True)
        return ok({
            "chains": [], "spot": 0, "ltp_available": False,
            "spot_is_close": False, "market_open": is_market_open(),
            "ws_active": False, "error": str(e),
        })

# ── Backtest results ──────────────────────────────────────────────────────────
@app.route("/api/backtest/results")
def api_bt_results():
    files = sorted(glob.glob(os.path.join(OUTPUT_DIR, "backtest_*.csv")), reverse=True)
    if not files:
        return ok([])
    try:
        with open(files[0], newline="") as f:
            rows = list(csv.DictReader(f))
        return ok({"file": os.path.basename(files[0]), "trades": rows})
    except Exception as e:
        return err(str(e))

# ── Backtest strategies list (for UI selector) ────────────────────────────────
@app.route("/api/backtest/strategies")
def api_bt_strategies():
    """Return all available strategies for the backtest UI selector."""
    try:
        from backtester import get_strategy_list
        return ok(get_strategy_list())
    except Exception as e:
        return err(str(e))

# ── Backtest run ──────────────────────────────────────────────────────────────
@app.route("/api/backtest/run", methods=["POST"])
def api_bt_run():
    data        = freq.json or {}
    start_date  = str(data.get("start_date",  "")).strip()
    end_date    = str(data.get("end_date",    "")).strip()
    strategy_id = str(data.get("strategy_id", "ema_straddle")).strip()

    if not start_date or not end_date:
        return err("start_date and end_date are required (YYYY-MM-DD)")
    try:
        from datetime import datetime as _dt
        _dt.strptime(start_date, "%Y-%m-%d")
        _dt.strptime(end_date,   "%Y-%m-%d")
    except ValueError:
        return err("Dates must be in YYYY-MM-DD format")
    if start_date > end_date:
        return err("start_date must be before end_date")

    log.info("Backtest: strategy=%s  %s -> %s", strategy_id, start_date, end_date)

    try:
        from backtester import BlackScholesBacktester, STRATEGY_REGISTRY
        from config import BT_DEFAULT_SPOT_CSV, BT_DEFAULT_OPTS_CSV

        # Validate strategy
        if strategy_id not in STRATEGY_REGISTRY:
            return err(f"Unknown strategy: {strategy_id}")

        # Prefer Black-Scholes (no CSV needed); fall back to CSV backtester
        # if the user has their own data files present
        csv_available = (
            os.path.exists(BT_DEFAULT_SPOT_CSV)
            and os.path.exists(BT_DEFAULT_OPTS_CSV)
            and strategy_id == "ema_straddle"   # only EMA straddle supported in CSV mode
        )

        if csv_available:
            log.info("CSV data found — using legacy CSV backtester for ema_straddle")
            from backtester import Backtester
            bt = Backtester(
                spot_csv=BT_DEFAULT_SPOT_CSV,
                opts_csv=BT_DEFAULT_OPTS_CSV,
                start_date=start_date,
                end_date=end_date,
            )
            data_source = "CSV (historical)"
        else:
            bt = BlackScholesBacktester(
                start_date=start_date,
                end_date=end_date,
                strategy_id=strategy_id,
            )
            data_source = "GARCH(1,1) + VIX-anchored IV + SVI skew + slippage (v4.0)"

        trades = bt.run()

        out_filename = f"backtest_{strategy_id}_{start_date}_{end_date}.csv"
        out_path     = os.path.join(OUTPUT_DIR, out_filename)
        if trades:
            bt.export_csv(trades, out_path)

        if not trades:
            return ok({
                "summary": {
                    "total_trades": 0,
                    "message":      "No signals generated for this period/strategy",
                    "data_source":  data_source,
                    "strategy":     strategy_id,
                },
                "trades": [],
            })

        pnls   = [t["PnL INR"]           for t in trades]
        roms   = [t["Return on Margin%"] for t in trades]
        wins   = [p for p in pnls if p > 0]
        losses = [p for p in pnls if p <= 0]

        profit_factor = (
            round(abs(sum(wins) / sum(losses)), 2)
            if sum(losses) != 0 else None
        )
        equity, peak, max_dd = 0.0, 0.0, 0.0
        for p in pnls:
            equity += p
            if equity > peak:
                peak = equity
            dd = peak - equity
            if dd > max_dd:
                max_dd = dd

        import numpy as _np
        arr = _np.array(pnls)
        sharpe = (
            round(float(_np.mean(arr) / _np.std(arr, ddof=1) * _np.sqrt(252)), 2)
            if len(pnls) > 1 and _np.std(arr, ddof=1) != 0 else 0.0
        )

        # Monthly breakdown
        monthly: dict = {}
        for t in trades:
            ed = t.get("Entry Date") or t.get("Entry", "")
            key = (
                ed.strftime("%Y-%m") if hasattr(ed, "strftime")
                else str(ed)[:7]
            )
            m = monthly.setdefault(key, {"pnl": 0.0, "trades": 0, "wins": 0})
            m["pnl"]    += t["PnL INR"]
            m["trades"] += 1
            m["wins"]   += 1 if t["PnL INR"] > 0 else 0

        monthly_list = [
            {
                "month":    k,
                "pnl":      round(v["pnl"], 2),
                "trades":   v["trades"],
                "wins":     v["wins"],
                "win_rate": round(v["wins"] / v["trades"] * 100, 1) if v["trades"] else 0,
            }
            for k, v in sorted(monthly.items())
        ]

        reasons: dict = {}
        for t in trades:
            r = t.get("Exit Reason", "UNKNOWN")
            reasons.setdefault(r, {"trades": 0, "wins": 0, "pnl": 0.0})
            reasons[r]["trades"] += 1
            reasons[r]["wins"]   += 1 if t["PnL INR"] > 0 else 0
            reasons[r]["pnl"]    += t["PnL INR"]

        def _serial(v):
            if hasattr(v, "isoformat"):
                return v.isoformat()
            if hasattr(v, "strftime"):
                return str(v)
            return v

        serialised = [{k: _serial(v) for k, v in t.items()} for t in trades]

        # Equity curve (cumulative PnL per trade)
        equity_curve = []
        cum = 0.0
        for t in trades:
            cum += t["PnL INR"]
            entry = t.get("Entry", "")
            equity_curve.append({
                "t":   _serial(entry),
                "pnl": round(cum, 2),
            })

        strategy_name = STRATEGY_REGISTRY.get(strategy_id, {}).get("name", strategy_id)

        total_costs = sum(t.get("Transaction Cost", 0) for t in trades)

        summary = {
            "period":        f"{start_date}  to  {end_date}",
            "strategy":      strategy_id,
            "strategy_name": strategy_name,
            "data_source":   data_source,
            "total_trades":  len(trades),
            "wins":          len(wins),
            "losses":        len(losses),
            "win_rate":      round(len(wins) / len(trades) * 100, 1),
            "total_pnl":     round(sum(pnls), 2),
            "total_costs":   round(total_costs, 2),
            "avg_pnl":       round(sum(pnls) / len(pnls), 2),
            "best_trade":    round(max(pnls), 2),
            "worst_trade":   round(min(pnls), 2),
            "profit_factor": profit_factor,
            "max_drawdown":  round(-max_dd, 2),
            "sharpe":        sharpe,
            "avg_rom_pct":   round(sum(roms) / len(roms), 2),
            "exit_reasons":  {r: {**v, "pnl": round(v["pnl"], 2)} for r, v in reasons.items()},
            "monthly":       monthly_list,
            "output_file":   out_filename,
        }

        return ok({"summary": summary, "trades": serialised, "equity_curve": equity_curve})

    except Exception as e:
        log.error("Backtest run error: %s", e, exc_info=True)
        return err(f"Backtest failed: {e}", 500)


if __name__ == "__main__":
    from config import DASHBOARD_PORT
    app.run(host="0.0.0.0", port=DASHBOARD_PORT, debug=False)


# ── Debug endpoints (remove in production) ────────────────────────────────────
@app.route("/api/debug/instruments")
def api_debug_instruments():
    """Debug: shows real NIFTY expiries from Upstox v2 API and a sample option chain."""
    try:
        _EXPIRY_CACHE["expiries"] = None   # force reload
        expiries = get_nifty_expiries()
        if not expiries:
            return ok({
                "expiries":                 [],
                "chain_sample_first_expiry": [],
                "error": "No real NIFTY expiries returned from API. Check auth and connectivity.",
            })

        # Use live spot if available, otherwise 0 (chain will still centre on nearest strike)
        spot = 0.0
        try:
            from execution import get_spot_ltp
            spot = get_spot_ltp() or 0.0
        except Exception:
            pass

        chain_sample = fetch_option_chain_for_expiry(expiries[0], spot)[:5]
        return ok({
            "expiries":                 expiries,
            "spot_used":                round(spot, 2),
            "chain_sample_first_expiry": chain_sample,
        })
    except Exception as e:
        return ok({"error": str(e)})

@app.route("/api/debug/chart")
def api_debug_chart():
    """Test the chart API URL directly."""
    try:
        from auth import auth_headers, load_tokens, is_valid
        from config import INDEX_TOKEN
        from datetime import timedelta
        tokens = load_tokens()
        if not is_valid(tokens):
            return ok({"error": "Not authenticated"})
        encoded = urllib.parse.quote(INDEX_TOKEN, safe="")
        d = date.today()
        while d.weekday() >= 5:
            d -= timedelta(days=1)
        url = f"{UPSTOX_BASE}/historical-candle/{encoded}/1minute/{d.isoformat()}/{d.isoformat()}"
        resp = requests.get(url, headers=auth_headers(), timeout=10)
        raw  = resp.json() if resp.status_code == 200 else {"status_code": resp.status_code, "text": resp.text[:300]}
        candle_count = len(raw.get("data", {}).get("candles", [])) if isinstance(raw, dict) else 0
        return ok({"url": url, "status": resp.status_code, "candle_count": candle_count, "raw_sample": raw if candle_count == 0 else None})
    except Exception as e:
        return ok({"error": str(e)})