# -*- coding: utf-8 -*-
"""
RISK MANAGEMENT MODULE v4.0 — Background Margin Cache + SPAN Lot Sizing
========================================================================
Changes from v3.2:
  1. start_margin_background_refresh() — pre-fetches and keeps funds cache
     fresh every MARGIN_CACHE_TTL_SEC. Signal/execution threads read from
     cache — ZERO API calls during trade execution path.
  2. get_funds_dict() returns cached value immediately (no blocking).
  3. position_sizing_from_span() — floor-division SPAN-based lot sizing
     consistent across paper and live (75% of capital, available_margin cap).
  4. calculate_brokerage_and_charges_safe() — never throws; returns zeros on fail.

All v3.2 funds parsing, RiskState, pre_trade_check, brokerage calc: UNCHANGED.
"""

import logging
import threading
import time
import math
import requests
from datetime import date, datetime as dt, time as dtime
from dataclasses import dataclass, field

from config import (
    TOTAL_CAPITAL, CAPITAL_UTILIZATION, DEPLOYED_CAPITAL,
    MAX_LOSS_PER_TRADE, MAX_DAILY_LOSS, MAX_OPEN_POSITIONS,
    LOT_SIZE, MARGIN_PCT, MARGIN_MULTIPLIER, UPSTOX_BASE, UPSTOX_BASE_V3,
    MARGIN_CACHE_TTL_SEC,
)
from auth import auth_headers, API, TOKEN_MANAGER

log = logging.getLogger("risk")


# ─── Safe float extractor (handles v3 object-style amounts) ──────────────────
def _to_float(value, default: float = 0.0) -> float:
    if value is None:
        return default
    if isinstance(value, dict):
        return float(value.get("amount", default))
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


# ─── Risk state ───────────────────────────────────────────────────────────────
@dataclass
class RiskState:
    daily_pnl:       float = 0.0
    daily_date:      date  = field(default_factory=date.today)
    open_positions:  int   = 0
    halted:          bool  = False
    capital_used:    float = 0.0

    def reset_if_new_day(self):
        today = date.today()
        if self.daily_date != today:
            log.info("[Risk] New day — resetting daily P&L tracker")
            self.daily_pnl    = 0.0
            self.daily_date   = today
            self.halted       = False
            self.capital_used = 0.0


RISK = RiskState()


# ══════════════════════════════════════════════════════════════════════════════
# FUNDS CACHE — background refresh (never blocks execution path)
# ══════════════════════════════════════════════════════════════════════════════

_FUNDS_LOCK  = threading.Lock()
_FUNDS_CACHE: dict = {
    "data":       None,
    "updated_at": 0.0,
    "is_stale":   True,
    "error":      None,
}


def _parse_funds_response(raw: dict) -> dict:
    """
    Normalise v2 / v3 Upstox funds response to a flat dict with available_margin.

    FIX v4.1: Three-path parser to handle all known Upstox response shapes:

    PATH A — V3 API (April 2026+):
        data.available_to_trade.total                           ← available_margin
        data.available_to_trade.cash_available_to_trade.total  ← cash_margin
        data.available_to_trade.cash_available_to_trade.cash.opening_balance
        data.available_to_trade.cash_available_to_trade.margin_used.total  ← used_margin
        data.available_to_trade.cash_available_to_trade.margin_used.span_exposure
        data.available_to_trade.pledge_available_to_trade.total ← pledged_margin
    The OLD parser looked for data.equity which V3 no longer returns → returned {}
    → available_margin key was missing → api_capital() served stale/empty data.

    PATH B — V2 API with equity/commodity wrapper (legacy):
        data.equity.available_margin etc.

    PATH C — bare flat dict (fallback / unit tests).
    """
    data = raw.get("data", raw)
    if not isinstance(data, dict):
        return {"available_margin": 0.0}

    # ── PATH A: V3 structure (April 2026+) ──────────────────────────────────
    att = data.get("available_to_trade")
    if isinstance(att, dict):
        cash_att  = att.get("cash_available_to_trade", {})
        pledge    = att.get("pledge_available_to_trade", {})
        mu        = cash_att.get("margin_used", {}) if isinstance(cash_att, dict) else {}
        total_avail  = _to_float(att.get("total"))
        cash_avail   = _to_float(cash_att.get("total") if isinstance(cash_att, dict) else 0)
        used_margin  = _to_float(mu.get("total")         if isinstance(mu, dict) else 0)
        span_margin  = _to_float(mu.get("span_exposure") if isinstance(mu, dict) else 0)
        pledged      = _to_float(pledge.get("total")     if isinstance(pledge, dict) else 0)
        # opening_balance: nested under cash_available_to_trade.cash
        cash_sub     = cash_att.get("cash", {}) if isinstance(cash_att, dict) else {}
        opening_bal  = _to_float(cash_sub.get("opening_balance") if isinstance(cash_sub, dict) else 0)
        return {
            "available_margin":   total_avail,
            "used_margin":        used_margin,
            "span_margin":        span_margin,
            "exposure_margin":    0.0,
            "cash_margin":        cash_avail,
            "pledged_margin":     pledged,
            "opening_balance":    opening_bal,
            "available_to_trade": total_avail,   # alias for dashboard
        }

    # ── PATH B: V2 equity/commodity wrapper ──────────────────────────────────
    if "equity" in data or "commodity" in data:
        cash_block   = data.get("equity", data.get("commodity", {}))
        pledge_block = data.get("margin_from_pledge", {})
        if isinstance(cash_block, dict) and "available_margin" in cash_block:
            total_avail = _to_float(cash_block.get("available_margin"))
            mu_blk      = cash_block.get("margin_used", {})
            pledge_mu   = pledge_block.get("margin_used", {}) if isinstance(pledge_block, dict) else {}
            total_used  = (_to_float(mu_blk.get("total")     if isinstance(mu_blk, dict) else mu_blk) +
                           _to_float(pledge_mu.get("total")   if isinstance(pledge_mu, dict) else pledge_mu))
            span_exp    = _to_float(mu_blk.get("span_exposure") if isinstance(mu_blk, dict) else 0)
            pledged     = _to_float(
                pledge_block.get("margin_from_pledge", {}).get("total")
                if isinstance(pledge_block, dict) else 0
            )
            return {
                "available_margin": total_avail,
                "used_margin":      total_used,
                "span_margin":      span_exp,
                "exposure_margin":  0.0,
                "cash_margin":      _to_float(cash_block.get("total")),
                "pledged_margin":   pledged,
                "opening_balance":  0.0,
            }

    # ── PATH C: flat dict / any other shape ──────────────────────────────────
    if "available_to_trade" in data:
        data["available_margin"] = _to_float(data["available_to_trade"])
    elif "available_margin" not in data and "net" in data:
        data["available_margin"] = _to_float(data["net"])
    return data


def _fetch_funds_once() -> dict | None:
    """Single funds API call — returns parsed dict or None.

    FIX v4.1 (root-cause of HTTP 400 spam):
    Previously passed full URLs like
        API.raw_get("https://api.upstox.com/v3/user/get-funds-and-margin")
    but _APIWrapper._request() was a path-router, not a URL router.
    It treated full URLs as paths and APPENDED them to UPSTOX_BASE, producing
    a doubly-prefixed malformed URL → Upstox returned HTTP 400 on every call.

    FIX: use relative paths ("/v3/..." or "/v2/...") — the router handles them.
    V3 path: "/v3/user/get-funds-and-margin"  → routed to UPSTOX_BASE_V3
    V2 path: "/user/get-funds-and-margin"     → routed to UPSTOX_BASE (v2)

    The Api-Version header (3.0 / 2.0) is injected automatically by the router.
    V3 endpoint takes NO segment param (unified response).
    V2 endpoint requires segment=SEC — omitting it was the v4.0 HTTP 400 source.
    """
    def _try(path, params=None):
        try:
            resp = API.raw_get(path, params=params)
            if resp.status_code == 200:
                return _parse_funds_response(resp.json())
            if resp.status_code == 423:
                log.debug("[Funds] 423 Locked (market closed) — using stale cache")
                return None
            log.warning("[Funds] HTTP %d from %s", resp.status_code, path)
            return None
        except Exception as e:
            log.warning("[Funds] Fetch error from %s: %s", path, e)
            return None

    # V3 first (no segment param needed — unified response)
    data = _try("/v3/user/get-funds-and-margin")
    if data is None:
        # V2 fallback — segment=SEC is MANDATORY; missing it causes HTTP 400
        data = _try("/user/get-funds-and-margin", params={"segment": "SEC"})
    return data


def _background_refresh_loop():
    """Refresh funds cache every MARGIN_CACHE_TTL_SEC. Never blocks callers."""
    log.info("[Funds] Background refresh thread started (every %ds)", MARGIN_CACHE_TTL_SEC)
    while True:
        time.sleep(MARGIN_CACHE_TTL_SEC)
        if not TOKEN_MANAGER.is_valid():
            continue
        data = _fetch_funds_once()
        with _FUNDS_LOCK:
            if data is not None:
                _FUNDS_CACHE["data"]       = data
                _FUNDS_CACHE["updated_at"] = time.time()
                _FUNDS_CACHE["is_stale"]   = False
                _FUNDS_CACHE["error"]      = None
                log.debug("[Funds] Cache refreshed: avail=Rs%.0f used=Rs%.0f",
                          data.get("available_margin", 0),
                          data.get("used_margin", 0))
            else:
                _FUNDS_CACHE["is_stale"] = True


def start_margin_background_refresh():
    """
    Start background margin refresh. Call once from main() after token validation.
    Guards the initial fetch with a token validity check — avoids HTTP 400 spam
    when called in dashboard/paper mode before login has completed.
    The background loop already guards with TOKEN_MANAGER.is_valid(); this makes
    the initial synchronous fetch consistent with that same guard.
    """
    if TOKEN_MANAGER.is_valid():
        data = _fetch_funds_once()
        if data:
            with _FUNDS_LOCK:
                _FUNDS_CACHE["data"]       = data
                _FUNDS_CACHE["updated_at"] = time.time()
                _FUNDS_CACHE["is_stale"]   = False
            log.info("[Funds] Initial fetch: available_margin=Rs%.0f",
                     data.get("available_margin", 0))
        else:
            log.debug("[Funds] Initial fetch returned no data — background thread will retry")
    else:
        log.debug("[Funds] No valid token at startup — skipping initial fetch; background thread will retry after login")

    t = threading.Thread(target=_background_refresh_loop, daemon=True, name="margin-refresh")
    t.start()
    log.info("[Funds] Background margin refresh thread started")
    return t


def get_funds_dict() -> dict:
    """Return cached funds dict immediately — NO API call."""
    with _FUNDS_LOCK:
        cached = _FUNDS_CACHE.get("data")
        if cached:
            return cached

    # First call before background thread has populated — blocking fetch
    data = _fetch_funds_once()
    if data:
        with _FUNDS_LOCK:
            _FUNDS_CACHE["data"]       = data
            _FUNDS_CACHE["updated_at"] = time.time()
            _FUNDS_CACHE["is_stale"]   = False
        return data
    return {"available_margin": 0.0}


def get_available_margin() -> float:
    return get_funds_dict().get("available_margin", 0.0)


def get_used_margin() -> float:
    return get_funds_dict().get("used_margin", 0.0)


# ══════════════════════════════════════════════════════════════════════════════
# SPAN-BASED POSITION SIZING  (consistent across paper and live)
# ══════════════════════════════════════════════════════════════════════════════

def position_sizing_from_span(margin_per_lot: float) -> int:
    """
    SPAN-based lot sizing — same formula for paper and live.

    Capital base:      TOTAL_CAPITAL (₹50 lakh)
    Usable (75%):      DEPLOYED_CAPITAL
    Available ceiling: Upstox available_margin (cached — no API call)

    lots = floor(min(usable_capital, available_margin) / margin_per_lot)
    Always >= 1. Always rounds DOWN (never up).
    """
    usable    = DEPLOYED_CAPITAL
    available = get_available_margin()
    effective = min(usable, available) if available > 0 else usable

    if margin_per_lot <= 0:
        log.warning("[Sizing] margin_per_lot=%.2f invalid — defaulting to 1 lot", margin_per_lot)
        return 1

    lots = math.floor(effective / margin_per_lot)
    lots = max(1, lots)

    log.info("[Sizing] usable=Rs%.0f available=Rs%.0f margin_per_lot=Rs%.0f → %d lots",
             usable, available, margin_per_lot, lots)
    return lots


# ══════════════════════════════════════════════════════════════════════════════
# REAL MARGIN FROM UPSTOX  (unchanged from v3.2)
# ══════════════════════════════════════════════════════════════════════════════

def get_real_margin_from_upstox(
    strike:  int,
    expiry:  str,
    ce_ltp:  float,
    pe_ltp:  float,
    trade_type: str,
    ce_instrument_key: str = "",
    pe_instrument_key: str = "",
) -> float | None:
    try:
        ce_side = "BUY"  if trade_type == "BUY" else "SELL"
        pe_side = "SELL" if trade_type == "BUY" else "BUY"

        if not ce_instrument_key or not pe_instrument_key:
            log.warning("[Margin] Instrument keys not provided — skipping real margin API")
            return None

        payload = {
            "instruments": [
                {"instrument_key": ce_instrument_key, "quantity": LOT_SIZE,
                 "transaction_type": ce_side, "product": "D", "price": ce_ltp},
                {"instrument_key": pe_instrument_key, "quantity": LOT_SIZE,
                 "transaction_type": pe_side, "product": "D", "price": pe_ltp},
            ]
        }
        # FIX v4.1: use relative path so _request() router works correctly
        resp = API.raw_post("/charges/margin", json=payload)
        if resp.status_code != 200:
            log.warning("[Margin] API %d — %s", resp.status_code, resp.text[:200])
            return None

        data     = resp.json().get("data", {})
        required = float(data.get("required_margin") or data.get("total_margin") or 0)
        if required <= 0:
            return None

        log.info("[Margin] Real SPAN: Rs%.2f for %s %d %s", required, trade_type, strike, expiry)
        return required
    except Exception as e:
        log.warning("[Margin] get_real_margin_from_upstox failed: %s", e)
        return None


def calculate_margin_estimate(spot: float, ce_price: float, pe_price: float) -> float:
    m1 = MARGIN_PCT * spot * LOT_SIZE
    m2 = (ce_price + pe_price) * LOT_SIZE * MARGIN_MULTIPLIER
    return max(m1, m2)


def calculate_margin(spot: float, ce_price: float, pe_price: float) -> float:
    return calculate_margin_estimate(spot, ce_price, pe_price)


# ══════════════════════════════════════════════════════════════════════════════
# BROKERAGE & CHARGES  (unchanged from v3.2)
# ══════════════════════════════════════════════════════════════════════════════

def calculate_brokerage_and_charges(
    ce_entry: float, pe_entry: float,
    ce_exit:  float, pe_exit:  float,
    lot_size: int = LOT_SIZE,
) -> dict:
    """Real NSE/SEBI charges for one round-trip NIFTY option straddle (FY2025-26)."""
    entry_turnover = (ce_entry + pe_entry) * lot_size
    exit_turnover  = (ce_exit  + pe_exit)  * lot_size
    total_turnover = entry_turnover + exit_turnover

    brokerage    = 20.0 * 4
    stt          = 0.000625 * exit_turnover
    exchange_fee = 0.00053  * total_turnover
    sebi         = total_turnover * (10 / 10_000_000)
    stamp        = 0.00003  * entry_turnover
    gst          = 0.18 * (brokerage + exchange_fee + sebi)
    total        = brokerage + stt + exchange_fee + sebi + stamp + gst

    return {
        "brokerage":      round(brokerage,    2),
        "stt":            round(stt,          2),
        "exchange_fee":   round(exchange_fee, 2),
        "sebi":           round(sebi,         4),
        "stamp":          round(stamp,        2),
        "gst":            round(gst,          2),
        "total_charges":  round(total,        2),
        "total_turnover": round(total_turnover, 2),
    }


def calculate_brokerage_and_charges_safe(
    ce_entry: float, pe_entry: float,
    ce_exit:  float, pe_exit:  float,
    lot_size: int = LOT_SIZE,
) -> dict:
    """Safe wrapper — never raises; returns zero-charges dict on any error."""
    try:
        return calculate_brokerage_and_charges(ce_entry, pe_entry, ce_exit, pe_exit, lot_size)
    except Exception as e:
        log.warning("[Charges] Calculation failed: %s — using zero charges", e)
        return {"brokerage": 0, "stt": 0, "exchange_fee": 0, "sebi": 0,
                "stamp": 0, "gst": 0, "total_charges": 0, "total_turnover": 0}


# ══════════════════════════════════════════════════════════════════════════════
# PRE-TRADE CHECK  (unchanged logic, uses cached margin)
# ══════════════════════════════════════════════════════════════════════════════

class RiskViolation(Exception):
    pass


def pre_trade_check(
    spot:                float,
    ce_price:            float,
    pe_price:            float,
    trade_type:          str   = "SELL",
    strike:              int   = 0,
    expiry:              str   = "",
    ce_instrument_key:   str   = "",
    pe_instrument_key:   str   = "",
) -> float:
    """
    Run all risk checks. Returns required margin per lot.
    Uses CACHED available margin — no API call.
    Raises RiskViolation if any check fails.
    """
    RISK.reset_if_new_day()

    if RISK.halted:
        raise RiskViolation("HALT — daily loss limit reached. No new trades today.")

    if RISK.open_positions >= MAX_OPEN_POSITIONS:
        raise RiskViolation(f"Max open positions ({MAX_OPEN_POSITIONS}) already reached.")

    available = get_available_margin()   # from cache — no API call
    if available <= 0:
        raise RiskViolation(
            f"No margin available (₹{available:,.0f}). Please add funds."
        )

    # Margin resolution
    req_margin = None
    if ce_instrument_key and pe_instrument_key:
        req_margin = get_real_margin_from_upstox(
            strike, expiry, ce_price, pe_price, trade_type,
            ce_instrument_key=ce_instrument_key,
            pe_instrument_key=pe_instrument_key,
        )
    if req_margin is None or req_margin <= 0:
        log.warning("[Risk] Using estimated margin")
        req_margin = calculate_margin_estimate(spot, ce_price, pe_price)

    max_allowed = DEPLOYED_CAPITAL
    if RISK.capital_used + req_margin > max_allowed:
        raise RiskViolation(
            f"Capital cap: using ₹{RISK.capital_used:,.0f} + ₹{req_margin:,.0f} "
            f"> ₹{max_allowed:,.0f} (75% limit)."
        )

    if available < req_margin:
        raise RiskViolation(
            f"Margin: need ₹{req_margin:,.0f} but only ₹{available:,.0f} available."
        )

    daily_loss_limit = TOTAL_CAPITAL * MAX_DAILY_LOSS
    if RISK.daily_pnl <= -daily_loss_limit:
        RISK.halted = True
        raise RiskViolation(
            f"Daily loss limit hit: ₹{abs(RISK.daily_pnl):,.0f} >= ₹{daily_loss_limit:,.0f}."
        )

    log.info("[Risk] Pre-trade OK: margin=Rs%.0f available=Rs%.0f daily_pnl=Rs%.0f",
             req_margin, available, RISK.daily_pnl)
    return req_margin


def on_trade_entry(margin: float):
    RISK.open_positions += 1
    RISK.capital_used   += margin
    log.info("[Risk] Entry: positions=%d capital_used=Rs%.0f", RISK.open_positions, RISK.capital_used)


def on_trade_exit(pnl: float, margin: float):
    RISK.daily_pnl      += pnl
    RISK.open_positions  = max(0, RISK.open_positions - 1)
    RISK.capital_used    = max(0, RISK.capital_used - margin)
    if RISK.daily_pnl <= -(TOTAL_CAPITAL * MAX_DAILY_LOSS):
        RISK.halted = True
        log.critical("[Risk] Daily loss limit hit: Rs%.0f. HALTED.", abs(RISK.daily_pnl))
    log.info("[Risk] Exit: pnl=Rs%.2f daily=Rs%.2f positions=%d used=Rs%.0f",
             pnl, RISK.daily_pnl, RISK.open_positions, RISK.capital_used)


def get_risk_status() -> dict:
    """
    FIX v4.1: Enriched schema — dashboard_server.api_capital() needs all these keys.
    Previously returned only 5 keys; dashboard crashed with KeyError: total_capital.
    """
    used       = RISK.capital_used
    free       = max(0.0, DEPLOYED_CAPITAL - used)
    util_pct   = round(used / DEPLOYED_CAPITAL * 100, 2) if DEPLOYED_CAPITAL > 0 else 0.0
    loss_limit = round(TOTAL_CAPITAL * MAX_DAILY_LOSS, 2)
    return {
        # Core state (original keys preserved)
        "daily_pnl":        RISK.daily_pnl,
        "capital_used":     used,
        "open_positions":   RISK.open_positions,
        "halted":           RISK.halted,
        "available":        get_available_margin(),
        # Extended keys required by dashboard_server.api_capital()
        "total_capital":    TOTAL_CAPITAL,
        "deployed_capital": DEPLOYED_CAPITAL,
        "capital_free":     free,
        "utilisation_pct":  util_pct,
        "daily_loss_limit": loss_limit,
    }


def query_margin_for_trade(
    ce_instrument_key: str,
    pe_instrument_key: str,
    ce_ltp:            float,
    pe_ltp:            float,
    trade_type:        str,
    spot:              float = 0.0,
) -> dict:
    margin = get_real_margin_from_upstox(
        0, "", ce_ltp, pe_ltp, trade_type,
        ce_instrument_key=ce_instrument_key,
        pe_instrument_key=pe_instrument_key,
    )
    if margin is None:
        margin = calculate_margin_estimate(spot, ce_ltp, pe_ltp)
    return {"required_margin": margin}