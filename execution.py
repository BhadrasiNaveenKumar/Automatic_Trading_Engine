# -*- coding: utf-8 -*-
"""
EXECUTION MODULE v4.0 — Parallel Orders + Broker-Side SL
=========================================================
Changes from v3.0:
  1. PARALLEL CE+PE placement — ThreadPoolExecutor submits both legs
     simultaneously; saves 1–30 seconds vs sequential placement
  2. PARALLEL status polling — CE and PE polled concurrently
  3. poll_order_status returns (status, avg_price) — actual fill price used
     for PnL instead of pre-order LTP snapshot
  4. PARALLEL exit orders — CE and PE exit placed simultaneously
  5. BROKER-SIDE SL-M ORDERS — placed immediately after entry fill confirmation
     Both SL legs placed in parallel; formula: premium-weighted risk allocation
  6. cancel_sl_orders() — cancels pending SL-M orders on strategy exit
  7. get_ltp_pair() — CE+PE LTPs fetched in parallel (saves ~300ms)
  8. notify() — non-blocking background thread (never blocks execution path)
  9. poll interval reduced from 1000ms to 200ms

Strategy logic: UNCHANGED
SL is an ADDITIVE protection layer — strategy exits still primary
"""

import logging, time, uuid, math, threading, concurrent.futures
from datetime import datetime

from config import (
    UPSTOX_BASE, EXCHANGE, OPTION_EXCHANGE,
    LOT_SIZE, ORDER_TYPE, ORDER_PRODUCT, ORDER_VALIDITY, ORDER_TAG,
    UNDERLYING, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
    SL_PERCENT, SL_TICK_SIZE, SL_ORDER_TYPE,
    INDEX_TOKEN,
)
from auth import API
from order_book import insert_order, update_order_status, open_trade, close_trade

log = logging.getLogger("execution")

# ─── LTP cache (400ms TTL) ────────────────────────────────────────────────────
_LTP_CACHE: dict = {}
_LTP_CACHE_TTL   = 0.4

# ─── Instrument key builder ───────────────────────────────────────────────────
def nfo_instrument_key(strike: int, option_type: str, expiry_str: str) -> str:
    return f"NFO_OPT|{UNDERLYING}|{expiry_str.upper()}|{strike}|{option_type}"

def trading_symbol(strike: int, option_type: str, expiry_str: str) -> str:
    return f"{UNDERLYING}{expiry_str.upper()}{strike}{option_type}"

# ─── LTP fetch (cached) ───────────────────────────────────────────────────────
def _get_ltp_raw(instrument_key: str) -> float:
    data   = API.get("/market-quote/ltp", params={"instrument_key": instrument_key})
    quotes = data.get("data", {})
    key    = list(quotes.keys())[0]
    return float(quotes[key]["last_price"])

def get_ltp(instrument_key: str) -> float:
    now    = time.monotonic()
    cached = _LTP_CACHE.get(instrument_key)
    if cached and (now - cached[1]) < _LTP_CACHE_TTL:
        return cached[0]
    price = _get_ltp_raw(instrument_key)
    _LTP_CACHE[instrument_key] = (price, now)
    return price

def get_ltp_pair(ce_key: str, pe_key: str) -> tuple[float, float]:
    """Fetch CE and PE LTPs in PARALLEL — saves ~300ms vs sequential."""
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        fut_ce = ex.submit(get_ltp, ce_key)
        fut_pe = ex.submit(get_ltp, pe_key)
        return fut_ce.result(), fut_pe.result()

def get_spot_ltp() -> float:
    """
    Return the current NIFTY 50 spot price.

    Priority:
      1. live_trading._LATEST_LTP["v"] — already being updated every 1s by
         the REST poll fallback (or WS tick).  Zero extra API calls.
      2. REST market-quote/ltp fallback — used when the live_trading module
         is not running (e.g. pure dashboard mode before engine starts).

    Returns 0.0 on any failure — callers must handle gracefully.
    """
    # Priority 1: read from live_trading tick state (free — already polling)
    try:
        import live_trading as _lt
        ltp = _lt._LATEST_LTP.get("v", 0.0)
        if ltp and ltp > 0:
            return float(ltp)
    except Exception:
        pass

    # Priority 2: direct REST call
    try:
        data   = API.get("/market-quote/ltp", params={"instrument_key": INDEX_TOKEN})
        quotes = data.get("data", {})
        if quotes:
            key = list(quotes.keys())[0]
            return float(quotes[key]["last_price"])
    except Exception as e:
        log.debug("get_spot_ltp REST fallback failed: %s", e)

    return 0.0


# ─── Single MARKET order ──────────────────────────────────────────────────────
def place_single_order(
    instrument_key: str,
    symbol:         str,
    strike:         int,
    option_type:    str,
    transaction:    str,
    quantity:       int,
    trade_ref:      str,
    order_tag:      str = ORDER_TAG,
) -> dict:
    payload = {
        "quantity":           quantity,
        "product":            ORDER_PRODUCT,
        "validity":           ORDER_VALIDITY,
        "price":              0,
        "tag":                order_tag,
        "instrument_key":     instrument_key,
        "order_type":         ORDER_TYPE,
        "transaction_type":   transaction,
        "disclosed_quantity": 0,
        "trigger_price":      0,
        "is_amo":             False,
    }
    data     = API.post("/v3/order/place", json=payload)
    order_id = data.get("data", {}).get("order_id", str(uuid.uuid4()))
    insert_order(
        order_id=order_id, trade_ref=trade_ref,
        symbol=symbol, exchange=OPTION_EXCHANGE,
        strike=strike, option_type=option_type,
        transaction=transaction, quantity=quantity,
        order_type=ORDER_TYPE, price=0,
        status="OPEN", tag=order_tag, raw=data,
    )
    log.info("Order placed: %s %s %s ×%d | order_id=%s",
             transaction, option_type, symbol, quantity, order_id)
    return {"order_id": order_id, "symbol": symbol, "instrument_key": instrument_key, "raw": data}


# ─── SL-M order ───────────────────────────────────────────────────────────────
def place_sl_order(
    instrument_key: str,
    symbol:         str,
    strike:         int,
    option_type:    str,
    transaction:    str,       # exit direction
    quantity:       int,
    trigger_price:  float,
    trade_ref:      str,
) -> dict:
    """Place a broker-side SL-M order. trigger_price rounded to valid tick."""
    tp = _round_to_tick(trigger_price, SL_TICK_SIZE)
    payload = {
        "quantity":           quantity,
        "product":            ORDER_PRODUCT,
        "validity":           ORDER_VALIDITY,
        "price":              0,
        "tag":                f"{ORDER_TAG}_SL",
        "instrument_key":     instrument_key,
        "order_type":         "SL-M",
        "transaction_type":   transaction,
        "disclosed_quantity": 0,
        "trigger_price":      tp,
        "is_amo":             False,
    }
    data     = API.post("/v3/order/place", json=payload)
    order_id = data.get("data", {}).get("order_id", str(uuid.uuid4()))
    insert_order(
        order_id=order_id, trade_ref=trade_ref + "_SL",
        symbol=symbol, exchange=OPTION_EXCHANGE,
        strike=strike, option_type=option_type,
        transaction=transaction, quantity=quantity,
        order_type="SL-M", price=tp,
        status="OPEN", tag=f"{ORDER_TAG}_SL", raw=data,
    )
    log.info("SL-M placed: %s %s trigger=%.2f | order_id=%s",
             transaction, symbol, tp, order_id)
    return {"order_id": order_id, "trigger_price": tp, "raw": data}


def _round_to_tick(price: float, tick: float) -> float:
    return math.floor(price / tick) * tick


def cancel_order(order_id: str) -> bool:
    """Cancel a pending order (SL-M on strategy exit)."""
    try:
        API.delete("/v3/order/cancel", params={"order_id": order_id})
        log.info("[Cancel] %s cancelled", order_id)
        return True
    except Exception as e:
        log.warning("[Cancel] %s failed: %s", order_id, e)
        return False


def cancel_sl_orders(ce_sl_order: dict, pe_sl_order: dict):
    """Cancel both SL-M orders in parallel on strategy exit."""
    ids = [o.get("order_id") for o in [ce_sl_order or {}, pe_sl_order or {}] if o.get("order_id")]
    if not ids:
        return
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        list(ex.map(cancel_order, ids))


# ─── Order status poll — returns (status, avg_price) ─────────────────────────
def poll_order_status(order_id: str, max_wait: int = 30) -> tuple[str, float]:
    """
    Poll /v3/order/details at 200ms intervals (was 1000ms).
    Returns (status, average_price) — actual broker fill price.
    """
    start = time.time()
    while time.time() - start < max_wait:
        try:
            data  = API.get("/v3/order/details", params={"order_id": order_id})
            order = data.get("data") or {}
            if order:
                status    = str(order.get("status", "UNKNOWN")).upper()
                avg_price = float(order.get("average_price", 0) or 0)
                if status in ("COMPLETE", "REJECTED", "CANCELLED"):
                    update_order_status(order_id, status, avg_price)
                    return status, avg_price
        except Exception as e:
            log.warning("Poll error for %s: %s", order_id, e)
        time.sleep(0.2)   # 200ms (was 1000ms)
    update_order_status(order_id, "TIMEOUT")
    return "TIMEOUT", 0.0


# ─── SL price calculation ─────────────────────────────────────────────────────
def calculate_sl_prices(
    trade_type:       str,
    ce_entry:         float,
    pe_entry:         float,
    available_margin: float,
    quantity:         int,
) -> dict:
    """
    Premium-weighted broker-side SL per leg.

    risk_capital = available_margin × SL_PERCENT
    total_points = risk_capital / quantity

    weight_CE = ce_entry / (ce_entry + pe_entry)
    weight_PE = pe_entry / (ce_entry + pe_entry)

    CE_points = total_points × weight_CE
    PE_points = total_points × weight_PE

    BUY  (long CE,  short PE): CE_SL = entry - CE_points; PE_SL = entry + PE_points
    SELL (short CE, long PE):  CE_SL = entry + CE_points; PE_SL = entry - PE_points
    """
    risk_capital = available_margin * SL_PERCENT
    total_points = risk_capital / quantity if quantity > 0 else 0
    total_weight = ce_entry + pe_entry
    if total_weight <= 0:
        return {"ce_sl": 0.0, "pe_sl": 0.0, "risk_capital": 0.0}

    ce_pts = total_points * (ce_entry / total_weight)
    pe_pts = total_points * (pe_entry / total_weight)

    if trade_type == "BUY":
        ce_sl = ce_entry - ce_pts   # long CE: SL below entry
        pe_sl = pe_entry + pe_pts   # short PE: SL above entry
    else:
        ce_sl = ce_entry + ce_pts   # short CE: SL above entry
        pe_sl = pe_entry - pe_pts   # long PE: SL below entry

    ce_sl = max(_round_to_tick(ce_sl, SL_TICK_SIZE), SL_TICK_SIZE)
    pe_sl = max(_round_to_tick(pe_sl, SL_TICK_SIZE), SL_TICK_SIZE)

    log.info("[SL] %s | CE_entry=%.2f CE_sl=%.2f | PE_entry=%.2f PE_sl=%.2f | risk=Rs%.0f",
             trade_type, ce_entry, ce_sl, pe_entry, pe_sl, risk_capital)
    return {
        "ce_sl":        ce_sl,
        "pe_sl":        pe_sl,
        "risk_capital": risk_capital,
        "ce_pts":       ce_pts,
        "pe_pts":       pe_pts,
    }


# ─── Entry — PARALLEL legs + SL orders ───────────────────────────────────────
def enter_trade(
    trade_type:       str,
    strike:           int,
    expiry_str:       str,
    ce_ltp:           float,
    pe_ltp:           float,
    margin:           float,
    ema_signal:       str,
    lots:             int   = 1,
    available_margin: float = 0.0,
) -> dict:
    """
    v4.0 execution flow:
      1. Place CE + PE market orders simultaneously (parallel)
      2. Poll CE + PE status simultaneously (parallel)
      3. Read actual fill prices from average_price
      4. Calculate SL prices (premium-weighted)
      5. Place CE SL-M + PE SL-M simultaneously (parallel)
      6. Record to DB
      7. Notify Telegram (non-blocking background thread)
    """
    if trade_type == "BUY":
        ce_side, pe_side    = "BUY", "SELL"
        ce_sl_side, pe_sl_side = "SELL", "BUY"
    else:
        ce_side, pe_side    = "SELL", "BUY"
        ce_sl_side, pe_sl_side = "BUY", "SELL"

    quantity  = LOT_SIZE * lots
    trade_ref = f"T{datetime.now().strftime('%Y%m%d%H%M%S')}"
    ce_key    = nfo_instrument_key(strike, "CE", expiry_str)
    pe_key    = nfo_instrument_key(strike, "PE", expiry_str)
    ce_sym    = trading_symbol(strike, "CE", expiry_str)
    pe_sym    = trading_symbol(strike, "PE", expiry_str)

    # ── 1+2: Place BOTH legs simultaneously ──────────────────────────────────
    t0 = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        fut_ce = ex.submit(place_single_order, ce_key, ce_sym, strike, "CE",
                           ce_side, quantity, trade_ref)
        fut_pe = ex.submit(place_single_order, pe_key, pe_sym, strike, "PE",
                           pe_side, quantity, trade_ref)
        ce_order = fut_ce.result()
        pe_order = fut_pe.result()
    log.info("[Entry] Both legs submitted in %.0fms", (time.monotonic() - t0) * 1000)

    # ── 3+4: Poll BOTH statuses simultaneously ────────────────────────────────
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        fut_ces = ex.submit(poll_order_status, ce_order["order_id"])
        fut_pes = ex.submit(poll_order_status, pe_order["order_id"])
        ce_status, ce_fill = fut_ces.result()
        pe_status, pe_fill = fut_pes.result()

    # Use actual fill price for accurate PnL; fallback to LTP snapshot
    ce_entry_actual = ce_fill if ce_fill > 0 else ce_ltp
    pe_entry_actual = pe_fill if pe_fill > 0 else pe_ltp

    if ce_status != "COMPLETE" or pe_status != "COMPLETE":
        log.error("Entry leg(s) not completed: CE=%s PE=%s", ce_status, pe_status)
        notify(f"⚠️ Entry issue: CE={ce_status} PE={pe_status}")

    # ── 5: Calculate + place SL-M orders simultaneously ──────────────────────
    ce_sl_order = None
    pe_sl_order = None
    sl_info = {}
    if available_margin > 0:
        sl_info = calculate_sl_prices(
            trade_type, ce_entry_actual, pe_entry_actual,
            available_margin, quantity
        )
        if sl_info.get("ce_sl", 0) > 0 and sl_info.get("pe_sl", 0) > 0:
            try:
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
                    fut_cesl = ex.submit(
                        place_sl_order, ce_key, ce_sym, strike, "CE",
                        ce_sl_side, quantity, sl_info["ce_sl"], trade_ref
                    )
                    fut_pesl = ex.submit(
                        place_sl_order, pe_key, pe_sym, strike, "PE",
                        pe_sl_side, quantity, sl_info["pe_sl"], trade_ref
                    )
                    ce_sl_order = fut_cesl.result()
                    pe_sl_order = fut_pesl.result()
                log.info("[Entry] SL orders placed: CE_SL=%.2f PE_SL=%.2f",
                         sl_info["ce_sl"], sl_info["pe_sl"])
            except Exception as e:
                log.error("[Entry] SL order placement FAILED: %s", e)
                notify(f"🚨 SL ORDER FAILED: {e} — place SL manually!")

    # ── 6: Record trade ───────────────────────────────────────────────────────
    open_trade(
        trade_ref=trade_ref, trade_type=trade_type,
        entry_time=datetime.now(), expiry=expiry_str,
        strike=strike, ce_entry=ce_entry_actual, pe_entry=pe_entry_actual,
        lots=lots, lot_size=LOT_SIZE, margin=margin, ema_signal=ema_signal,
    )

    # ── 7: Notify (non-blocking) ──────────────────────────────────────────────
    notify(
        f"✅ *{trade_type} ENTRY*\n"
        f"Ref: `{trade_ref}`\n"
        f"Strike: {strike} | Expiry: {expiry_str}\n"
        f"CE: {ce_sym} @ ₹{ce_entry_actual:.2f}\n"
        f"PE: {pe_sym} @ ₹{pe_entry_actual:.2f}\n"
        f"Lots: {lots} | Margin: ₹{margin:,.0f}\n"
        f"CE SL: ₹{sl_info.get('ce_sl', 0):.2f} | PE SL: ₹{sl_info.get('pe_sl', 0):.2f}"
    )

    return {
        "trade_ref":    trade_ref,
        "trade_type":   trade_type,
        "strike":       strike,
        "expiry_str":   expiry_str,
        "ce_key":       ce_key,
        "pe_key":       pe_key,
        "ce_symbol":    ce_sym,
        "pe_symbol":    pe_sym,
        "ce_entry":     ce_entry_actual,
        "pe_entry":     pe_entry_actual,
        "margin":       margin,
        "ema_signal":   ema_signal,
        "lots":         lots,
        "ce_sl_order":  ce_sl_order,
        "pe_sl_order":  pe_sl_order,
        "sl_info":      sl_info,
    }


# ─── Exit — cancel SL orders + parallel close ─────────────────────────────────
def exit_trade_orders(open_position: dict, reason: str) -> dict:
    """
    v4.0 exit flow:
      1. Cancel pending SL-M orders (parallel)
      2. Fetch exit LTPs (parallel)
      3. Place exit market orders (parallel)
      4. Poll fill confirmation (parallel)
      5. Use actual fill price for PnL
    """
    trade_type = open_position["trade_type"]
    if trade_type == "BUY":
        ce_side, pe_side = "SELL", "BUY"
    else:
        ce_side, pe_side = "BUY", "SELL"

    trade_ref = open_position["trade_ref"]
    lots      = open_position.get("lots", 1)
    quantity  = LOT_SIZE * lots

    # ── 1: Cancel pending SL-M orders ────────────────────────────────────────
    cancel_sl_orders(
        open_position.get("ce_sl_order"),
        open_position.get("pe_sl_order"),
    )

    # ── 2: Fetch exit LTPs in parallel ───────────────────────────────────────
    ce_ltp, pe_ltp = get_ltp_pair(open_position["ce_key"], open_position["pe_key"])

    # ── 3: Place exit orders in parallel ─────────────────────────────────────
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        fut_ce = ex.submit(
            place_single_order,
            open_position["ce_key"], open_position["ce_symbol"],
            open_position["strike"], "CE", ce_side, quantity, trade_ref + "_EXIT"
        )
        fut_pe = ex.submit(
            place_single_order,
            open_position["pe_key"], open_position["pe_symbol"],
            open_position["strike"], "PE", pe_side, quantity, trade_ref + "_EXIT"
        )
        ce_order = fut_ce.result()
        pe_order = fut_pe.result()

    # ── 4: Poll fill confirmation in parallel ─────────────────────────────────
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        fut_ces = ex.submit(poll_order_status, ce_order["order_id"])
        fut_pes = ex.submit(poll_order_status, pe_order["order_id"])
        ce_status, ce_fill = fut_ces.result()
        pe_status, pe_fill = fut_pes.result()

    # ── 5: Use actual fill prices ─────────────────────────────────────────────
    ce_exit_actual = ce_fill if ce_fill > 0 else ce_ltp
    pe_exit_actual = pe_fill if pe_fill > 0 else pe_ltp

    ce_entry = open_position["ce_entry"]
    pe_entry = open_position["pe_entry"]

    if trade_type == "BUY":
        pnl_pts = (ce_exit_actual - ce_entry) - (pe_exit_actual - pe_entry)
    else:
        pnl_pts = -(ce_exit_actual - ce_entry) + (pe_exit_actual - pe_entry)

    pnl_inr = pnl_pts * LOT_SIZE * lots
    pnl_pct = (pnl_pts / (ce_entry + pe_entry) * 100) if (ce_entry + pe_entry) > 0 else 0.0
    rom_pct = (pnl_inr / open_position["margin"] * 100) if open_position.get("margin") else 0.0

    close_trade(
        trade_ref=trade_ref, exit_time=datetime.now(),
        ce_exit=ce_exit_actual, pe_exit=pe_exit_actual,
        pnl_points=pnl_pts, pnl_inr=pnl_inr,
        pnl_pct=pnl_pct, rom_pct=rom_pct, exit_reason=reason,
    )

    notify(
        f"🔴 *{trade_type} EXIT* — _{reason}_\n"
        f"Ref: `{trade_ref}`\n"
        f"CE: ₹{ce_exit_actual:.2f} | PE: ₹{pe_exit_actual:.2f}\n"
        f"PnL: ₹{pnl_inr:+.2f} ({pnl_pct:+.2f}%)"
    )

    return {
        "ce_exit":  ce_exit_actual, "pe_exit": pe_exit_actual,
        "pnl_inr":  pnl_inr, "pnl_pct": pnl_pct, "rom_pct": rom_pct,
    }


# ─── Telegram — NON-BLOCKING background thread ────────────────────────────────
def notify(msg: str):
    """Send Telegram message in a daemon thread — NEVER blocks execution path."""
    import os as _os
    token   = _os.getenv("TELEGRAM_BOT_TOKEN", "") or TELEGRAM_BOT_TOKEN
    chat_id = _os.getenv("TELEGRAM_CHAT_ID",   "") or TELEGRAM_CHAT_ID

    def _send():
        if not token or not chat_id:
            log.info("[Telegram] %s", msg.replace("\n", " | "))
            return
        try:
            import requests as _r
            _r.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": msg, "parse_mode": "Markdown"},
                timeout=5,
            )
        except Exception as e:
            log.debug("Telegram error: %s", e)

    threading.Thread(target=_send, daemon=True, name="tg-notify").start()