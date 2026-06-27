# -*- coding: utf-8 -*-
"""
ORDER BOOK MODULE — SQLite-backed persistent order book
Tables:
    orders   — every individual CE/PE order placed
    trades   — completed straddle trades (entry + exit paired)
    daily_pnl — per-day summary
"""

import sqlite3
import logging
import json
from datetime import datetime, date
from contextlib import contextmanager
from typing import Optional

from config import DB_PATH

log = logging.getLogger("orderbook")

# ─── DB init ──────────────────────────────────────────────────────────────────
SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id        TEXT UNIQUE,
    trade_ref       TEXT,           -- links CE+PE pair
    timestamp       TEXT,
    symbol          TEXT,
    exchange        TEXT,
    strike          INTEGER,
    option_type     TEXT,           -- CE / PE
    txn_type        TEXT,           -- BUY / SELL
    quantity        INTEGER,
    order_type      TEXT,
    price           REAL,
    avg_price       REAL,
    status          TEXT,           -- OPEN / COMPLETE / REJECTED / CANCELLED
    tag             TEXT,
    raw_response    TEXT
);

CREATE TABLE IF NOT EXISTS trades (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_ref       TEXT UNIQUE,
    trade_type      TEXT,           -- BUY / SELL
    entry_time      TEXT,
    exit_time       TEXT,
    expiry          TEXT,
    strike          INTEGER,
    ce_entry_price  REAL,
    pe_entry_price  REAL,
    ce_exit_price   REAL,
    pe_exit_price   REAL,
    lots            INTEGER,
    lot_size        INTEGER,
    margin          REAL,
    pnl_points      REAL,
    pnl_inr         REAL,
    pnl_pct         REAL,
    rom_pct         REAL,           -- return on margin %
    exit_reason     TEXT,
    ema_signal      TEXT,
    status          TEXT            -- OPEN / CLOSED
);

CREATE TABLE IF NOT EXISTS daily_pnl (
    trade_date  TEXT PRIMARY KEY,
    gross_pnl   REAL,
    trades      INTEGER,
    wins        INTEGER,
    losses      INTEGER,
    max_loss    REAL,
    max_gain    REAL
);
"""

@contextmanager
def _conn():
    """
    SQLite connection with WAL mode + busy_timeout.
    WAL: concurrent reads while a write is in progress (dashboard + signal thread).
    busy_timeout 5000ms: waits before raising OperationalError on lock contention.
    """
    con = sqlite3.connect(DB_PATH, timeout=5.0)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=5000")
    try:
        yield con
        con.commit()
    finally:
        con.close()

def init_db():
    with _conn() as con:
        con.executescript(SCHEMA)
    log.info("Order book DB initialised at %s", DB_PATH)

# ─── Order CRUD ───────────────────────────────────────────────────────────────
def insert_order(
    order_id:    str,
    trade_ref:   str,
    symbol:      str,
    exchange:    str,
    strike:      int,
    option_type: str,
    transaction: str,
    quantity:    int,
    order_type:  str,
    price:       float,
    status:      str,
    tag:         str,
    raw:         dict,
) -> int:
    with _conn() as con:
        cur = con.execute("""
            INSERT OR REPLACE INTO orders
            (order_id, trade_ref, timestamp, symbol, exchange, strike,
             option_type, txn_type, quantity, order_type, price,
             avg_price, status, tag, raw_response)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            order_id, trade_ref, datetime.now().isoformat(),
            symbol, exchange, strike, option_type, transaction,
            quantity, order_type, price, price, status, tag,
            json.dumps(raw),
        ))
        return cur.lastrowid

def update_order_status(order_id: str, status: str, avg_price: float = None):
    with _conn() as con:
        if avg_price is not None:
            con.execute(
                "UPDATE orders SET status=?, avg_price=? WHERE order_id=?",
                (status, avg_price, order_id)
            )
        else:
            con.execute(
                "UPDATE orders SET status=? WHERE order_id=?",
                (status, order_id)
            )

# ─── Trade CRUD ───────────────────────────────────────────────────────────────
def open_trade(
    trade_ref:  str,
    trade_type: str,
    entry_time: datetime,
    expiry:     str,
    strike:     int,
    ce_entry:   float,
    pe_entry:   float,
    lots:       int,
    lot_size:   int,
    margin:     float,
    ema_signal: str,
):
    with _conn() as con:
        con.execute("""
            INSERT OR REPLACE INTO trades
            (trade_ref, trade_type, entry_time, expiry, strike,
             ce_entry_price, pe_entry_price, lots, lot_size,
             margin, ema_signal, status)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            trade_ref, trade_type, entry_time.isoformat(), expiry,
            strike, ce_entry, pe_entry, lots, lot_size,
            margin, ema_signal, "OPEN"
        ))

def close_trade(
    trade_ref:   str,
    exit_time:   datetime,
    ce_exit:     float,
    pe_exit:     float,
    pnl_points:  float,
    pnl_inr:     float,
    pnl_pct:     float,
    rom_pct:     float,
    exit_reason: str,
):
    with _conn() as con:
        con.execute("""
            UPDATE trades SET
                exit_time=?, ce_exit_price=?, pe_exit_price=?,
                pnl_points=?, pnl_inr=?, pnl_pct=?, rom_pct=?,
                exit_reason=?, status=?
            WHERE trade_ref=?
        """, (
            exit_time.isoformat(), ce_exit, pe_exit,
            round(pnl_points, 4), round(pnl_inr, 2),
            round(pnl_pct, 4), round(rom_pct, 4),
            exit_reason, "CLOSED", trade_ref
        ))
    _update_daily_pnl(pnl_inr)

def _update_daily_pnl(pnl: float):
    today = date.today().isoformat()
    with _conn() as con:
        existing = con.execute(
            "SELECT * FROM daily_pnl WHERE trade_date=?", (today,)
        ).fetchone()
        if existing:
            gross   = existing["gross_pnl"] + pnl
            trades  = existing["trades"] + 1
            wins    = existing["wins"]   + (1 if pnl > 0 else 0)
            losses  = existing["losses"] + (1 if pnl <= 0 else 0)
            max_loss = min(existing["max_loss"] or 0, pnl)
            max_gain = max(existing["max_gain"] or 0, pnl)
            con.execute("""
                UPDATE daily_pnl SET gross_pnl=?,trades=?,wins=?,losses=?,
                max_loss=?,max_gain=? WHERE trade_date=?
            """, (gross, trades, wins, losses, max_loss, max_gain, today))
        else:
            con.execute("""
                INSERT INTO daily_pnl VALUES (?,?,?,?,?,?,?)
            """, (today, pnl, 1, 1 if pnl > 0 else 0, 1 if pnl <= 0 else 0,
                  pnl if pnl < 0 else 0, pnl if pnl > 0 else 0))

# ─── Query helpers ────────────────────────────────────────────────────────────
def get_all_orders(limit=100) -> list[dict]:
    with _conn() as con:
        rows = con.execute(
            "SELECT * FROM orders ORDER BY timestamp DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]

def get_all_trades(limit=100) -> list[dict]:
    with _conn() as con:
        rows = con.execute(
            "SELECT * FROM trades ORDER BY entry_time DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]

def get_open_trade() -> Optional[dict]:
    with _conn() as con:
        row = con.execute(
            "SELECT * FROM trades WHERE status='OPEN' ORDER BY entry_time DESC LIMIT 1"
        ).fetchone()
    return dict(row) if row else None

def get_daily_pnl(days=30) -> list[dict]:
    with _conn() as con:
        rows = con.execute(
            "SELECT * FROM daily_pnl ORDER BY trade_date DESC LIMIT ?", (days,)
        ).fetchall()
    return [dict(r) for r in rows]

def get_trade_stats() -> dict:
    with _conn() as con:
        row = con.execute("""
            SELECT
                COUNT(*) as total,
                SUM(CASE WHEN pnl_inr > 0 THEN 1 ELSE 0 END) as wins,
                SUM(CASE WHEN pnl_inr <= 0 THEN 1 ELSE 0 END) as losses,
                SUM(pnl_inr) as total_pnl,
                AVG(pnl_inr) as avg_pnl,
                MAX(pnl_inr) as best_trade,
                MIN(pnl_inr) as worst_trade,
                AVG(rom_pct) as avg_rom
            FROM trades WHERE status='CLOSED'
        """).fetchone()
    return dict(row) if row else {}
