# -*- coding: utf-8 -*-
"""
STRATEGY MANAGER  v2.0  (Multi-Strategy)
=========================================
Central registry that:
  • Maps strategy IDs → metadata + engine class
  • MULTI-ACTIVE: any number of strategies can be active at the same time
    (v1.0 enforced ONE-ACTIVE-AT-A-TIME; that mutual-exclusion logic has been
    removed — toggling strategy A no longer deactivates strategy B).
  • Persists active state to data/strategies.json
  • Provides uniform position-size helper: 50% of assigned capital for each strategy

NOTE: function names/signatures kept identical to v1.0 so callers
(dashboard_server.py, live_trading_st.py, paper_trading_st.py) need no changes
beyond what is explicitly required for concurrent execution.
"""

import json
import logging
import os
import threading
from typing import Optional

log = logging.getLogger("strategy_manager")

BASE_DIR        = os.path.dirname(__file__)
STRATEGIES_FILE = os.path.join(BASE_DIR, "data", "strategies.json")

# ── Strategy registry ─────────────────────────────────────────────────────────
#   id            human name                 module to load
STRATEGY_REGISTRY = {
    "ema_straddle": {
        "id":          "ema_straddle",
        "name":        "EMA Straddle",
        "description": "EMA crossover straddle on NIFTY options (5-min)",
        "module":      "strategy",
        "active":      True,
    },
    "st_ema": {
        "id":          "st_ema",
        "name":        "SuperTrend + EMA",
        "description": "SuperTrend(10,3) on 5-min + 100 EMA on 15-min | NIFTY Futures",
        "module":      "strategy_st_ema",
        "active":      True,   # MULTI-STRATEGY: both run by default now
    },
}

_LOCK = threading.Lock()


def _ensure_data_dir():
    os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)


def load_strategies() -> list:
    """Load strategies list from JSON, merging with STRATEGY_REGISTRY defaults."""
    _ensure_data_dir()
    disk: dict = {}
    if os.path.exists(STRATEGIES_FILE):
        try:
            with open(STRATEGIES_FILE) as f:
                saved = json.load(f)
            disk = {s["id"]: s for s in saved if isinstance(s, dict) and "id" in s}
        except Exception:
            pass

    result = []
    for sid, meta in STRATEGY_REGISTRY.items():
        rec = dict(meta)
        if sid in disk:
            rec["active"] = disk[sid].get("active", meta["active"])
        result.append(rec)
    return result


def save_strategies(strategies: list):
    """
    Persist strategies list as-is.
    MULTI-STRATEGY: mutual exclusion removed — any number of strategies
    may be active simultaneously. No "keep only the last toggled one" logic.
    """
    _ensure_data_dir()
    with open(STRATEGIES_FILE, "w") as f:
        json.dump(strategies, f, indent=2)


def get_active_strategy() -> Optional[dict]:
    """
    Return the first currently active strategy record, or None.
    KEPT FOR BACKWARD COMPATIBILITY with any caller that still expects a
    single result. With multi-strategy mode, prefer get_active_strategies().
    """
    for s in load_strategies():
        if s.get("active"):
            return s
    return None


def get_active_strategies() -> list:
    """
    MULTI-STRATEGY: return ALL currently active strategy records.
    Use this wherever the engine needs to know everything that should
    be running concurrently.
    """
    return [s for s in load_strategies() if s.get("active")]


def set_active_strategy(strategy_id: str) -> list:
    """
    Activate the given strategy.
    MULTI-STRATEGY: other strategies are left untouched (no longer
    deactivated). To deactivate one, call toggle_strategy on it directly.
    Returns updated list.
    """
    with _LOCK:
        strategies = load_strategies()
        found = False
        for s in strategies:
            if s["id"] == strategy_id:
                s["active"] = True
                found = True
        if not found:
            raise ValueError(f"Unknown strategy id: {strategy_id}")
        save_strategies(strategies)
        log.info("[StrategyMgr] Activated strategy → %s", strategy_id)
        return strategies


def toggle_strategy(strategy_id: str) -> list:
    """
    Toggle the given strategy ON/OFF independently.
    MULTI-STRATEGY: no mutual exclusion — toggling one strategy never
    touches any other strategy's active state. Any number of strategies
    (including all of them) can be active at once.
    Returns updated list.
    """
    with _LOCK:
        strategies = load_strategies()
        for s in strategies:
            if s["id"] == strategy_id:
                s["active"] = not s.get("active", False)
                break
        save_strategies(strategies)
        active = [s["id"] for s in strategies if s.get("active")]
        log.info("[StrategyMgr] Toggle %s → active strategies now=%s", strategy_id, active)
        return strategies


def get_strategy_capital(assigned_capital: float) -> float:
    """
    Both strategies use 50% of assigned capital.
    assigned_capital = PAPER_STARTING_CAPITAL or DEPLOYED_CAPITAL.
    """
    return assigned_capital * 0.50


def get_strategy_db_path(strategy_id: str, mode: str = "paper") -> str:
    """Return the SQLite DB path for a given strategy+mode combination."""
    data_dir = os.path.join(BASE_DIR, "data")
    os.makedirs(data_dir, exist_ok=True)
    return os.path.join(data_dir, f"{mode}_trades_{strategy_id}.db")
