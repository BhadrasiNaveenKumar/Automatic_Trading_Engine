# -*- coding: utf-8 -*-
"""
MAIN ENTRY POINT — Upstox EMA Strategy
Unified launcher for live trading, paper trading, backtesting, and dashboard.

Usage:
    python main.py live          — Start live trading (real orders via Upstox)
    python main.py paper         — Start paper trading (simulated, no real orders)
    python main.py backtest      — Run historical backtest
    python main.py dashboard     — Start dashboard API server only
    python main.py all           — Start live trading + dashboard server together

Options:
    --expiry    DDMMMYYYY   Override expiry string  (e.g. --expiry 26JUN2025)
    --capital   AMOUNT      Override total capital  (e.g. --capital 1000000)
    --no-telegram           Disable Telegram notifications
    --debug                 Enable DEBUG log level
    --port      PORT        Dashboard server port   (default: 8080)
    --paper-capital AMOUNT  Paper trading starting capital (default: 500000)
"""

import argparse
import logging
import os
import sys
import threading
import time
from datetime import date
from datetime import datetime, timedelta
from charts import charts_app
# ─── CLI parsing ──────────────────────────────────────────────────────────────
def parse_args():
    p = argparse.ArgumentParser(
        description="NIFTY EMA Algo — Upstox",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    p.add_argument(
        "mode",
        choices=["live", "paper", "backtest", "dashboard", "all"],
        help=(
            "live      — Real order placement via Upstox\n"
            "paper     — Simulated trading, no real orders\n"
            "backtest  — Historical backtest using CSV data\n"
            "dashboard — Start REST API dashboard server only\n"
            "all       — Live trading + dashboard server"
        ),
    )
    p.add_argument("--expiry",        default=None,   help="Expiry string e.g. 26JUN2025")
    p.add_argument("--capital",       default=None,   type=float, help="Override total capital")
    p.add_argument("--paper-capital", default=5_000_000, type=float, help="Paper trade starting capital")
    p.add_argument("--no-telegram",   action="store_true",  help="Disable Telegram alerts")
    p.add_argument("--debug",         action="store_true",  help="Debug logging")
    p.add_argument("--port",          default=8080,   type=int,   help="Dashboard port (default 8080)")
    # Backtest-specific
    p.add_argument("--bt-data",  default=None, help="Path to NIFTY spot CSV for backtest")
    p.add_argument("--bt-opts",  default=None, help="Path to options CSV for backtest")
    p.add_argument("--bt-start", default=None, help="Backtest start date YYYY-MM-DD")
    p.add_argument("--bt-end",   default=None, help="Backtest end date YYYY-MM-DD")
    p.add_argument("--bt-out",   default=None, help="Output CSV path for backtest results")
    return p.parse_args()

# ─── Logging setup ────────────────────────────────────────────────────────────
# MULTI-STRATEGY: maps each module's logger name -> the strategy it belongs to,
# so every log line is clearly tagged [ema_straddle] / [st_ema] / [system] when
# both strategies are running concurrently and writing to the same stream.
_STRATEGY_LOG_TAGS = {
    "live":            "ema_straddle",
    "paper":           "ema_straddle",
    "orderbook":       "ema_straddle",
    "strategy":        "ema_straddle",
    "execution":       "ema_straddle",
    "live_st_ema":     "st_ema",
    "paper_st_ema":    "st_ema",
    "strategy_st_ema": "st_ema",
}


class _StrategyTagFilter(logging.Filter):
    """Injects record.strategy = '[ema_straddle]' / '[st_ema]' / '[system]'
    based on the logger name, so the format string below can render it.
    Falls back to '[system]' for loggers not tied to a specific strategy
    (main, dashboard, risk, auth, candle_engine, etc.) — unchanged for those.
    """
    def filter(self, record):
        tag = _STRATEGY_LOG_TAGS.get(record.name, "system")
        record.strategy = f"[{tag}]"
        return True


def setup_logging(debug: bool, mode: str):
    import sys
    # FIX: Force UTF-8 on Windows — default is CP1252 which crashes on
    # Unicode arrows/emoji in log messages (UnicodeEncodeError: charmap codec).
    # This must run BEFORE any log handlers are created.
    try:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        if hasattr(sys.stderr, "reconfigure"):
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass  # Python < 3.7 or non-reconfigurable stream
    # Also set PYTHONIOENCODING env var as belt-and-suspenders for subprocesses
    import os as _os
    _os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    from config import LOG_DIR
    os.makedirs(LOG_DIR, exist_ok=True)
    level = logging.DEBUG if debug else logging.INFO
    log_file = os.path.join(LOG_DIR, f"{mode}_{date.today()}.log")
    stream_handler = logging.StreamHandler(sys.stdout)
    file_handler   = logging.FileHandler(log_file)
    # MULTI-STRATEGY: every line now carries a [strategy] tag so a single
    # merged log stream/file clearly shows which strategy each line is from.
    strategy_filter = _StrategyTagFilter()
    stream_handler.addFilter(strategy_filter)
    file_handler.addFilter(strategy_filter)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(strategy)-15s | %(name)-14s | %(levelname)-8s | %(message)s",
        handlers=[stream_handler, file_handler],
    )
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    return logging.getLogger("main")

# ─── Mode runners ─────────────────────────────────────────────────────────────
def run_live(args, log):
    """Start real live trading loop."""
    if args.expiry:
        os.environ["EXPIRY_STR"] = args.expiry
    if args.no_telegram:
        os.environ["TELEGRAM_BOT_TOKEN"] = ""
    if args.capital:
        # patch config at runtime
        import config
        config.TOTAL_CAPITAL      = args.capital
        config.DEPLOYED_CAPITAL   = args.capital * config.CAPITAL_UTILIZATION

    log.info("-" * 65)
    log.info("  MODE: LIVE TRADING")
    

    def get_next_expiry():
        """
        For the startup log only.
        Fetch nearest monthly NIFTY expiry via Upstox API (weekly=False filter).
        Falls back to '(set EXPIRY_STR)' if the API is unreachable at log time.
        """
        try:
            import requests
            from auth import auth_headers
            from config import UPSTOX_BASE
            today = datetime.today().date()
            resp = requests.get(
                f"{UPSTOX_BASE}/option/contract",
                headers=auth_headers(),
                params={"instrument_key": "NSE_INDEX|Nifty 50"},
                timeout=8,
            )
            resp.raise_for_status()
            contracts = resp.json().get("data", [])
            monthly_dates = sorted(set(
                datetime.strptime(c["expiry"], "%Y-%m-%d").date()
                for c in contracts
                if not c.get("weekly", True)
                and c.get("name", "").upper() == "NIFTY"
            ))
            upcoming = [d for d in monthly_dates if d >= today]
            if upcoming:
                chosen = upcoming[0]
                if chosen == today and datetime.today().hour >= 15 and len(upcoming) > 1:
                    chosen = upcoming[1]
                return chosen.strftime("%d%b%Y").upper()
        except Exception:
            pass
        return "(set EXPIRY_STR env var)"

    log.info("  Expiry : %s", os.environ.get("EXPIRY_STR") or get_next_expiry())

    log.info("-" * 65)

    import live_trading
    live_trading.main()


def run_paper(args, log):
    """Start paper trading simulation."""
    if args.expiry:
        os.environ["EXPIRY_STR"] = args.expiry
    if args.no_telegram:
        os.environ["TELEGRAM_BOT_TOKEN"] = ""

    log.info("-" * 65)
    log.info("  MODE: PAPER TRADING  (no real orders)")
    log.info("  Capital : ₹{:,.0f}".format(args.paper_capital))
    log.info("  Expiry  : %s", os.environ.get("EXPIRY_STR", "27MAR2025"))
    log.info("-" * 65)

    from paper_trading import PaperTrader
    trader = PaperTrader(starting_capital=args.paper_capital)
    trader.run()


def run_backtest(args, log):
    """Run historical backtest."""
    if not args.bt_data or not args.bt_opts:
        log.error("Backtest requires --bt-data and --bt-opts CSV paths")
        sys.exit(1)

    log.info("-" * 65)
    log.info("  MODE: BACKTEST")
    log.info("  Spot CSV : %s", args.bt_data)
    log.info("  Opts CSV : %s", args.bt_opts)
    log.info("  Range    : %s → %s", args.bt_start or "ALL", args.bt_end or "ALL")
    log.info("-" * 65)

    from backtester import Backtester
    bt = Backtester(
        spot_csv=args.bt_data,
        opts_csv=args.bt_opts,
        start_date=args.bt_start,
        end_date=args.bt_end,
    )
    results = bt.run()
    bt.print_summary(results)
    if args.bt_out:
        bt.export_csv(results, args.bt_out)
        log.info("Results saved → %s", args.bt_out)


def run_dashboard(args, log):
    """
    Start the dashboard REST API + WebSocket tick feed.

    STARTUP ORDER (v3.2 fix):
      1. Flask starts immediately  -> dashboard opens in browser right away,
                                      AND /callback route is live to receive
                                      the Upstox OAuth redirect.
      2. automated_login() runs in a background thread with a generous timeout
         (no crash if ChromeDriver download takes a long time on first run).
      3. Once token is stored, post-auth setup runs:
         CandleEngine warmup, WS tick thread, proactive refresh, etc.

    Bugs fixed vs v3.1:
      BUG A - Flask never started because get_valid_token() blocked for 120 s
              then crashed before app.run() was ever reached.
      BUG B - 120 s timeout was consumed entirely by ChromeDriver download on
              first run, leaving zero time for the actual Selenium login steps.
    """
    log.info("-" * 65)
    log.info("  MODE: DASHBOARD SERVER  (port %d)", args.port)
    log.info("-" * 65)

    import dashboard_server
    dashboard_server.app.register_blueprint(charts_app)

    from auth import (schedule_daily_relogin, start_proactive_token_refresh,
                      TOKEN_MANAGER, automated_login)
    from risk_management import start_margin_background_refresh

    # ── Background thread: auth + all post-auth initialisation ───────────────
    # Runs AFTER Flask starts so the dashboard is immediately reachable and
    # /callback is live to receive the OAuth redirect from Upstox.
    def _auth_and_init():
        # Step 1 — get a valid token (automated Selenium login if none on disk)
        if not TOKEN_MANAGER.is_valid():
            log.info("[Dashboard] No valid token — running automated login ...")
            try:
                # 300 s gives plenty of time even if ChromeDriver must download
                automated_login(timeout=300)
                log.info("[Dashboard] Automated login OK")
            except Exception as e:
                log.error("[Dashboard] Automated login FAILED: %s", e)
                log.error(
                    "[Dashboard] Check that UPSTOX_MOBILE / UPSTOX_PIN / "
                    "UPSTOX_TOTP_SECRET are set, and that "
                    "http://localhost:%d/callback is registered as the "
                    "redirect URI in your Upstox Developer Console.", args.port
                )
                # Dashboard stays up so the user can see the error and retry
                return

        if not TOKEN_MANAGER.is_valid():
            log.error("[Dashboard] No valid token after login attempt — aborting init")
            return

        # Step 2 — schedule daily re-login and proactive token refresh
        schedule_daily_relogin(hour=8, minute=50)
        start_proactive_token_refresh()
        start_margin_background_refresh()

        # Step 3 — warmup CandleEngine
        # Seeds EMA close buffer and reconstructs in-progress candle state from
        # REST 1-min bars. Works correctly at any time of day.
        from candle_engine import CANDLE_ENGINE
        n = CANDLE_ENGINE.start_warmup()
        log.info("CandleEngine warmup complete: %d 5-min closes loaded", n)
        CANDLE_ENGINE.start()

        # Step 4 — start WS tick thread
        # Uses official upstox_client.MarketDataStreamerV3 SDK — handles auth,
        # reconnection, and ping/pong internally. No raw sockets.
        import live_trading as _lt
        _lt.ENGINE_STATE["running"] = True
        ws_thread = threading.Thread(
            target=_lt._ws_tick_thread, daemon=True, name="ws-tick-dashboard"
        )
        ws_thread.start()
        log.info("[Dashboard] WS tick thread started (SDK - MarketDataStreamerV3)")

        # Step 5 — lightweight WS watchdog
        # Only restarts the thread if it dies unexpectedly; SDK handles its own
        # reconnection internally so this rarely fires.
        def _ws_watchdog():
            while _lt.ENGINE_STATE.get("running", True):
                time.sleep(60)
                if not ws_thread.is_alive():
                    log.warning("[Dashboard] WS thread died — re-warmup + restart")
                    CANDLE_ENGINE.re_warmup()
                    _lt.ENGINE_STATE["running"] = True
                    threading.Thread(
                        target=_lt._ws_tick_thread, daemon=True,
                        name="ws-tick-dashboard"
                    ).start()
                    log.info("[Dashboard] WS thread restarted")

        threading.Thread(target=_ws_watchdog, daemon=True,
                         name="ws-watchdog").start()
        log.info("[Dashboard] Full initialisation complete — algo is live")

    threading.Thread(target=_auth_and_init, daemon=True,
                     name="auth-and-init").start()

    # ── Open browser 2 s after Flask binds the port ───────────────────────────
    import webbrowser
    threading.Timer(2, lambda: webbrowser.open(
        f"http://localhost:{args.port}"
    )).start()

    log.info("[Dashboard] Flask starting on port %d ...", args.port)

    # threaded=True: each Flask request gets its own thread — prevents slow
    # Upstox API calls from freezing the dashboard UI.
    dashboard_server.app.run(
        host="0.0.0.0", port=args.port, debug=False, threaded=True
    )


def run_all(args, log):
    """Start live trading + dashboard server concurrently."""
    if args.expiry:
        os.environ["EXPIRY_STR"] = args.expiry
    if args.no_telegram:
        os.environ["TELEGRAM_BOT_TOKEN"] = ""

    log.info("-" * 65)
    log.info("  MODE: ALL  (live trading + dashboard)")
    log.info("  Dashboard → http://localhost:%d", args.port)
    log.info("-" * 65)

    # Dashboard in background thread
    def _dash():
        import dashboard_server
        dashboard_server.app.register_blueprint(charts_app)
        # threaded=True: each request gets its own thread — prevents slow Upstox
        # API calls from freezing the dashboard and chart UI for other requests.
        dashboard_server.app.run(host="0.0.0.0", port=args.port, debug=False,
                                  use_reloader=False, threaded=True)

    t = threading.Thread(target=_dash, daemon=True)
    t.start()
    time.sleep(1.0)
    log.info("Dashboard running on port %d", args.port)

    # Live trading in main thread
    import live_trading
    live_trading.main()

# ─── Pre-flight checks ────────────────────────────────────────────────────────
def preflight_check(mode: str, log) -> bool:
    """Warn about missing config for the selected mode."""
    import config
    ok = True

    if mode in ("live", "all"):
        if config.API_KEY == "YOUR_API_KEY":
            log.error("UPSTOX_API_KEY not set. Export it or edit config.py")
            ok = False
        if config.API_SECRET == "YOUR_API_SECRET":
            log.error("UPSTOX_API_SECRET not set.")
            ok = False

    if mode in ("paper",):
        # Paper mode uses live Upstox quotes but no real orders
        if config.API_KEY == "YOUR_API_KEY":
            log.warning(
                "UPSTOX_API_KEY not set — paper mode will use SIMULATED prices."
            )

    if mode == "backtest":
        pass  # validated later with bt-data / bt-opts

    return ok

# ─── Entry ────────────────────────────────────────────────────────────────────
def main():
    args = parse_args()
    log  = setup_logging(args.debug, args.mode)

    log.info("==============================================================")
    log.info("         NIFTY EMA ALGO — Upstox  v3.0                        ")
    log.info("==============================================================")

    if not preflight_check(args.mode, log) and args.mode in ("live", "all"):
        log.error("Pre-flight failed. Aborting.")
        sys.exit(1)

    dispatch = {
        "live":      run_live,
        "paper":     run_paper,
        "backtest":  run_backtest,
        "dashboard": run_dashboard,
        "all":       run_all,
    }
    try:
        dispatch[args.mode](args, log)
    except KeyboardInterrupt:
        log.info("Interrupted — shutting down cleanly.")
    except Exception as exc:
        log.exception("Fatal error in mode=%s: %s", args.mode, exc)
        sys.exit(1)






if __name__ == "__main__":
    main()