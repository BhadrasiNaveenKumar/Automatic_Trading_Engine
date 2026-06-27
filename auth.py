# -*- coding: utf-8 -*-
"""
AUTH MODULE v3.1 — Automated TOTP Login (pyotp + Selenium headless)
====================================================================
FIX LOG v3.1:
  1. [CRITICAL] automated_login() redirect capture fix:
       REDIRECT_URI points to localhost:8080/callback (owned by dashboard_server).
       The private Flask on port 5001 never received the code because Selenium
       redirected to :8080, not :5001.
       FIX: Selenium polls driver.current_url for the 8080/callback URL and
       extracts ?code= directly from there. Port-5001 Flask is kept as a
       secondary fallback only.

  2. [CRITICAL] Selenium element selectors hardened:
       - Mobile field:  By.ID "mobileNum"       (confirmed from Upstox community)
       - Get OTP btn:   By.ID "getOtp"           (was XPath text search — fragile)
       - TOTP field:    By.ID "otpNum"           (was XPath with OR conditions — fragile)
       - Continue btn:  By.CSS "button[type=submit]" with fallback XPath
       - PIN field:     By.ID "pinCode"          (was XPath with OR conditions)
       - Login btn:     By.CSS "button[type=submit]" with text fallback

  3. [IMPORTANT] Added implicit_wait + explicit sleeps after each step:
       Upstox login page is React-rendered — elements are injected dynamically.
       Removed --app= Chrome option (it doesn't load the auth URL correctly).

  4. [IMPORTANT] exchange_code() redirect_uri now uses REDIRECT_URI consistently,
       so the server-side token exchange always matches what Upstox expects.

  5. [MINOR] Selenium URL polling now correctly watches for both :8080/callback
       AND :5001/callback to handle both dashboard and standalone auth modes.
"""

import os
import json
import time
import threading
import logging
import requests
from datetime import datetime, date, timezone, timedelta

import pyotp
from flask import Flask, request as freq

from config import API_KEY, API_SECRET, REDIRECT_URI, TOKEN_FILE, UPSTOX_BASE, UPSTOX_BASE_V3

log = logging.getLogger("auth")

# ─── FIX: Windows CP1252 Unicode fix ─────────────────────────────────────────
def _fix_windows_console_encoding():
    import sys
    try:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        if hasattr(sys.stderr, "reconfigure"):
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    root = logging.getLogger()
    for h in root.handlers:
        if isinstance(h, logging.StreamHandler) and hasattr(h.stream, "reconfigure"):
            try:
                h.stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass

_fix_windows_console_encoding()

# ─── Credential helpers ───────────────────────────────────────────────────────
def _get_config_val(attr: str, default: str = "") -> str:
    val = os.getenv(attr.upper(), "")
    if val:
        return val
    try:
        import config as _cfg
        return str(getattr(_cfg, attr, default) or default)
    except Exception:
        return default

UPSTOX_MOBILE      = _get_config_val("UPSTOX_MOBILE",      "")
UPSTOX_PIN         = _get_config_val("UPSTOX_PIN",          "")
UPSTOX_TOTP_SECRET = _get_config_val("UPSTOX_TOTP_SECRET",  "")

# ── Automated-login private callback port ─────────────────────────────────────
# FIX v3.1: The PRIMARY redirect is REDIRECT_URI (:8080/callback), handled by
# dashboard_server. Selenium polls driver.current_url for the :8080 redirect.
# The port-5001 Flask is a SECONDARY fallback for standalone (no-dashboard) use.
_CALLBACK_PORT: int = int(os.getenv("AUTH_CALLBACK_PORT", 5001))


# ══════════════════════════════════════════════════════════════════════════════
# 1. CENTRAL TOKEN MANAGER
# ══════════════════════════════════════════════════════════════════════════════

class _TokenManager:
    def __init__(self):
        self._lock                = threading.RLock()
        self._access_token        = None
        self._expires_at          = 0.0
        self._refresh_in_progress = False
        self._fail_callbacks      = []
        self._refresh_callbacks   = []
        self._login_event         = threading.Event()
        self._loaded              = False
        self._load_from_disk()

    def _load_from_disk(self):
        if not os.path.exists(TOKEN_FILE):
            return
        try:
            with open(TOKEN_FILE) as f:
                data = json.load(f)
            token = data.get("access_token")
            exp   = float(data.get("expires_at", 0))
            if token and time.time() < exp:
                self._access_token = token
                self._expires_at   = exp
                self._loaded       = True
                log.info("[TokenManager] Loaded valid token from disk (expires %s)",
                         datetime.fromtimestamp(exp).strftime("%H:%M:%S"))
        except Exception as e:
            log.warning("[TokenManager] Could not load token file: %s", e)

    def _save_to_disk(self, token: str, expires_at: float):
        os.makedirs(os.path.dirname(TOKEN_FILE), exist_ok=True)
        try:
            with open(TOKEN_FILE, "w") as f:
                json.dump({"access_token": token, "expires_at": expires_at}, f, indent=2)
        except Exception as e:
            log.warning("[TokenManager] Could not save token to disk: %s", e)

    def is_valid(self) -> bool:
        with self._lock:
            return bool(self._access_token) and time.time() < self._expires_at - 60

    def get_token(self) -> str | None:
        with self._lock:
            if self.is_valid():
                return self._access_token
            return None

    def get_token_blocking(self, timeout: int = 120) -> str:
        if self.is_valid():
            return self._access_token
        log.warning("[TokenManager] Token invalid — waiting for re-login (timeout=%ds)", timeout)
        self._login_event.clear()
        ok = self._login_event.wait(timeout=timeout)
        with self._lock:
            if ok and self._access_token:
                return self._access_token
        raise RuntimeError("[TokenManager] Login timed out — no valid token available")

    def store_token(self, access_token: str, expires_at: float):
        with self._lock:
            self._access_token = access_token
            self._expires_at   = expires_at
            self._save_to_disk(access_token, expires_at)
            log.info("[TokenManager] OK Token stored. Expires %s",
                     datetime.fromtimestamp(expires_at).strftime("%H:%M:%S"))
        self._login_event.set()
        for cb in self._refresh_callbacks:
            try:
                cb(access_token)
            except Exception as e:
                log.debug("[TokenManager] refresh_callback error: %s", e)

    def clear(self):
        with self._lock:
            self._access_token = None
            self._expires_at   = 0.0
        if os.path.exists(TOKEN_FILE):
            try:
                os.remove(TOKEN_FILE)
            except Exception:
                pass
        self._login_event.clear()
        log.info("[TokenManager] Token cleared")

    def on_fail(self, callback):
        self._fail_callbacks.append(callback)

    def on_refresh(self, callback):
        self._refresh_callbacks.append(callback)

    def trigger_fail(self, reason: str):
        log.critical("[TokenManager] [ALERT] AUTH FAILURE: %s", reason)
        for cb in self._fail_callbacks:
            try:
                cb(reason)
            except Exception as e:
                log.error("[TokenManager] fail_callback error: %s", e)

    def seconds_until_expiry(self) -> float:
        with self._lock:
            return max(0.0, self._expires_at - time.time())

    def auth_headers(self) -> dict:
        token = self.get_token()
        if not token:
            raise RuntimeError("[TokenManager] No valid token — cannot build auth headers")
        return {"Authorization": f"Bearer {token}", "Accept": "application/json"}


TOKEN_MANAGER = _TokenManager()


# ══════════════════════════════════════════════════════════════════════════════
# 2. API WRAPPER
# ══════════════════════════════════════════════════════════════════════════════

class _APIWrapper:
    """
    Production API wrapper — v4.0 upgrades:
      1. requests.Session: persistent TCP/TLS connection pool (saves 20-50ms per call)
      2. Session auth header updated on every token refresh (thread-safe)
    """
    def __init__(self):
        self._refresh_lock = threading.Lock()
        # Persistent connection pool — eliminates TLS handshake on every call
        self._session = requests.Session()
        self._session.headers.update({"Accept": "application/json"})
        # Keep session auth header in sync with token refreshes
        TOKEN_MANAGER.on_refresh(self._update_session_auth)

    def _update_session_auth(self, token: str):
        """Called by TokenManager whenever a new token is stored."""
        self._session.headers.update({"Authorization": f"Bearer {token}"})
        log.debug("[APIWrapper] Session auth header updated after token refresh")

    def _request(self, method: str, path: str, *, retrying: bool = False, **kwargs) -> requests.Response:
        # BUG FIX v4.1: `path` can be either a full URL or a relative path.
        # risk_management._fetch_funds_once() (and margin calls) pass full URLs like
        # "https://api.upstox.com/v3/user/get-funds-and-margin".
        # Previously the code appended these to UPSTOX_BASE, producing a malformed URL
        # that Upstox rejected with HTTP 400 on every single call.
        # Resolution: if `path` is already a full URL, use it as-is.
        if path.startswith("https://") or path.startswith("http://"):
            url = path
        elif path.startswith("/v3/"):
            url = f"{UPSTOX_BASE_V3}{path[3:]}"
        else:
            url = f"{UPSTOX_BASE}{path}"
        try:
            extra_headers = TOKEN_MANAGER.auth_headers()
        except RuntimeError as e:
            TOKEN_MANAGER.trigger_fail(str(e))
            raise

        # BUG FIX v4.1: Upstox V3 endpoints require "Api-Version: 3.0" header.
        # V2 endpoints require "Api-Version: 2.0". Missing this header causes HTTP 400.
        if "/v3/" in url:
            extra_headers["Api-Version"] = "3.0"
        else:
            extra_headers["Api-Version"] = "2.0"

        kwargs.setdefault("timeout", 10)
        # Merge per-call auth headers with session defaults
        existing = kwargs.pop("headers", {})
        kwargs["headers"] = {**extra_headers, **existing}

        resp = self._session.request(method, url, **kwargs)

        if resp.status_code == 401 and not retrying:
            log.warning("[APIWrapper] 401 received — attempting token refresh")
            refreshed = self._try_silent_refresh()
            if refreshed:
                return self._request(method, path, retrying=True, **kwargs)
            else:
                msg = f"401 on {path} and token refresh failed"
                TOKEN_MANAGER.trigger_fail(msg)
                raise RuntimeError(msg)

        return resp

    def _try_silent_refresh(self) -> bool:
        with self._refresh_lock:
            if TOKEN_MANAGER.is_valid():
                return True
            log.warning("[APIWrapper] Token expired — reloading from disk…")
            TOKEN_MANAGER._load_from_disk()
            if TOKEN_MANAGER.is_valid():
                log.info("[APIWrapper] Disk reload succeeded OK")
                self._update_session_auth(TOKEN_MANAGER.get_token())
                return True
            log.warning("[APIWrapper] Disk reload failed — trying automated re-login…")
            try:
                automated_login(timeout=90)
                if TOKEN_MANAGER.is_valid():
                    log.info("[APIWrapper] Automated re-login succeeded OK")
                    return True
            except Exception as e:
                log.error("[APIWrapper] Automated re-login failed: %s", e)
            log.error("[APIWrapper] Token refresh FAILED")
            return False

    def get(self, path: str, **kwargs) -> dict:
        resp = self._request("GET", path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    def post(self, path: str, **kwargs) -> dict:
        resp = self._request("POST", path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    def raw_get(self, path: str, **kwargs) -> requests.Response:
        return self._request("GET", path, **kwargs)

    def raw_post(self, path: str, **kwargs) -> requests.Response:
        return self._request("POST", path, **kwargs)

    def delete(self, path: str, **kwargs) -> requests.Response:
        return self._request("DELETE", path, **kwargs)


API = _APIWrapper()


# ══════════════════════════════════════════════════════════════════════════════
# PROACTIVE TOKEN REFRESH  (NEW v4.0)
# Refreshes token TOKEN_REFRESH_BEFORE_MIN minutes BEFORE expiry.
# Prevents 401 during live trading — no more 60-90s Selenium mid-trade.
# ══════════════════════════════════════════════════════════════════════════════

def _proactive_refresh_loop():
    """Background thread: triggers re-login before token expires."""
    try:
        from config import TOKEN_REFRESH_BEFORE_MIN
    except Exception:
        TOKEN_REFRESH_BEFORE_MIN = 15

    log.info("[ProactiveRefresh] Started — refreshes at -%dmin before expiry",
             TOKEN_REFRESH_BEFORE_MIN)
    while True:
        time.sleep(60)
        try:
            secs_left = TOKEN_MANAGER.seconds_until_expiry()
            if 0 < secs_left <= TOKEN_REFRESH_BEFORE_MIN * 60:
                log.info("[ProactiveRefresh] Token expires in %.0fs — refreshing NOW", secs_left)
                try:
                    automated_login(timeout=120)
                    log.info("[ProactiveRefresh] OK — new expiry ~%s",
                             datetime.fromtimestamp(TOKEN_MANAGER._expires_at).strftime("%H:%M"))
                    _notify_telegram_bg(
                        f"🔑 Token proactively refreshed\n"
                        f"New expiry: ~{datetime.fromtimestamp(TOKEN_MANAGER._expires_at).strftime('%H:%M')}"
                    )
                except Exception as e:
                    log.error("[ProactiveRefresh] FAILED: %s", e)
                    TOKEN_MANAGER.trigger_fail(f"Proactive refresh failed: {e}")
        except Exception as e:
            log.debug("[ProactiveRefresh] check error: %s", e)


def start_proactive_token_refresh():
    """Start proactive token refresh thread. Call once from main()."""
    t = threading.Thread(target=_proactive_refresh_loop, daemon=True,
                         name="proactive-token-refresh")
    t.start()
    log.info("[ProactiveRefresh] Thread started")
    return t


# ══════════════════════════════════════════════════════════════════════════════
# INTERNET vs AUTH DIAGNOSIS  (NEW v4.0)
# ══════════════════════════════════════════════════════════════════════════════

def check_internet(host: str = "8.8.8.8", port: int = 53, timeout: float = 3.0) -> bool:
    """TCP probe to Google DNS — if this fails, it's definitely internet."""
    import socket as _sock
    try:
        _sock.setdefaulttimeout(timeout)
        with _sock.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def diagnose_connection_error(error_str: str) -> str:
    """Classify a connection failure: internet vs auth vs API vs DNS."""
    if "410" in error_str:
        return "AUTH: Stale WS token (HTTP 410) — token expired, NOT internet"
    if "401" in error_str:
        return "AUTH: Unauthorized (HTTP 401) — token invalid, NOT internet"
    if "423" in error_str:
        return "API: Market closed (HTTP 423 Locked) — NOT internet"
    if "429" in error_str:
        return "API: Rate limited (HTTP 429) — NOT internet"
    # DNS failure: getaddrinfo/11001 = Windows, -2/-3 = Linux name resolution error.
    # This is distinct from full internet loss — DNS can fail even when internet is up
    # (e.g. wrong hostname like api-v3.upstox.com which is NXDOMAIN).
    if "getaddrinfo" in error_str or "11001" in error_str or "Name or service not known" in error_str:
        return "DNS: Hostname not resolved — wrong host or DNS unreachable"
    if not check_internet():
        return "NETWORK: Internet unreachable — check ISP/WiFi/router"
    return "API: Upstox server issue — internet OK but API call failed"


# ══════════════════════════════════════════════════════════════════════════════
# NON-BLOCKING TELEGRAM HELPER  (NEW v4.0)
# ══════════════════════════════════════════════════════════════════════════════

def _notify_telegram_bg(msg: str):
    """Send Telegram message in a daemon thread — never blocks caller."""
    def _send():
        try:
            from config import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
            token   = TELEGRAM_BOT_TOKEN
            chat_id = TELEGRAM_CHAT_ID
        except Exception:
            return
        if not token or not chat_id:
            return
        try:
            requests.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": msg, "parse_mode": "Markdown"},
                timeout=5,
            )
        except Exception as e:
            log.debug("[Telegram] send failed: %s", e)
    threading.Thread(target=_send, daemon=True, name="tg-auth-notify").start()


# ══════════════════════════════════════════════════════════════════════════════
# 3. TOTP GENERATOR
# ══════════════════════════════════════════════════════════════════════════════

def generate_totp() -> str:
    secret = UPSTOX_TOTP_SECRET
    if not secret:
        raise RuntimeError(
            "UPSTOX_TOTP_SECRET is not set. "
            "Export it as an env var: export UPSTOX_TOTP_SECRET=<your_base32_secret>"
        )
    totp = pyotp.TOTP(secret)
    code = totp.now()
    log.debug("[TOTP] Generated code: %s (valid for ~%ds)",
              code, 30 - (int(time.time()) % 30))
    return code


# ══════════════════════════════════════════════════════════════════════════════
# 4. LOCAL FLASK CALLBACK SERVER (port 5001 — secondary/standalone fallback)
# ══════════════════════════════════════════════════════════════════════════════

_flask_app     = Flask(__name__)
_code_event    = threading.Event()
_code_store    = {}
_flask_started = False
_flask_lock    = threading.Lock()


@_flask_app.route("/callback")
def _oauth_callback():
    code = freq.args.get("code")
    if code:
        _code_store["code"] = code
        _code_event.set()
        return (
            "<h2 style='font-family:sans-serif;color:green'>"
            "Login successful! You can close this tab.</h2>"
        ), 200
    return "<h2 style='color:red'>Login failed — no auth code received.</h2>", 400


def _ensure_flask_running():
    global _flask_started
    with _flask_lock:
        if _flask_started:
            return
        _flask_started = True
        t = threading.Thread(
            target=lambda: _flask_app.run(
                host="0.0.0.0",
                port=_CALLBACK_PORT,
                use_reloader=False,
                threaded=True,
                debug=False,
            ),
            daemon=True,
            name="auth-flask-callback",
        )
        t.start()
        time.sleep(0.8)
        log.info("[Auth] Secondary callback server listening on port %d", _CALLBACK_PORT)


# ══════════════════════════════════════════════════════════════════════════════
# 5. AUTOMATED HEADLESS LOGIN  — v3.1 FIXED
# ══════════════════════════════════════════════════════════════════════════════

def automated_login(timeout: int = 120) -> dict:
    """
    Fully automated Upstox TOTP login via Selenium headless Chrome.

    v3.1 FIX — Three critical bugs fixed:

    BUG 1 — Wrong redirect capture port:
      The auth URL uses REDIRECT_URI = "http://localhost:8080/callback".
      Upstox redirects the browser to :8080, not :5001.  The port-5001
      Flask server therefore NEVER received the auth code.
      FIX: Selenium polls driver.current_url for the :8080/callback URL
      and extracts ?code= directly from the URL — no Flask needed.
      Port-5001 Flask is retained as a fallback for standalone (non-dashboard)
      deployments where nobody owns :8080.

    BUG 2 — Fragile XPath text selectors:
      "//button[contains(., 'Get OTP') or contains(., 'Continue')]"
      This failed when Upstox rendered "Continue" in a child <span>.
      FIX: Use confirmed element IDs from Upstox community:
        mobile field  → By.ID "mobileNum"
        get OTP btn   → By.ID "getOtp"
        TOTP field    → By.ID "otpNum"
        PIN field     → By.ID "pinCode"
        submit btn    → By.CSS "button[type='submit']" with text fallback

    BUG 3 — --app= Chrome flag bypassed page load events:
      options.add_argument(f"--app={auth_url}") opened Chrome in app mode
      but the page-load lifecycle differed from normal navigation, causing
      WebDriverWait to miss element events on some systems.
      FIX: Removed --app= flag; use driver.get(auth_url) after Chrome starts.
    """
    # ── Re-read credentials at call-time ──────────────────────────────────────
    mobile      = _get_config_val("UPSTOX_MOBILE",      UPSTOX_MOBILE)
    pin         = _get_config_val("UPSTOX_PIN",          UPSTOX_PIN)
    totp_secret = _get_config_val("UPSTOX_TOTP_SECRET",  UPSTOX_TOTP_SECRET)

    if not mobile:
        raise RuntimeError("UPSTOX_MOBILE not set. Add to config.py or: set UPSTOX_MOBILE=9876543210")
    if not pin:
        raise RuntimeError("UPSTOX_PIN not set. Add to config.py or: set UPSTOX_PIN=123456")
    if not totp_secret:
        raise RuntimeError("UPSTOX_TOTP_SECRET not set. Add to config.py or set as env var.")

    # ── Start secondary callback server (fallback for standalone mode) ────────
    _ensure_flask_running()
    _code_event.clear()
    _code_store.clear()

    # ── Build auth URL ─────────────────────────────────────────────────────────
    auth_url = get_auth_url()
    log.info("[AutoLogin] Starting headless Selenium login")
    log.info("[AutoLogin] Auth URL: %s", auth_url)
    log.info("[AutoLogin] Expecting redirect to: %s", REDIRECT_URI)

    # ── Auto-install missing deps ──────────────────────────────────────────────
    def _ensure_pkg(pkg_import: str, pip_name: str):
        try:
            __import__(pkg_import)
        except ImportError:
            log.warning("[AutoLogin] '%s' not found — auto-installing '%s'...", pkg_import, pip_name)
            import subprocess, sys as _sys
            try:
                subprocess.check_call(
                    [_sys.executable, "-m", "pip", "install", pip_name, "--quiet"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
                log.info("[AutoLogin] '%s' installed OK", pip_name)
            except Exception as ie:
                log.error("[AutoLogin] Auto-install of '%s' failed: %s", pip_name, ie)

    _ensure_pkg("dotenv",            "python-dotenv")
    _ensure_pkg("selenium",          "selenium")
    _ensure_pkg("webdriver_manager", "webdriver-manager")

    try:
        from selenium import webdriver
        from selenium.webdriver.common.by import By
        from selenium.webdriver.support.ui import WebDriverWait
        from selenium.webdriver.support import expected_conditions as EC
        from selenium.webdriver.chrome.options import Options
        from selenium.webdriver.chrome.service import Service
        from webdriver_manager.chrome import ChromeDriverManager
    except ImportError as e:
        raise RuntimeError(
            f"Selenium / webdriver-manager not installed: {e}\n"
            "Run: pip install selenium webdriver-manager python-dotenv"
        ) from e

    # ── Configure headless Chrome ─────────────────────────────────────────────
    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--window-size=1280,900")
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_argument("--disable-extensions")
    options.add_argument("--disable-infobars")
    # FIX BUG 3: Do NOT use --app= flag; it changes page-load lifecycle
    # options.add_argument(f"--app={auth_url}")  ← REMOVED
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option("useAutomationExtension", False)

    # Determine which callback URLs to watch for
    # Primary: REDIRECT_URI (:8080/callback handled by dashboard_server)
    # Secondary: port-5001 (standalone fallback)
    _redirect_patterns = []
    for pattern in [REDIRECT_URI, f"localhost:{_CALLBACK_PORT}/callback",
                    f"127.0.0.1:{_CALLBACK_PORT}/callback"]:
        if "/callback" in pattern:
            _redirect_patterns.append(pattern.rstrip("/"))

    driver = None
    try:
        service = Service(ChromeDriverManager().install())
        driver  = webdriver.Chrome(service=service, options=options)
        driver.implicitly_wait(5)   # FIX: Give React pages time to inject elements
        wait    = WebDriverWait(driver, 30)

        log.info("[AutoLogin] Browser opened — navigating to Upstox login…")
        driver.get(auth_url)
        time.sleep(2)  # FIX: React app needs a moment after initial load

        # ── STEP 1: Mobile number ──────────────────────────────────────────────
        log.info("[AutoLogin] Step 1 — entering mobile number")
        try:
            # FIX BUG 2: Use confirmed ID from Upstox community
            mobile_field = wait.until(
                EC.presence_of_element_located((By.ID, "mobileNum"))
            )
        except Exception:
            # Fallback: try name/placeholder
            mobile_field = wait.until(
                EC.presence_of_element_located(
                    (By.XPATH, "//input[@name='mobile' or @placeholder='Mobile Number' "
                               "or contains(@placeholder,'mobile') or contains(@placeholder,'Mobile')]")
                )
            )
        mobile_field.clear()
        time.sleep(0.3)
        mobile_field.send_keys(mobile)
        log.info("[AutoLogin] Mobile entered")

        # Click Get OTP button
        # FIX BUG 2: Use confirmed ID "getOtp" — XPath text search was fragile
        try:
            get_otp_btn = wait.until(
                EC.element_to_be_clickable((By.ID, "getOtp"))
            )
        except Exception:
            log.warning("[AutoLogin] #getOtp not found — trying XPath fallbacks")
            get_otp_btn = wait.until(
                EC.element_to_be_clickable(
                    (By.XPATH, "//button[@type='submit' or contains(text(),'Get OTP') "
                               "or contains(.,'Get OTP') or contains(.,'Send OTP')]")
                )
            )
        get_otp_btn.click()
        log.info("[AutoLogin] Clicked Get OTP button")
        time.sleep(1.5)  # Wait for TOTP field to appear

        # ── STEP 2: TOTP code ──────────────────────────────────────────────────
        log.info("[AutoLogin] Step 2 — waiting for TOTP field")
        try:
            # FIX BUG 2: Use confirmed ID "otpNum"
            totp_field = wait.until(
                EC.presence_of_element_located((By.ID, "otpNum"))
            )
        except Exception:
            log.warning("[AutoLogin] #otpNum not found — trying fallbacks")
            totp_field = wait.until(
                EC.presence_of_element_located(
                    (By.XPATH, "//input[@name='otp' or @autocomplete='one-time-code' "
                               "or contains(@placeholder,'OTP') or contains(@placeholder,'otp')]")
                )
            )

        # TOTP timing safety — wait if window is about to expire
        _secs_remaining = 30 - (int(time.time()) % 30)
        if _secs_remaining <= 3:
            log.info("[AutoLogin] TOTP window expires in %ds — waiting for fresh window", _secs_remaining)
            time.sleep(_secs_remaining + 1)

        import pyotp as _pyotp
        totp_code = _pyotp.TOTP(totp_secret).now()
        log.info("[AutoLogin] TOTP generated (%ds remaining in window)", 30 - (int(time.time()) % 30))
        totp_field.clear()
        time.sleep(0.3)
        totp_field.send_keys(totp_code)
        log.info("[AutoLogin] TOTP entered: %s", totp_code)
        time.sleep(0.5)

        # Click Continue after TOTP
        # FIX BUG 2: Use CSS selector for submit button — more reliable than text XPath
        try:
            continue_btn = wait.until(
                EC.element_to_be_clickable((By.ID, "continueBtn"))
            )
        except Exception:
            try:
                continue_btn = wait.until(
                    EC.element_to_be_clickable(
                        (By.XPATH, "//button[@type='submit']")
                    )
                )
            except Exception:
                continue_btn = wait.until(
                    EC.element_to_be_clickable(
                        (By.XPATH, "//button[contains(.,'Continue') or contains(.,'Verify') "
                                   "or contains(.,'Submit')]")
                    )
                )
        continue_btn.click()
        log.info("[AutoLogin] TOTP submitted")
        time.sleep(1.5)

        # ── STEP 3: PIN ────────────────────────────────────────────────────────
        log.info("[AutoLogin] Step 3 — entering PIN")
        try:
            # FIX BUG 2: Use confirmed ID "pinCode"
            pin_field = wait.until(
                EC.presence_of_element_located((By.ID, "pinCode"))
            )
        except Exception:
            log.warning("[AutoLogin] #pinCode not found — trying fallbacks")
            pin_field = wait.until(
                EC.presence_of_element_located(
                    (By.XPATH, "//input[@type='password' or @name='pin' "
                               "or contains(@placeholder,'PIN') or contains(@placeholder,'Pin')]")
                )
            )
        pin_field.clear()
        time.sleep(0.3)
        pin_field.send_keys(pin)
        log.info("[AutoLogin] PIN entered")
        time.sleep(0.3)

        # Submit PIN
        try:
            login_btn = wait.until(
                EC.element_to_be_clickable((By.ID, "submitBtn"))
            )
        except Exception:
            try:
                login_btn = wait.until(
                    EC.element_to_be_clickable(
                        (By.XPATH, "//button[@type='submit']")
                    )
                )
            except Exception:
                login_btn = wait.until(
                    EC.element_to_be_clickable(
                        (By.XPATH, "//button[contains(.,'Login') or contains(.,'Submit') "
                                   "or contains(.,'Continue')]")
                    )
                )
        login_btn.click()
        log.info("[AutoLogin] PIN submitted — waiting for OAuth2 redirect…")

        # ── STEP 4: Wait for redirect and capture auth_code ────────────────────
        # FIX BUG 1: Poll Selenium's current_url for the REDIRECT_URI pattern.
        # REDIRECT_URI = "http://localhost:8080/callback" — owned by dashboard_server.
        # We extract ?code= directly from the URL; no need for port-5001 Flask.
        from urllib.parse import urlparse, parse_qs

        auth_code = None
        deadline  = time.time() + timeout

        while time.time() < deadline:
            # ── PRIMARY CHECK: dashboard_server already stored the token ──────
            # In dashboard mode, Upstox redirects to localhost:8080/callback
            # which is handled by Flask/dashboard_server. Flask calls
            # exchange_code() -> TOKEN_MANAGER.store_token() then redirects to
            # /?auth=success. By the time Selenium polls current_url it already
            # shows "http://localhost:8080/" with no "code=" in the URL.
            # Checking is_valid() here catches this immediately.
            if TOKEN_MANAGER.is_valid():
                log.info("[AutoLogin] Token already stored by dashboard /callback — login complete")
                auth_code = "__already_stored__"
                break

            try:
                current_url = driver.current_url
            except Exception:
                time.sleep(0.5)
                continue

            # ── SECONDARY CHECK: Selenium caught the redirect URL directly ────
            is_callback = any(p in current_url for p in _redirect_patterns)
            if is_callback and "code=" in current_url:
                parsed        = urlparse(current_url)
                code_from_url = parse_qs(parsed.query).get("code", [None])[0]
                if code_from_url:
                    auth_code = code_from_url
                    log.info("[AutoLogin] Auth code extracted from URL redirect OK")
                    break

            # ── TERTIARY CHECK: port-5001 Flask captured it (standalone mode) ─
            if _code_event.is_set() and _code_store.get("code"):
                auth_code = _code_store["code"]
                log.info("[AutoLogin] Auth code captured via secondary Flask server")
                break

            time.sleep(0.5)

        if not auth_code:
            # Last chance: dump page source for diagnostics
            try:
                pg = driver.page_source[:800]
                log.error("[AutoLogin] No redirect captured. Current URL: %s", driver.current_url)
                log.debug("[AutoLogin] Page snippet: %s", pg)
            except Exception:
                pass
            raise RuntimeError(
                "[AutoLogin] OAuth2 redirect not captured after %ds. "
                "Check credentials: MOBILE=%s PIN=*** TOTP_SECRET=***. "
                "Also verify REDIRECT_URI=%s is registered in Upstox Developer Console." % (
                    timeout, mobile, REDIRECT_URI
                )
            )

    except Exception as selenium_err:
        log.error("[AutoLogin] Selenium error: %s", selenium_err)
        raise RuntimeError(f"Automated login failed (Selenium): {selenium_err}") from selenium_err
    finally:
        if driver:
            try:
                driver.quit()
            except Exception:
                pass

    # ── STEP 5: Exchange auth_code for access_token ───────────────────────────
    # Skip exchange if dashboard_server already stored the token via /callback
    if auth_code == "__already_stored__":
        log.info("[AutoLogin] OK Token was stored by /callback route — skipping exchange_code()")
        result = {
            "access_token": TOKEN_MANAGER.get_token(),
            "expires_at":   TOKEN_MANAGER._expires_at,
        }
    else:
        log.info("[AutoLogin] Exchanging auth code for access token...")
        result = exchange_code(auth_code)

    log.info(
        "[AutoLogin] OK Automated login complete. Token expires ~%s",
        datetime.fromtimestamp(result["expires_at"]).strftime("%H:%M"),
    )
    _notify_telegram(
        "*Automated Login OK*\n"
        f"Token valid until ~{datetime.fromtimestamp(result['expires_at']).strftime('%H:%M')}\n"
        "Ready for market open"
    )
    return result


# ══════════════════════════════════════════════════════════════════════════════
# 6. WEBSOCKET TOKEN GUARD
# ══════════════════════════════════════════════════════════════════════════════

def get_ws_token() -> str | None:
    if TOKEN_MANAGER.is_valid():
        return TOKEN_MANAGER.get_token()
    TOKEN_MANAGER._load_from_disk()
    if TOKEN_MANAGER.is_valid():
        return TOKEN_MANAGER.get_token()
    log.warning("[WS-Guard] No valid token — attempting automated re-login before WS connect")
    try:
        automated_login(timeout=90)
        if TOKEN_MANAGER.is_valid():
            log.info("[WS-Guard] Re-login successful — WS can now connect")
            return TOKEN_MANAGER.get_token()
    except Exception as e:
        log.error("[WS-Guard] Re-login failed: %s", e)
    log.warning("[WS-Guard] No valid token for WebSocket — will retry after back-off")
    return None


# ══════════════════════════════════════════════════════════════════════════════
# 7. PRE-MARKET REFRESH  (08:30 daily)
# ══════════════════════════════════════════════════════════════════════════════

def _pre_market_refresh_thread():
    import time as _time
    from datetime import datetime as _dt, timedelta

    log.info("[PreMarket] Pre-market refresh thread started")

    while True:
        now    = _dt.now()
        target = now.replace(hour=8, minute=30, second=0, microsecond=0)
        if now >= target:
            target += timedelta(days=1)
        while target.weekday() >= 5:
            target += timedelta(days=1)

        wait = (target - _dt.now()).total_seconds()
        log.info("[PreMarket] Next refresh at %s (in %.0fs)", target.strftime("%Y-%m-%d %H:%M"), wait)
        _time.sleep(wait)

        try:
            automated_login(timeout=120)
            log.info("[PreMarket] Pre-market refresh OK")
        except Exception as e:
            log.error("[PreMarket] Pre-market refresh FAILED: %s", e)
            TOKEN_MANAGER.trigger_fail(f"Pre-market refresh failed: {e}")


def start_pre_market_refresh():
    t = threading.Thread(target=_pre_market_refresh_thread, daemon=True, name="pre-market-refresh")
    t.start()
    return t


# ══════════════════════════════════════════════════════════════════════════════
# 8. FAIL-SAFE
# ══════════════════════════════════════════════════════════════════════════════

class _FailSafe:
    def __init__(self):
        self.triggered = False
        self._lock     = threading.Lock()

    def trigger(self, reason: str):
        with self._lock:
            if self.triggered:
                return
            self.triggered = True
        log.critical("[FailSafe] TRIGGERED: %s", reason)
        _notify_telegram(f"*FAIL-SAFE TRIGGERED*\n{reason}\nAll trading halted.")

    def reset(self):
        with self._lock:
            self.triggered = False
        log.info("[FailSafe] Reset OK")


FAIL_SAFE = _FailSafe()

TOKEN_MANAGER.on_fail(lambda r: FAIL_SAFE.trigger(r))


# ══════════════════════════════════════════════════════════════════════════════
# Telegram helper (internal)
# ══════════════════════════════════════════════════════════════════════════════

def _notify_telegram(msg: str, chat_id: str = None):
    token = None
    try:
        from config import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
        token   = TELEGRAM_BOT_TOKEN
        chat_id = chat_id or TELEGRAM_CHAT_ID
    except Exception:
        pass
    if not token or not chat_id:
        log.info("[Telegram] %s", msg.replace("\n", " | "))
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": msg, "parse_mode": "Markdown"},
            timeout=5,
        )
    except Exception as e:
        log.debug("[Telegram] send failed: %s", e)


# ══════════════════════════════════════════════════════════════════════════════
# OAuth2 helpers
# ══════════════════════════════════════════════════════════════════════════════

def get_auth_url() -> str:
    return (
        f"https://api.upstox.com/v2/login/authorization/dialog"
        f"?response_type=code&client_id={API_KEY}&redirect_uri={REDIRECT_URI}"
    )


def exchange_code(code: str) -> dict:
    """Exchange OAuth2 auth_code for access_token. Stores in TOKEN_MANAGER."""
    url = "https://api.upstox.com/v2/login/authorization/token"
    payload = {
        "code":          code,
        "client_id":     API_KEY,
        "client_secret": API_SECRET,
        "redirect_uri":  REDIRECT_URI,
        "grant_type":    "authorization_code",
    }
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Accept":        "application/json",
    }
    resp = requests.post(url, data=payload, headers=headers, timeout=10)

    if resp.status_code != 200:
        log.error("TOKEN ERROR: %s", resp.text)
        raise Exception(f"Token exchange failed: {resp.text}")

    data         = resp.json()
    access_token = (
        data.get("access_token")
        or data.get("data", {}).get("access_token")
    )

    if not access_token:
        raise Exception(f"Invalid token response — no access_token: {data}")

    IST         = timezone(timedelta(hours=5, minutes=30))
    now_ist     = datetime.now(IST)
    midnight    = now_ist.replace(hour=23, minute=45, second=0, microsecond=0)
    if now_ist >= midnight:
        midnight += timedelta(days=1)
    expires_at  = midnight.timestamp()

    TOKEN_MANAGER.store_token(access_token, expires_at)

    if FAIL_SAFE.triggered:
        FAIL_SAFE.reset()
        try:
            from risk_management import RISK
            RISK.halted = False
            log.info("[Auth] RISK.halted cleared after successful re-login")
        except Exception:
            pass

    log.info("Upstox OAuth2 login OK. Token expires ~%s",
             datetime.fromtimestamp(expires_at).strftime("%H:%M"))
    try:
        _notify_telegram(
            "Login Successful\n"
            f"Token valid until ~{datetime.fromtimestamp(expires_at).strftime('%H:%M')} IST\n"
            "Algo is ready for trading"
        )
    except Exception:
        pass
    return {"access_token": access_token, "expires_at": expires_at}


# ══════════════════════════════════════════════════════════════════════════════
# Daily re-login scheduler
# ══════════════════════════════════════════════════════════════════════════════

def schedule_daily_relogin(hour: int = 8, minute: int = 45):
    def _loop():
        import time as _time
        from datetime import datetime as _dt
        while True:
            now  = _dt.now()
            secs = hour * 3600 + minute * 60
            cur  = now.hour * 3600 + now.minute * 60 + now.second
            wait = secs - cur if secs > cur else 86400 - (cur - secs)
            log.info("[Scheduler] Automated re-login in %ds (%02d:%02d)", wait, hour, minute)
            _time.sleep(wait)
            TOKEN_MANAGER.clear()
            try:
                automated_login(timeout=120)
                log.info("[Scheduler] Daily automated re-login complete OK")
            except Exception as e:
                log.error("[Scheduler] Daily automated re-login FAILED: %s", e)
                TOKEN_MANAGER.trigger_fail(f"Scheduled re-login failed: {e}")

    threading.Thread(target=_loop, daemon=True, name="daily-relogin").start()
    log.info("[Scheduler] Daily automated re-login scheduled at %02d:%02d", hour, minute)


# ══════════════════════════════════════════════════════════════════════════════
# Backward-compatible public helpers
# ══════════════════════════════════════════════════════════════════════════════

def auth_headers() -> dict:
    if TOKEN_MANAGER.is_valid():
        return TOKEN_MANAGER.auth_headers()
    token = TOKEN_MANAGER.get_token_blocking(timeout=120)
    return {"Authorization": f"Bearer {token}", "Accept": "application/json"}


def get_valid_token() -> str:
    if TOKEN_MANAGER.is_valid():
        return TOKEN_MANAGER.get_token()
    return TOKEN_MANAGER.get_token_blocking(timeout=120)


def is_valid(tokens: dict | None) -> bool:
    if not tokens or not tokens.get("access_token"):
        return False
    return time.time() < tokens.get("expires_at", 0)


def load_tokens() -> dict | None:
    if TOKEN_MANAGER.is_valid():
        return {
            "access_token": TOKEN_MANAGER._access_token,
            "expires_at":   TOKEN_MANAGER._expires_at,
        }
    TOKEN_MANAGER._load_from_disk()
    if TOKEN_MANAGER.is_valid():
        return {
            "access_token": TOKEN_MANAGER._access_token,
            "expires_at":   TOKEN_MANAGER._expires_at,
        }
    return None


def save_tokens(data: dict):
    token   = data.get("access_token")
    expires = float(data.get("expires_at", time.time() + 86400))
    if token:
        TOKEN_MANAGER.store_token(token, expires)


def clear_tokens():
    TOKEN_MANAGER.clear()


# ══════════════════════════════════════════════════════════════════════════════
# Legacy OTP helpers  (kept for backward compat)
# ══════════════════════════════════════════════════════════════════════════════

def send_otp_to_mobile(mobile: str) -> dict:
    url = "https://api.upstox.com/v2/login/authorization/otp"
    payload = {"mobile_number": f"+91{mobile}", "client_id": API_KEY}
    headers = {"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"}
    resp = requests.post(url, data=payload, headers=headers, timeout=10)
    resp.raise_for_status()
    return resp.json()


def verify_otp_and_login(mobile: str, otp: str, client_pin: str) -> dict:
    verify_url = "https://api.upstox.com/v2/login/authorization/verify-totp"
    payload = {"otp": otp, "client_pin": client_pin, "mobile": mobile, "client_id": API_KEY}
    headers = {"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"}
    v_resp = requests.post(verify_url, data=payload, headers=headers, timeout=10)
    v_resp.raise_for_status()
    v_data = v_resp.json()
    auth_code = v_data.get("data", {}).get("code") or v_data.get("code")
    if not auth_code:
        raise RuntimeError(f"OTP verify did not return an auth code: {v_data}")
    return exchange_code(auth_code)