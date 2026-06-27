# ─────────────────────────────────────────────────────────────
# ADD THESE LINES to your existing config.py
# (after the existing UPSTOX AUTH block)
# ─────────────────────────────────────────────────────────────

# UPSTOX AUTOMATED LOGIN CREDENTIALS (v3)
# All three values MUST be set as environment variables.
# Never hard-code secrets in source files.
#
# How to get UPSTOX_TOTP_SECRET:
#   1. Log in to Upstox web → Profile → Security Settings → 2FA
#   2. Enable TOTP / Authenticator App
#   3. Upstox shows a QR code AND a plain-text Base32 secret key
#   4. Copy that Base32 string (looks like: JBSWY3DPEHPK3PXP)
#   5. Store it as:  export UPSTOX_TOTP_SECRET="JBSWY3DPEHPK3PXP"
#
# export UPSTOX_MOBILE="9876543210"          # 10-digit, no +91
# export UPSTOX_PIN="123456"                 # your 6-digit Upstox PIN
# export UPSTOX_TOTP_SECRET="BASE32SECRET"  # from 2FA setup page

UPSTOX_MOBILE      = os.getenv("UPSTOX_MOBILE",      "7980024542")
UPSTOX_PIN         = os.getenv("UPSTOX_PIN",          "132000")
UPSTOX_TOTP_SECRET = os.getenv("UPSTOX_TOTP_SECRET",  "7ZH4E5HKOCTIR5VSTBACVQLGASHKNQW6")

# REDIRECT_URI must point to localhost:5001 for the callback Flask server.
# Update this if you changed _CALLBACK_PORT in auth.py:
#   REDIRECT_URI = "http://localhost:5001/callback"
# Register this exact URL in your Upstox app settings on the developer portal.
