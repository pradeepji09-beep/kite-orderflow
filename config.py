"""
config.py - Configuration for Kite Orderflow Terminal

Fill in your Zerodha Kite Connect API credentials below.
You can get your API Key and Secret from https://developers.kite.trade/

Tip: Never commit your API Secret or active tokens to public GitHub repositories!
"""

import os

# ==============================================================================
# 0. BROKER PROVIDER SELECTION ("kite" or "fyers")
# ==============================================================================
BROKER_PROVIDER = os.getenv("BROKER_PROVIDER", "kite").strip().lower()

# ==============================================================================
# 1. KITE CONNECT CREDENTIALS
# ==============================================================================
KITE_API_KEY = os.getenv("KITE_API_KEY", "your_kite_api_key_here")
KITE_API_SECRET = os.getenv("KITE_API_SECRET", "your_kite_api_secret_here")

# Access token will be loaded automatically from access_token.txt if present
KITE_ACCESS_TOKEN = os.getenv("KITE_ACCESS_TOKEN", "")

# (Optional) Credentials for Automated Zero-Click Headless Login with TOTP
# If provided, update_token.py can automatically log in without opening a browser.
KITE_USER_ID = os.getenv("KITE_USER_ID", "")
KITE_PASSWORD = os.getenv("KITE_PASSWORD", "")
KITE_TOTP_SECRET = os.getenv("KITE_TOTP_SECRET", "")  # e.g. base32 secret from Zerodha 2FA

# ==============================================================================
# 1B. FYERS API v3 CREDENTIALS (when BROKER_PROVIDER = "fyers")
# ==============================================================================
FYERS_CLIENT_ID = os.getenv("FYERS_CLIENT_ID", "your_fyers_client_id_here")
FYERS_SECRET_KEY = os.getenv("FYERS_SECRET_KEY", "your_fyers_secret_key_here")
FYERS_REDIRECT_URI = os.getenv("FYERS_REDIRECT_URI", "https://trade.fyers.in/api-login/redirect-uri/index.html")
FYERS_ACCESS_TOKEN = os.getenv("FYERS_ACCESS_TOKEN", "")

# ==============================================================================
# 2. SERVER & NETWORK SETTINGS
# ==============================================================================
WS_HOST = "localhost"
WS_PORT = 8765        # WebSocket broadcast port for live tick streaming
HTTP_HOST = "0.0.0.0"
HTTP_PORT = 8050      # Flask backend server port for TradingView charting terminal

# ==============================================================================
# 3. DIRECTORIES & PATHS
# ==============================================================================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
CACHE_DIR = os.path.join(DATA_DIR, "cache")
LOGS_DIR = os.path.join(BASE_DIR, "logs")
SAMPLE_DATA_DIR = os.path.join(BASE_DIR, "sample_data", "tick_vps")

# Optional: Path to external historical tick database; defaults to bundled 10-day sample_data/tick_vps
HISTORICAL_DATA_DIR = os.getenv("HISTORICAL_DATA_DIR", "").strip()
if not HISTORICAL_DATA_DIR and os.path.exists(SAMPLE_DATA_DIR):
    HISTORICAL_DATA_DIR = SAMPLE_DATA_DIR

# Ensure directories exist
for d in [DATA_DIR, CACHE_DIR, LOGS_DIR]:
    os.makedirs(d, exist_ok=True)

# ==============================================================================
# 4. TOKEN LOADER HELPER
# ==============================================================================
def get_access_token():
    """Returns the active Kite access token from file, env, or config."""
    token_file = os.path.join(BASE_DIR, "access_token.txt")
    if os.path.exists(token_file):
        try:
            with open(token_file, "r") as f:
                token = f.read().strip()
                if token:
                    return token
        except Exception:
            pass
    if KITE_ACCESS_TOKEN and KITE_ACCESS_TOKEN != "your_kite_access_token_here":
        return KITE_ACCESS_TOKEN
    return os.getenv("KITE_ACCESS_TOKEN", "")


def get_fyers_access_token():
    """Returns the active Fyers v3 access token from file, env, or config."""
    token_file = os.path.join(BASE_DIR, "fyers_access_token.txt")
    if os.path.exists(token_file):
        try:
            with open(token_file, "r") as f:
                token = f.read().strip()
                if token:
                    return token
        except Exception:
            pass
    if FYERS_ACCESS_TOKEN and FYERS_ACCESS_TOKEN != "your_fyers_access_token_here":
        return FYERS_ACCESS_TOKEN
    return os.getenv("FYERS_ACCESS_TOKEN", "")

