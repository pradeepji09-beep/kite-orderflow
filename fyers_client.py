"""
fyers_client.py - Fyers API v3 Compatibility Adapter for Kite Orderflow Terminal

Provides:
- FyersCompatClient: drop-in subset of KiteConnect (`instruments`, `quote`, `ohlc`,
  `historical_data`, `profile`) backed by Fyers public symbol masters and v3 REST API.
- FyersCompatTicker: drop-in subset of KiteTicker translating live FyersDataSocket
  (`SymbolUpdate` + `DepthUpdate`) packets into Kite-shaped tick dicts with 5-level depth.
"""

from datetime import datetime, timedelta
import io
import os
import threading
import time
import pandas as pd
import requests

_FYERS_API_BASE = "https://api-t1.fyers.in/api/v3"
_FYERS_DATA_BASE = "https://api-t1.fyers.in/data"

_SEGMENT_URLS = {
    "NFO": "https://public.fyers.in/sym_details/NSE_FO.csv",
    "BFO": "https://public.fyers.in/sym_details/BSE_FO.csv",
    "NSE": "https://public.fyers.in/sym_details/NSE_CM.csv",
    "BSE": "https://public.fyers.in/sym_details/BSE_CM.csv",
}

_SPOT_ALIAS_TO_FYERS = {
    "NSE:NIFTY 50": "NSE:NIFTY50-INDEX",
    "NSE:NIFTY BANK": "NSE:NIFTYBANK-INDEX",
    "BSE:SENSEX": "BSE:SENSEX-INDEX",
}
_FYERS_TO_SPOT_ALIAS = {v: k for k, v in _SPOT_ALIAS_TO_FYERS.items()}

_SPOT_NAME_OVERRIDES = {
    "NSE:NIFTY50-INDEX": "NIFTY 50",
    "NSE:NIFTYBANK-INDEX": "NIFTY BANK",
    "BSE:SENSEX-INDEX": "SENSEX",
}

_INTERVAL_MAP = {
    "minute": "1",
    "1minute": "1",
    "3minute": "3",
    "5minute": "5",
    "10minute": "10",
    "15minute": "15",
    "30minute": "30",
    "60minute": "60",
    "hour": "60",
    "day": "D",
}


def _to_fyers_symbol(sym):
    return _SPOT_ALIAS_TO_FYERS.get(sym, sym)


def _normalize_date_arg(val):
    if isinstance(val, datetime):
        return val
    s = str(val).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(s[:19] if len(fmt) > 10 else s[:10], fmt)
        except ValueError:
            pass
    return datetime.now()


class FyersCompatClient:
    """Drop-in subset of KiteConnect: uses official fyers_apiv3 SDK first, with REST fallback."""

    def __init__(self, client_id, access_token=""):
        self.client_id = str(client_id or "").strip()
        self.access_token = str(access_token or "").strip()
        self._session = requests.Session()
        self._headers = {
            "Authorization": f"{self.client_id}:{self.access_token}",
            "Content-Type": "application/json",
        }
        self._lock = threading.Lock()
        self._segment_cache = {}
        self.token_to_fyers_symbol = {}
        self.fyers_symbol_to_token = {}
        self._sdk = self._build_sdk()
        self.using_official_sdk = self._sdk is not None

    def _build_sdk(self):
        try:
            from fyers_apiv3 import fyersModel

            return fyersModel.FyersModel(
                client_id=self.client_id,
                token=self.access_token,
                is_async=False,
                log_path="",
            )
        except ImportError:
            return None

    def set_access_token(self, access_token):
        self.access_token = str(access_token or "").strip()
        self._headers["Authorization"] = f"{self.client_id}:{self.access_token}"
        self._sdk = self._build_sdk()
        self.using_official_sdk = self._sdk is not None

    def profile(self):
        if self._sdk is not None:
            payload = self._sdk.get_profile()
            if not isinstance(payload, dict) or payload.get("s") != "ok":
                raise RuntimeError(f"Fyers profile error: {payload}")
        else:
            resp = self._session.get(f"{_FYERS_API_BASE}/profile", headers=self._headers, timeout=10)
            payload = resp.json()
            if resp.status_code != 200 or payload.get("s") != "ok":
                raise RuntimeError(f"Fyers profile error: {payload}")
        data = payload.get("data", {})
        return {
            "user_name": data.get("name", data.get("display_name", "Fyers Trader")),
            "user_id": data.get("fy_id", self.client_id),
        }

    def instruments(self, segment):
        seg = str(segment).upper()
        with self._lock:
            if seg in self._segment_cache:
                return self._segment_cache[seg]

        url = _SEGMENT_URLS.get(seg)
        if not url:
            return []

        resp = self._session.get(url, timeout=20)
        resp.raise_for_status()
        df = pd.read_csv(io.StringIO(resp.text), header=None)

        records = []
        default_exchange = "BSE" if seg in ("BFO", "BSE") else ("NSE" if seg == "NSE" else "NFO")
        for row in df.itertuples(index=False):
            token = int(row[0]) if str(row[0]).isdigit() else str(row[0])
            fyers_sym = str(row[9]).strip()
            ex_prefix, ts = fyers_sym.split(":", 1) if ":" in fyers_sym else (default_exchange, fyers_sym)
            # Strip futures/options exchange prefix cleanly to match Kite exchange labels
            kite_ex = "BFO" if seg == "BFO" else ("NFO" if seg == "NFO" else ex_prefix)

            inst_code = int(row[2]) if pd.notna(row[2]) else 0
            opt_flag = str(row[16]).strip().upper() if pd.notna(row[16]) else ""
            if inst_code == 11:
                inst_type = "FUT"
            elif inst_code == 14 and opt_flag in ("CE", "PE"):
                inst_type = opt_flag
            elif inst_code == 10:
                inst_type = "EQ"
            else:
                inst_type = opt_flag or "EQ"

            expiry_date = None
            if pd.notna(row[8]) and str(row[8]).strip():
                try:
                    expiry_date = datetime.fromtimestamp(float(row[8])).date()
                except Exception:
                    expiry_date = None

            strike_val = 0.0
            if pd.notna(row[15]) and float(row[15]) > 0:
                strike_val = float(row[15])

            lot_val = int(row[3]) if pd.notna(row[3]) and int(row[3]) > 0 else 1
            name_val = _SPOT_NAME_OVERRIDES.get(fyers_sym, str(row[13]).strip() if pd.notna(row[13]) else ts)

            rec = {
                "instrument_token": token,
                "tradingsymbol": ts,
                "fyers_symbol": fyers_sym,
                "exchange": kite_ex,
                "name": name_val,
                "instrument_type": inst_type,
                "expiry": expiry_date,
                "strike": strike_val,
                "lot_size": lot_val,
            }
            records.append(rec)
            self.token_to_fyers_symbol[token] = fyers_sym
            self.fyers_symbol_to_token[fyers_sym] = token

        with self._lock:
            self._segment_cache[seg] = records
        return records

    def _fetch_quotes(self, symbols):
        mapped = [_to_fyers_symbol(s) for s in symbols]
        if self._sdk is not None:
            payload = self._sdk.quotes(data={"symbols": ",".join(mapped)})
            if not isinstance(payload, dict) or payload.get("s") != "ok":
                raise RuntimeError(f"Fyers quote error: {payload}")
        else:
            resp = self._session.get(
                f"{_FYERS_DATA_BASE}/quotes",
                headers=self._headers,
                params={"symbols": ",".join(mapped)},
                timeout=10,
            )
            payload = resp.json()
            if resp.status_code != 200 or payload.get("s") != "ok":
                raise RuntimeError(f"Fyers quote error: {payload}")
        out = {}
        for item in payload.get("d", []):
            v = item.get("v", {})
            n_sym = item.get("n", "")
            ltp = float(v.get("lp", 0.0) or 0.0)
            prev_c = float(v.get("prev_close_price", 0.0) or 0.0)
            entry = {"last_price": ltp, "ohlc": {"close": prev_c, "open": float(v.get("open_price", 0.0) or 0.0)}}
            out[n_sym] = entry
            if n_sym in _FYERS_TO_SPOT_ALIAS:
                out[_FYERS_TO_SPOT_ALIAS[n_sym]] = entry
        return out

    def quote(self, symbols):
        return self._fetch_quotes(symbols)

    def ohlc(self, symbols):
        return self._fetch_quotes(symbols)

    def historical_data(self, instrument_token, from_date, to_date, interval, oi=False):
        fyers_sym = self.token_to_fyers_symbol.get(instrument_token)
        if not fyers_sym:
            # Lazily populate spot/FO masters if cold-started from cached token map
            for seg in ("NSE", "BSE", "NFO", "BFO"):
                self.instruments(seg)
                fyers_sym = self.token_to_fyers_symbol.get(instrument_token)
                if fyers_sym:
                    break
        if not fyers_sym:
            return []

        res_code = _INTERVAL_MAP.get(str(interval).lower(), "5")
        start_dt = _normalize_date_arg(from_date)
        end_dt = _normalize_date_arg(to_date)

        # Fyers caps intraday history requests; chunk cleanly if range > 30 days
        candles_out = []
        cur = start_dt
        while cur <= end_dt:
            chunk_end = min(end_dt, cur + timedelta(days=30))
            params = {
                "symbol": fyers_sym,
                "resolution": res_code,
                "date_format": "1",
                "range_from": cur.strftime("%Y-%m-%d"),
                "range_to": chunk_end.strftime("%Y-%m-%d"),
                "cont_flag": "1",
            }
            if oi:
                params["oi_flag"] = "1"
            if self._sdk is not None:
                payload = self._sdk.history(data=params)
                ok = isinstance(payload, dict) and payload.get("s") == "ok"
            else:
                resp = self._session.get(f"{_FYERS_DATA_BASE}/history", headers=self._headers, params=params, timeout=15)
                payload = resp.json()
                ok = resp.status_code == 200 and payload.get("s") == "ok"
            if ok:
                for row in payload.get("candles", []):
                    # Fyers returns [epoch_sec, open, high, low, close, volume(, oi)]
                    dt = datetime.fromtimestamp(float(row[0]))
                    item = {
                        "date": dt,
                        "open": float(row[1]),
                        "high": float(row[2]),
                        "low": float(row[3]),
                        "close": float(row[4]),
                        "volume": int(row[5]),
                    }
                    if oi or len(row) >= 7:
                        item["oi"] = int(row[6]) if len(row) >= 7 else 0
                    candles_out.append(item)
            cur = chunk_end + timedelta(days=1)

        return candles_out


class FyersCompatTicker:
    """Drop-in subset of KiteTicker wrapping fyers_apiv3.FyersWebsocket.data_ws.FyersDataSocket."""

    MODE_FULL = "full"

    def __init__(self, compat_client, client_id, access_token):
        self.client = compat_client
        self.client_id = client_id
        self.access_token = access_token
        self.on_ticks = None
        self.on_connect = None
        self.on_close = None
        self.on_error = None
        self.on_reconnect = None
        self.on_noreconnect = None
        self._ws = None
        self._connected = False
        self._depth_cache = {}
        self._subscribed_symbols = set()

    def is_connected(self):
        return bool(self._connected)

    def _tokens_to_symbols(self, tokens):
        syms = []
        for tok in tokens:
            fs = self.client.token_to_fyers_symbol.get(tok)
            if fs:
                syms.append(fs)
        return syms

    def subscribe(self, tokens):
        syms = self._tokens_to_symbols(tokens)
        self._subscribed_symbols.update(syms)
        if self._ws and self._connected and syms:
            self._ws.subscribe(symbols=syms, data_type="SymbolUpdate")
            try:
                self._ws.subscribe(symbols=syms, data_type="DepthUpdate")
            except Exception:
                pass

    def set_mode(self, _mode, _tokens):
        return None

    def _handle_message(self, msg):
        if not isinstance(msg, dict):
            return
        sym = msg.get("symbol")
        if not sym:
            return
        # Store latest 5-level depth snapshot when DepthUpdate packet arrives
        if "bid_price1" in msg or "ask_price1" in msg:
            buys = []
            sells = []
            for i in range(1, 6):
                bp = float(msg.get(f"bid_price{i}", 0.0) or 0.0)
                bq = int(msg.get(f"bid_size{i}", 0) or 0)
                ap = float(msg.get(f"ask_price{i}", 0.0) or 0.0)
                aq = int(msg.get(f"ask_size{i}", 0) or 0)
                buys.append({"price": bp, "quantity": bq})
                sells.append({"price": ap, "quantity": aq})
            self._depth_cache[sym] = {"buy": buys, "sell": sells}
            return

        ltp = float(msg.get("ltp", 0.0) or 0.0)
        if ltp <= 0:
            return
        token = self.client.fyers_symbol_to_token.get(sym)
        if token is None:
            return

        depth = self._depth_cache.get(sym)
        if not depth:
            bp0 = float(msg.get("bid_price", 0.0) or 0.0)
            bq0 = int(msg.get("bid_size", 0) or 0)
            ap0 = float(msg.get("ask_price", 0.0) or 0.0)
            aq0 = int(msg.get("ask_size", 0) or 0)
            depth = {"buy": [{"price": bp0, "quantity": bq0}], "sell": [{"price": ap0, "quantity": aq0}]}

        tick = {
            "instrument_token": token,
            "last_price": ltp,
            "volume_traded": int(msg.get("vol_traded_today", msg.get("v", 0)) or 0),
            "oi": int(msg.get("oi", 0) or 0),
            "depth": depth,
        }
        if self.on_ticks:
            self.on_ticks(self, [tick])

    def connect(self, threaded=True):
        try:
            from fyers_apiv3.FyersWebsocket import data_ws
        except ImportError as exc:
            raise ImportError(
                "Install fyers-apiv3 (`pip install fyers-apiv3`) to stream live WebSocket ticks via Fyers."
            ) from exc

        def _on_open():
            self._connected = True
            if self.on_connect:
                self.on_connect(self, None)
            if self._subscribed_symbols:
                syms = list(self._subscribed_symbols)
                self._ws.subscribe(symbols=syms, data_type="SymbolUpdate")
                try:
                    self._ws.subscribe(symbols=syms, data_type="DepthUpdate")
                except Exception:
                    pass
                self._ws.keep_running()

        def _on_err(err):
            if self.on_error:
                self.on_error(self, 0, str(err))

        def _on_close(msg):
            self._connected = False
            if self.on_close:
                self.on_close(self, 0, str(msg))

        self._ws = data_ws.FyersDataSocket(
            access_token=f"{self.client_id}:{self.access_token}",
            log_path="",
            litemode=False,
            write_to_file=False,
            reconnect=True,
            on_connect=_on_open,
            on_close=_on_close,
            on_error=_on_err,
            on_message=self._handle_message,
        )
        if threaded:
            threading.Thread(target=self._ws.connect, daemon=True).start()
        else:
            self._ws.connect()

    def close(self):
        self._connected = False
        if self._ws:
            try:
                self._ws.close_connection()
            except Exception:
                pass
