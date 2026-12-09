"""
data_fetcher.py - Real-Time Tick Streamer & Options Orderflow Processor

Connects to Zerodha Kite WebSocket API (KiteTicker) in full mode.
- Ingests real-time ticks for NIFTY, BANKNIFTY, SENSEX (Spot, Futures, ATM +-10 Options).
- Reconstructs bid/ask aggressor orderflow (Lee-Ready algorithm).
- Computes delta volume and tracks 5 levels of market depth.
- Flushes tick batches asynchronously to local CSV storage (data/{index}/kite_ticks_{date}.csv).
- Broadcasts real-time tick events over WebSocket on ws://localhost:8765.
- Includes automated reconnection watchdog and end-of-day market-close auto-shutdown.
"""

import argparse
import time
import os
import sys
import traceback
import queue
import asyncio
import threading
import json
from datetime import datetime
import pandas as pd

try:
    import websockets
    from kiteconnect import KiteConnect, KiteTicker
except ImportError:
    print("Please install requirements: pip install kiteconnect websockets pandas")
    sys.exit(1)

import config
from fyers_client import FyersCompatClient, FyersCompatTicker

# ==========================================
# CONFIGURATION & ACCESS TOKEN
# ==========================================
BROKER_PROVIDER = getattr(config, "BROKER_PROVIDER", "kite").strip().lower()
KITE_API_KEY = config.KITE_API_KEY
KITE_ACCESS_TOKEN = config.get_access_token() if BROKER_PROVIDER == "kite" else ""
FYERS_CLIENT_ID = getattr(config, "FYERS_CLIENT_ID", "")
FYERS_ACCESS_TOKEN = config.get_fyers_access_token() if BROKER_PROVIDER == "fyers" else ""

OUTPUT_DIR = config.DATA_DIR
for idx in ["nifty", "banknifty", "sensex", "stocks"]:
    os.makedirs(os.path.join(OUTPUT_DIR, idx), exist_ok=True)

# ==========================================
# TICK BUFFER & STORAGE
# ==========================================
tick_buffer = []
BUFFER_LIMIT = 50
LAST_FLUSH_TIME = time.time()
LAST_TICK_TIME = time.time()
token_to_symbol = {}
token_to_index = {}  # Maps token -> "nifty", "banknifty", or "sensex"

# Keep track of previous ticks to calculate delta volume cleanly across restarts/gaps
prev_ticks = {}
ticks_lock = threading.Lock()
instruments_cache = {}
index_meta = {}
MAX_GAP_FOR_FLOW_SEC = 10.0

# CSV Writer Queue
csv_queue = queue.Queue()

# WebSocket clients
connected_clients = set()

def csv_writer_worker():
    """Background worker that flushes batches of ticks to partitioned CSV files."""
    while True:
        try:
            ticks_batch = csv_queue.get()
            if ticks_batch is None:
                break
                
            df = pd.DataFrame(ticks_batch)
            df['index_group'] = df['symbol'].apply(lambda s: 
                "sensex" if s.startswith("BSE:") or "SENSEX" in s else 
                "banknifty" if s == "NSE:NIFTY BANK" or s.startswith("BANKNIFTY") else 
                "nifty" if s == "NSE:NIFTY 50" or (s.startswith("NIFTY") and len(s) > 5 and s[5].isdigit()) else 
                "stocks"
            )
            
            for idx_group, group_df in df.groupby('index_group'):
                group_df = group_df.drop(columns=['index_group'])
                csv_file = os.path.join(OUTPUT_DIR, idx_group, f"kite_ticks_{datetime.now().strftime('%Y%m%d')}.csv")
                append = os.path.exists(csv_file)
                group_df.to_csv(csv_file, mode='a', header=not append, index=False)
                
            csv_queue.task_done()
        except Exception as e:
            print(f"Error writing to CSV: {e}")

# Start background CSV writer thread
csv_thread = threading.Thread(target=csv_writer_worker, daemon=True)
csv_thread.start()

def flush_buffer_to_csv():
    """Queues buffered ticks to the CSV worker thread."""
    global tick_buffer, LAST_FLUSH_TIME
    if not tick_buffer:
        return
    csv_queue.put(list(tick_buffer))
    tick_buffer.clear()
    LAST_FLUSH_TIME = time.time()

def broadcast_ticks(processed_ticks):
    """Broadcasts ticks to all connected frontend clients."""
    if not connected_clients:
        return
    try:
        message = json.dumps(processed_ticks)
        if loop and loop.is_running():
            clients_snapshot = list(connected_clients)
            if clients_snapshot:
                loop.call_soon_threadsafe(websockets.broadcast, clients_snapshot, message)
    except Exception:
        pass

async def ws_handler(websocket):
    """Handles WebSocket client connections."""
    connected_clients.add(websocket)
    now_str = datetime.now().strftime('%H:%M:%S')
    print(f"[{now_str}] Client connected to ws://{config.WS_HOST}:{config.WS_PORT}. Total clients: {len(connected_clients)}")
    try:
        await websocket.wait_closed()
    finally:
        connected_clients.discard(websocket)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Client disconnected. Total clients: {len(connected_clients)}")

loop = None

async def start_websocket_server():
    """Starts the internal WebSocket server for backend streaming."""
    global loop
    loop = asyncio.get_running_loop()
    print(f"Starting internal WebSocket Server on ws://{config.WS_HOST}:{config.WS_PORT} ...")
    async with websockets.serve(ws_handler, config.WS_HOST, config.WS_PORT, ping_interval=20, ping_timeout=20, max_size=None):
        await asyncio.Future()

def get_cached_instruments(kite, segment):
    if segment not in instruments_cache:
        instruments_cache[segment] = kite.instruments(segment)
    return instruments_cache[segment]

def reset_prev_tick_depths():
    """Clears stale depth snapshots on socket drop/reconnect while preserving monotonic volume baselines."""
    with ticks_lock:
        for entry in prev_ticks.values():
            entry['depth'] = None
            entry['ts'] = 0.0

def _process_single_tick(tick, now, now_epoch):
    """Sanitizes cumulative volume diffs against startup/blackout spikes and flattens 5-level depth."""
    token = tick['instrument_token']
    symbol = token_to_symbol.get(token, str(token))

    ltp = float(tick.get('last_price', 0) or 0)
    if ltp <= 0:
        return None

    volume = int(tick.get('volume_traded', 0) or 0)
    depth = tick.get('depth', {})

    tick_vol_diff = 0
    buy_vol = 0
    sell_vol = 0

    with ticks_lock:
        prev_entry = prev_ticks.get(token)
        if prev_entry is not None:
            prev_vol = prev_entry['volume']
            if volume < prev_vol:
                # Reject stale/out-of-order lower-volume tick from delayed stream
                return None

            vol_diff = volume - prev_vol
            dt_gap = now_epoch - prev_entry['ts'] if prev_entry['ts'] > 0 else float('inf')
            is_fut = 'FUT' in symbol
            is_gap_or_spike = (
                (dt_gap > MAX_GAP_FOR_FLOW_SEC)
                or (is_fut and vol_diff > 40000)
                or (is_fut and vol_diff > 25000 and dt_gap > 5.0)
                or ((not is_fut) and vol_diff > 1000000)
                or ((not is_fut) and vol_diff > 500000 and dt_gap > MAX_GAP_FOR_FLOW_SEC)
            )

            prev_depth = prev_entry.get('depth')
            if vol_diff > 0 and not is_gap_or_spike and prev_depth:
                tick_vol_diff = vol_diff
                prev_asks = prev_depth.get('sell', [])
                prev_bids = prev_depth.get('buy', [])

                best_ask = prev_asks[0]['price'] if prev_asks and prev_asks[0].get('price', 0) > 0 else float('inf')
                best_bid = prev_bids[0]['price'] if prev_bids and prev_bids[0].get('price', 0) > 0 else 0

                if ltp >= best_ask:
                    buy_vol = vol_diff
                elif ltp <= best_bid:
                    sell_vol = vol_diff

        # First tick on startup/restart sets baseline only (tick_vol_diff = 0)
        prev_ticks[token] = {
            'volume': volume,
            'depth': depth,
            'ts': now_epoch,
            'ltp': ltp,
        }

    depth_data = {}
    for i in range(5):
        buy_level = depth.get('buy', [])[i] if i < len(depth.get('buy', [])) else {}
        sell_level = depth.get('sell', [])[i] if i < len(depth.get('sell', [])) else {}

        depth_data[f'bid_price_{i}'] = float(buy_level.get('price', 0.0))
        depth_data[f'bid_qty_{i}'] = int(buy_level.get('quantity', 0))
        depth_data[f'ask_price_{i}'] = float(sell_level.get('price', 0.0))
        depth_data[f'ask_qty_{i}'] = int(sell_level.get('quantity', 0))

    return {
        'timestamp': now.strftime('%Y-%m-%d %H:%M:%S.%f'),
        'symbol': symbol,
        'ltp': ltp,
        'volume': volume,
        'oi': tick.get('oi', 0),
        'tick_vol_diff': tick_vol_diff,
        'buy_vol': buy_vol,
        'sell_vol': sell_vol,
        **depth_data
    }

def on_ticks(ws, ticks):
    """Callback fired on every incoming Kite WebSocket tick."""
    global LAST_TICK_TIME
    try:
        now = datetime.now()
        now_epoch = time.time()
        processed_ticks = []
        for tick in ticks:
            tick_dict = _process_single_tick(tick, now, now_epoch)
            if tick_dict is not None:
                tick_buffer.append(tick_dict)
                processed_ticks.append(tick_dict)

        if processed_ticks:
            LAST_TICK_TIME = now_epoch
            broadcast_ticks(processed_ticks)

        if len(tick_buffer) >= BUFFER_LIMIT or (time.time() - LAST_FLUSH_TIME >= 1.5 and tick_buffer):
            flush_buffer_to_csv()

    except Exception as e:
        print(f"Error parsing tick: {e}")
        traceback.print_exc()

def on_connect(ws, response):
    global LAST_TICK_TIME
    LAST_TICK_TIME = time.time()
    now_str = datetime.now().strftime('%H:%M:%S')
    print(f"[{now_str}] Connected to Kite WebSocket!")
    tokens = list(token_to_symbol.keys())
    if tokens:
        ws.subscribe(tokens)
        ws.set_mode(ws.MODE_FULL, tokens)
        print(f"Subscribed to {len(tokens)} instruments in MODE_FULL.")

def on_error(ws, code, reason):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Kite WebSocket Error: {code} - {reason}")

def on_reconnect(ws, attempts_count):
    reset_prev_tick_depths()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Reconnecting to Kite WebSocket (Attempt #{attempts_count})...")

def on_noreconnect(ws):
    reset_prev_tick_depths()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] WARNING: Maximum reconnection attempts reached.")

def on_close(ws, code, reason):
    reset_prev_tick_depths()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Kite WebSocket closed: {code} - {reason}")
    flush_buffer_to_csv()

def get_nearest_future(kite, index_cfg):
    """Finds the current active monthly futures contract."""
    try:
        instruments = get_cached_instruments(kite, index_cfg["segment"])
        futs = [inst for inst in instruments if inst['name'] == index_cfg["name"] and inst['segment'] == index_cfg["fut_segment"]]
        if not futs:
            return None

        futs.sort(key=lambda x: x['expiry'])
        today = datetime.now().date()
        valid_futs = [inst for inst in futs if inst['expiry'] >= today]
        return valid_futs[0] if valid_futs else None
    except Exception as e:
        print(f"Error fetching nearest future: {e}")
        return None

def get_expiry_and_atm(kite, index_cfg):
    """Calculates dynamic ATM strike based on live spot quote (with pre-open/retry fallback)."""
    instruments = get_cached_instruments(kite, index_cfg["segment"])
    options = [inst for inst in instruments if inst['name'] == index_cfg["name"] and inst['segment'] == index_cfg["opt_segment"]]

    if not options:
        return None, None, []

    options.sort(key=lambda x: x['expiry'])
    today = datetime.now().date()
    valid_expiries = sorted(list(set([inst['expiry'] for inst in options if inst['expiry'] >= today])))
    if not valid_expiries:
        return None, None, []

    next_expiry = valid_expiries[0]
    expiry_options = [inst for inst in options if inst['expiry'] == next_expiry]

    spot_segment, spot_symbol = index_cfg["spot"].split(":")
    spot_instruments = get_cached_instruments(kite, spot_segment)
    spot_inst = next((inst for inst in spot_instruments if inst['tradingsymbol'] == spot_symbol or inst.get('name') == spot_symbol), None)

    ltp = 0
    if spot_inst:
        for attempt in range(3):
            try:
                quote = kite.quote([index_cfg["spot"]])
                ltp = float(quote.get(index_cfg["spot"], {}).get("last_price", 0) or 0)
                if ltp <= 0:
                    ohlc_q = kite.ohlc([index_cfg["spot"]]).get(index_cfg["spot"], {})
                    ltp = float(ohlc_q.get("last_price") or ohlc_q.get("ohlc", {}).get("close", 0) or 0)
                if ltp > 0:
                    break
            except Exception as ex:
                print(f"Quote attempt {attempt + 1} failed for {index_cfg['spot']}: {ex}")
            time.sleep(1.5)

    if ltp <= 0:
        print(f"Could not fetch {index_cfg['spot']} Spot LTP.")
        return next_expiry, 0, expiry_options

    step = index_cfg["step"]
    atm_strike = round(ltp / step) * step
    return next_expiry, atm_strike, expiry_options

def main():
    parser = argparse.ArgumentParser(description="Live Tick & Orderflow Streamer (Kite / Fyers)")
    parser.add_argument("--broker", choices=["kite", "fyers"], default=BROKER_PROVIDER)
    args = parser.parse_args()
    provider = args.broker

    # Terminate any duplicate data_fetcher instances to release local ports
    try:
        import psutil
        curr_proc = psutil.Process()
        ignore_pids = {curr_proc.pid} | {p.pid for p in curr_proc.parents()}
        for p in psutil.process_iter(['pid', 'name', 'cmdline']):
            if p.info['pid'] not in ignore_pids and p.info['name'] and 'python' in p.info['name'].lower() and p.info['cmdline']:
                if any(os.path.basename(str(arg)).lower() == 'data_fetcher.py' for arg in p.info['cmdline']):
                    print(f"Terminating duplicate data_fetcher process (PID {p.info['pid']})...")
                    p.terminate()
                    p.wait(timeout=3)
        time.sleep(1)
    except Exception:
        pass

    if provider == "fyers":
        fyers_token = FYERS_ACCESS_TOKEN or config.get_fyers_access_token()
        if not fyers_token:
            print("\n[-] No valid Fyers access token found!")
            print("[-] Please run 'python update_token.py --broker fyers' first to authenticate.\n")
            sys.exit(1)
        print("Initializing Fyers API v3...")
        kite = FyersCompatClient(client_id=FYERS_CLIENT_ID, access_token=fyers_token)
    else:
        kite_token = KITE_ACCESS_TOKEN or config.get_access_token()
        if not kite_token:
            print("\n[-] No valid Kite access token found!")
            print("[-] Please run 'python update_token.py' first to authenticate.\n")
            sys.exit(1)
        print("Initializing Kite API...")
        kite = KiteConnect(api_key=KITE_API_KEY)
        kite.set_access_token(kite_token)

    try:
        profile = kite.profile()
        print(f"Logged in as {profile.get('user_name', 'Unknown')} ({profile.get('user_id', '')}) [{provider.upper()}]")
    except Exception as e:
        print(f"Failed to authenticate with {provider.upper()}: {e}")
        print(f"Please run 'python update_token.py --broker {provider}' to generate a fresh token.")
        return

    indices = {
        "nifty": {"segment": "NFO", "opt_segment": "NFO-OPT", "fut_segment": "NFO-FUT", "name": "NIFTY", "spot": "NSE:NIFTY 50", "step": 50, "strike_range": 10},
        "banknifty": {"segment": "NFO", "opt_segment": "NFO-OPT", "fut_segment": "NFO-FUT", "name": "BANKNIFTY", "spot": "NSE:NIFTY BANK", "step": 100, "strike_range": 15},
        "sensex": {"segment": "BFO", "opt_segment": "BFO-OPT", "fut_segment": "BFO-FUT", "name": "SENSEX", "spot": "BSE:SENSEX", "step": 100, "strike_range": 15}
    }
    
    for idx_key, cfg in indices.items():
        print(f"Fetching {idx_key.upper()} expiries and ATM...")
        next_expiry, atm_strike, expiry_options = get_expiry_and_atm(kite, cfg)
        
        if not atm_strike:
            print(f"Failed to determine ATM strike for {idx_key}.")
            continue
            
        print(f"{idx_key.upper()} -> Expiry: {next_expiry} | ATM Strike: {atm_strike}")
        
        r = cfg.get("strike_range", 10)
        target_strikes = [atm_strike + (i * cfg["step"]) for i in range(-r, r + 1)]
        target_instruments = [inst for inst in expiry_options if inst['strike'] in target_strikes]
        
        fut_inst = get_nearest_future(kite, cfg)
        if fut_inst:
            target_instruments.append(fut_inst)
            print(f"{idx_key.upper()} -> Future: {fut_inst['tradingsymbol']}")
            
        for inst in target_instruments:
            token_to_symbol[inst['instrument_token']] = inst['tradingsymbol']
            token_to_index[inst['instrument_token']] = idx_key
            
        spot_segment, spot_symbol = cfg["spot"].split(":")
        spot_instruments = get_cached_instruments(kite, spot_segment)
        spot_inst = next((inst for inst in spot_instruments if inst['tradingsymbol'] == spot_symbol or inst.get('name') == spot_symbol), None)
        spot_token = None
        if spot_inst:
            spot_token = spot_inst['instrument_token']
            token_to_symbol[spot_token] = cfg["spot"]
            token_to_index[spot_token] = idx_key
            print(f"{idx_key.upper()} -> Subscribed to Spot Underlying ({cfg['spot']})")

        index_meta[idx_key] = {
            "cfg": cfg,
            "expiry_options": expiry_options,
            "atm_strike": atm_strike,
            "spot_token": spot_token,
            "subscribed_strikes": set(target_strikes),
        }

    print(f"Found {len(token_to_symbol)} Total Instruments. Subscribing to {provider.upper()} Live Stream...")

    if provider == "fyers":
        kws = FyersCompatTicker(kite, FYERS_CLIENT_ID, config.get_fyers_access_token())
    else:
        kws = KiteTicker(KITE_API_KEY, config.get_access_token(), reconnect=True, reconnect_max_tries=300, reconnect_max_delay=30)
    kws.on_ticks = on_ticks
    kws.on_connect = on_connect
    kws.on_close = on_close
    kws.on_error = on_error
    kws.on_reconnect = on_reconnect
    kws.on_noreconnect = on_noreconnect

    started_before_close = datetime.now() < datetime.now().replace(hour=15, minute=30, second=0, microsecond=0)

    def _force_clean_reconnect():
        """Closes any stalled/retrying KiteTicker factory cleanly before reconnecting so duplicate WS streams cannot spawn."""
        reset_prev_tick_depths()
        try:
            kws.close()
        except Exception:
            pass
        try:
            from twisted.internet import reactor
            if getattr(kws, 'ws', None) and getattr(kws.ws, 'transport', None):
                reactor.callFromThread(kws.ws.transport.abortConnection)
        except Exception:
            pass
        time.sleep(1.5)
        kws.connect(threaded=True)

    def _expand_dynamic_strikes():
        """Subscribes newly in-range strikes if Spot drifts >= 3 steps from subscribed ATM center."""
        if not kws.is_connected():
            return
        new_tokens = []
        for idx_key, meta in index_meta.items():
            spot_token = meta.get("spot_token")
            if not spot_token:
                continue
            with ticks_lock:
                spot_entry = prev_ticks.get(spot_token)
                live_spot = spot_entry.get("ltp", 0) if spot_entry else 0
            if live_spot <= 0:
                continue
            cfg = meta["cfg"]
            step = cfg["step"]
            if abs(live_spot - meta["atm_strike"]) >= (3 * step):
                new_atm = round(live_spot / step) * step
                r_span = cfg.get("strike_range", 10)
                desired = set(new_atm + (i * step) for i in range(-r_span, r_span + 1))
                missing = desired - meta["subscribed_strikes"]
                if missing:
                    for inst in meta["expiry_options"]:
                        if inst['strike'] in missing:
                            tok = inst['instrument_token']
                            token_to_symbol[tok] = inst['tradingsymbol']
                            token_to_index[tok] = idx_key
                            new_tokens.append(tok)
                    meta["subscribed_strikes"].update(missing)
                meta["atm_strike"] = new_atm
        if new_tokens:
            kws.subscribe(new_tokens)
            kws.set_mode(kws.MODE_FULL, new_tokens)
            print(f"[Watchdog] Dynamically subscribed {len(new_tokens)} new strike instruments for ATM shift.")

    def watchdog_worker():
        """Monitors connection health every 10s during market hours (09:15 to 15:30), prevents half-open stalls, and auto-exits at 15:35."""
        print("[Watchdog] Market-hours health monitor thread started.")
        last_resubscribe_ts = 0.0
        last_reconnect_ts = 0.0
        time.sleep(20)
        while True:
            try:
                now = datetime.now()
                now_epoch = time.time()
                market_open = now.replace(hour=9, minute=15, second=0, microsecond=0)
                market_close = now.replace(hour=15, minute=30, second=0, microsecond=0)
                market_shutdown = now.replace(hour=15, minute=35, second=0, microsecond=0)

                if started_before_close and now >= market_shutdown:
                    print(f"[{now.strftime('%H:%M:%S')}] [Watchdog] Market closed. Flushing buffer and exiting cleanly...")
                    flush_buffer_to_csv()
                    time.sleep(2)
                    try:
                        kws.close()
                    except Exception:
                        pass
                    os._exit(0)

                if market_open <= now <= market_close:
                    elapsed_since_tick = now_epoch - LAST_TICK_TIME

                    if not kws.is_connected() or elapsed_since_tick > 30.0:
                        if now_epoch - last_reconnect_ts >= 25.0:
                            reason = "disconnected" if not kws.is_connected() else f"stalled {int(elapsed_since_tick)}s"
                            print(f"[{now.strftime('%H:%M:%S')}] [Watchdog] Kite WebSocket {reason}! Performing clean close + reconnect...")
                            last_reconnect_ts = now_epoch
                            try:
                                _force_clean_reconnect()
                            except Exception as ex:
                                print(f"[Watchdog] Clean reconnect error: {ex}")
                    elif elapsed_since_tick > 15.0 and (now_epoch - last_resubscribe_ts >= 15.0):
                        last_resubscribe_ts = now_epoch
                        print(f"[{now.strftime('%H:%M:%S')}] [Watchdog] No ticks received for {int(elapsed_since_tick)}s. Re-subscribing...")
                        tokens = list(token_to_symbol.keys())
                        if tokens:
                            try:
                                kws.subscribe(tokens)
                                kws.set_mode(kws.MODE_FULL, tokens)
                            except Exception as ex:
                                print(f"[Watchdog] Subscription error: {ex}")
                    else:
                        try:
                            _expand_dynamic_strikes()
                        except Exception as ex:
                            print(f"[Watchdog] Dynamic strike check error: {ex}")
                time.sleep(10)
            except Exception:
                time.sleep(10)

    threading.Thread(target=watchdog_worker, daemon=True).start()

    try:
        kws.connect(threaded=True)
        asyncio.run(start_websocket_server())
    except KeyboardInterrupt:
        print("Stopping feed...")
        flush_buffer_to_csv()
        kws.close()
        print("Exiting.")

if __name__ == "__main__":
    main()

