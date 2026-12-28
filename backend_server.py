import json
import glob
import os
import re
import time
import numpy as np
import pandas as pd
from flask import Flask, jsonify, render_template, Response
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import plotly.utils
import sys
from datetime import datetime, timedelta
import threading
import asyncio
import websockets
try:
    from kiteconnect import KiteConnect
except ImportError:
    print("Please install kiteconnect: pip install kiteconnect")
    exit(1)

import queue

# SMC & Orderflow Indicators Engine
from smc_orderflow_indicators import (
    detect_swings, detect_structure_bos_choch, detect_fvg,
    detect_order_blocks, detect_liquidity_sweeps,
    detect_cvd_divergence, align_multi_timeframes
)
from nse_participant_oi import get_participant_oi_summary

LIVE_TICKS = {}
tick_queue = queue.Queue()
LAST_WS_VOL = {}
LAST_WS_TS = {}
ws_state_lock = threading.Lock()

def sanitize_raw_tick_df(df_chunk):
    """Removes stale lower-volume ticks from overlapping WS streams and zeroes blackout reconnect spikes."""
    if df_chunk is None or df_chunk.empty or 'volume' not in df_chunk.columns or 'symbol' not in df_chunk.columns:
        return df_chunk
    df_chunk = df_chunk.sort_values('timestamp')
    df_chunk['volume'] = pd.to_numeric(df_chunk['volume'], errors='coerce').fillna(0)
    cummax_vol = df_chunk.groupby('symbol', sort=False)['volume'].cummax()
    df_chunk = df_chunk[df_chunk['volume'] >= cummax_vol].copy()
    if df_chunk.empty:
        return df_chunk
    clean_diff = df_chunk.groupby('symbol', sort=False)['volume'].diff().fillna(0).clip(lower=0)
    dt_gap = df_chunk.groupby('symbol', sort=False)['timestamp'].diff().dt.total_seconds().fillna(0)
    is_fut = df_chunk['symbol'].astype(str).str.contains('FUT', na=False)
    is_spike = (
        (is_fut & (clean_diff > 40000))
        | (is_fut & (clean_diff > 25000) & (dt_gap > 5.0))
        | ((~is_fut) & (clean_diff > 1000000))
        | ((~is_fut) & (clean_diff > 500000) & (dt_gap > 10.0))
    )
    if 'buy_vol' in df_chunk.columns:
        orig_buy = pd.to_numeric(df_chunk['buy_vol'], errors='coerce').fillna(0) > 0
        df_chunk['buy_vol'] = np.where((~is_spike) & orig_buy, clean_diff, 0).astype(np.int64)
    if 'sell_vol' in df_chunk.columns:
        orig_sell = pd.to_numeric(df_chunk['sell_vol'], errors='coerce').fillna(0) > 0
        df_chunk['sell_vol'] = np.where((~is_spike) & orig_sell, clean_diff, 0).astype(np.int64)
    if 'tick_vol_diff' in df_chunk.columns:
        df_chunk['tick_vol_diff'] = clean_diff.astype(np.int64)
    return df_chunk

def ws_worker_thread():
    while True:
        try:
            msg = tick_queue.get()
            ticks = json.loads(msg)
            now_epoch = time.time()
            for t in ticks:
                sym = t['symbol']
                vol = int(t.get('volume', 0) or 0)
                with ws_state_lock:
                    prev_v = LAST_WS_VOL.get(sym)
                    prev_ts = LAST_WS_TS.get(sym, now_epoch)
                    if prev_v is not None:
                        if vol < prev_v:
                            continue
                        clean_diff = vol - prev_v
                        dt_gap = now_epoch - prev_ts
                        is_fut = 'FUT' in sym
                        is_spike = (
                            (is_fut and clean_diff > 40000)
                            or (is_fut and clean_diff > 25000 and dt_gap > 5.0)
                            or ((not is_fut) and clean_diff > 1000000)
                            or ((not is_fut) and clean_diff > 500000 and dt_gap > 10.0)
                        )
                        if is_spike or clean_diff <= 0:
                            t['buy_vol'] = 0
                            t['sell_vol'] = 0
                        else:
                            t['buy_vol'] = clean_diff if (t.get('buy_vol', 0) or 0) > 0 else 0
                            t['sell_vol'] = clean_diff if (t.get('sell_vol', 0) or 0) > 0 else 0
                        t['tick_vol_diff'] = clean_diff
                    LAST_WS_VOL[sym] = vol
                    LAST_WS_TS[sym] = now_epoch

                idx = "sensex" if "SENSEX" in sym or sym.startswith("BSE:") else "banknifty" if "BANK" in sym else "nifty" if "NIFTY" in sym else "stocks"
                if idx not in LIVE_TICKS:
                    LIVE_TICKS[idx] = []
                LIVE_TICKS[idx].append(t)
            tick_queue.task_done()
        except Exception as e:
            print(f"Backend Server Worker Error: {e}")

threading.Thread(target=ws_worker_thread, daemon=True).start()

LIVE_WS_CONNECTED = False
LAST_LIVE_TICK_TIME = None

def ws_listener_thread():
    global LIVE_WS_CONNECTED
    async def listen():
        global LIVE_WS_CONNECTED
        uri = f"ws://{getattr(user_config, 'WS_HOST', 'localhost')}:{getattr(user_config, 'WS_PORT', 8765)}"
        while True:
            try:
                async with websockets.connect(uri, ping_interval=None, ping_timeout=None, max_size=None) as ws:
                    LIVE_WS_CONNECTED = True
                    print(f"[Live WS] Connected to Live Tick Feed on {uri}!")
                    while True:
                        msg = await ws.recv()
                        tick_queue.put(msg)
            except Exception as e:
                LIVE_WS_CONNECTED = False
                print(f"Backend Server WS Error: {e}, retrying in 5s (serving cached/historical data)...")
                await asyncio.sleep(5)
    
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(listen())

threading.Thread(target=ws_listener_thread, daemon=True).start()

app = Flask(__name__)

# Initialize Kite & Configuration
import config as user_config
from fyers_client import FyersCompatClient

BROKER_PROVIDER = getattr(user_config, "BROKER_PROVIDER", "kite").strip().lower()
KITE_API_KEY = getattr(user_config, "KITE_API_KEY", "")
KITE_ACCESS_TOKEN = user_config.get_access_token() if hasattr(user_config, "get_access_token") else getattr(user_config, "KITE_ACCESS_TOKEN", "")
FYERS_CLIENT_ID = getattr(user_config, "FYERS_CLIENT_ID", "")
FYERS_ACCESS_TOKEN = user_config.get_fyers_access_token() if hasattr(user_config, "get_fyers_access_token") else getattr(user_config, "FYERS_ACCESS_TOKEN", "")

if BROKER_PROVIDER == "fyers":
    kite = FyersCompatClient(client_id=FYERS_CLIENT_ID, access_token=FYERS_ACCESS_TOKEN)
else:
    kite = KiteConnect(api_key=KITE_API_KEY)
    if KITE_ACCESS_TOKEN:
        kite.set_access_token(KITE_ACCESS_TOKEN)

DATA_DIR = getattr(user_config, "DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
CACHE_DIR = getattr(user_config, "CACHE_DIR", os.path.join(DATA_DIR, "cache"))
os.makedirs(CACHE_DIR, exist_ok=True)

SYMBOL_TO_TOKEN = {}

def refresh_instrument_map():
    global SYMBOL_TO_TOKEN
    today_str = pd.Timestamp.now().strftime("%Y%m%d")
    cache_name = f"instruments_map_{today_str}.pkl" if BROKER_PROVIDER == "kite" else f"instruments_map_{BROKER_PROVIDER}_{today_str}.pkl"
    cache_file = os.path.join(CACHE_DIR, cache_name)
    if os.path.exists(cache_file):
        try:
            with open(cache_file, "rb") as f:
                import pickle
                SYMBOL_TO_TOKEN = pickle.load(f)
            print(f"[Instruments] Loaded {len(SYMBOL_TO_TOKEN)} instruments from disk cache ({cache_file}).")
            return
        except Exception:
            pass
    try:
        print("Fetching instruments from Kite...")
        nfo = kite.instruments("NFO")
        bfo = kite.instruments("BFO")
        nse = kite.instruments("NSE")
        bse = kite.instruments("BSE")
        
        all_inst = nfo + bfo + nse + bse
        for inst in all_inst:
            ts = inst['tradingsymbol']
            exch_ts = f"{inst['exchange']}:{ts}"
            SYMBOL_TO_TOKEN[ts] = inst['instrument_token']
            SYMBOL_TO_TOKEN[exch_ts] = inst['instrument_token']
            if inst.get('name'):
                SYMBOL_TO_TOKEN[f"{inst['exchange']}:{inst['name']}"] = inst['instrument_token']
        print(f"Loaded {len(SYMBOL_TO_TOKEN)} instruments.")
        try:
            with open(cache_file, "wb") as f:
                import pickle
                pickle.dump(SYMBOL_TO_TOKEN, f)
        except Exception:
            pass
    except Exception as e:
        print(f"Failed to fetch instruments: {e}")

refresh_instrument_map()

HISTORICAL_LEVELS_CACHE = {}
LAST_CACHE_DATE = None

MULTI_DAY_MP_CACHE = {}
LAST_MP_CACHE_DATE = None

def get_multi_day_mp_levels(index_name, symbol):
    global MULTI_DAY_MP_CACHE, LAST_MP_CACHE_DATE, SYMBOL_TO_TOKEN
    today_str = pd.Timestamp.now().strftime("%Y%m%d")
    
    if LAST_MP_CACHE_DATE == today_str and symbol in MULTI_DAY_MP_CACHE.get(index_name, {}):
        return MULTI_DAY_MP_CACHE[index_name][symbol]
        
    token = SYMBOL_TO_TOKEN.get(symbol)
    if not token:
        clean_name = symbol.split(":")[-1].replace(" ", "").lower()
        for sym, t in SYMBOL_TO_TOKEN.items():
            if clean_name in sym.replace(" ", "").lower():
                token = t
                break
    if not token:
        return None, None, None

    try:
        to_date = datetime.now()
        from_date = to_date - timedelta(days=7) # covers weekends
        hist = kite.historical_data(token, from_date.strftime("%Y-%m-%d"), to_date.strftime("%Y-%m-%d %H:%M:%S"), "15minute")
        if not hist:
            return None, None, None
            
        sym_df = pd.DataFrame(hist)
        
        price_range = float(sym_df['high'].max() - sym_df['low'].min())
        TICK_SIZE = max(0.05, price_range / 100)
        TICK_SIZE = round(TICK_SIZE / 0.05) * 0.05
        if TICK_SIZE == 0: TICK_SIZE = 0.05
        
        # Use typical price to distribute volume
        sym_df['typical_price'] = (sym_df['high'] + sym_df['low'] + sym_df['close']) / 3
        sym_df['price_level'] = round(sym_df['typical_price'] / TICK_SIZE) * TICK_SIZE
        
        vol_profile = sym_df.groupby('price_level')['volume'].sum().reset_index()
        vol_profile.rename(columns={'volume': 'total_vol'}, inplace=True)
        
        if vol_profile.empty:
            return None, None, None
            
        poc_row = vol_profile.loc[vol_profile['total_vol'].idxmax()]
        poc_price = poc_row['price_level']
        
        total_day_vol = vol_profile['total_vol'].sum()
        target_va_vol = total_day_vol * 0.70
        
        vp_sorted = vol_profile.sort_values('total_vol', ascending=False)
        va_vol = 0
        va_prices = []
        for _, row in vp_sorted.iterrows():
            va_vol += row['total_vol']
            va_prices.append(row['price_level'])
            if va_vol >= target_va_vol:
                break
                
        va_high = max(va_prices) if va_prices else poc_price
        va_low = min(va_prices) if va_prices else poc_price
        
        if index_name not in MULTI_DAY_MP_CACHE:
            MULTI_DAY_MP_CACHE[index_name] = {}
            
        MULTI_DAY_MP_CACHE[index_name][symbol] = (poc_price, va_high, va_low)
        LAST_MP_CACHE_DATE = today_str
        
        return poc_price, va_high, va_low
    except Exception as e:
        print(f"Error fetching MP levels: {e}")
        return None, None, None

def get_historical_levels(index_name, symbol):
    global HISTORICAL_LEVELS_CACHE, LAST_CACHE_DATE, SYMBOL_TO_TOKEN
    today_str = pd.Timestamp.now().strftime("%Y%m%d")
    
    if LAST_CACHE_DATE == today_str and symbol in HISTORICAL_LEVELS_CACHE.get(index_name, {}):
        return HISTORICAL_LEVELS_CACHE[index_name][symbol]
        
    token = SYMBOL_TO_TOKEN.get(symbol)
    if not token:
        return None, None, None, None
        
    try:
        to_date = datetime.now() - timedelta(days=1)
        from_date = to_date - timedelta(days=10) # Get enough days to filter out weekends
        
        hist_data = kite.historical_data(token, from_date.strftime("%Y-%m-%d"), to_date.strftime("%Y-%m-%d"), "day")
        if not hist_data:
            return None, None, None, None
            
        target_data = hist_data[-5:]
        if not target_data:
            return None, None, None, None
            
        pdl = target_data[-1]['low']
        pdh = target_data[-1]['high']
        pwl = min([d['low'] for d in target_data])
        pwh = max([d['high'] for d in target_data])
        
        if index_name not in HISTORICAL_LEVELS_CACHE:
            HISTORICAL_LEVELS_CACHE[index_name] = {}
            
        HISTORICAL_LEVELS_CACHE[index_name][symbol] = (pdl, pdh, pwl, pwh)
        LAST_CACHE_DATE = today_str
        
        return pdl, pdh, pwl, pwh
        
    except Exception as e:
        print(f"Error fetching historical data for {symbol}: {e}")
        return None, None, None, None

HISTORICAL_SMC_CACHE = {}
LAST_SMC_CACHE_DATE = None

def get_historical_smc_order_blocks_data(symbol):
    global HISTORICAL_SMC_CACHE, LAST_SMC_CACHE_DATE, SYMBOL_TO_TOKEN
    today_str = pd.Timestamp.now().strftime("%Y%m%d")
    
    if LAST_SMC_CACHE_DATE == today_str and symbol in HISTORICAL_SMC_CACHE:
        return HISTORICAL_SMC_CACHE[symbol]
        
    token = SYMBOL_TO_TOKEN.get(symbol)
    if not token:
        return [], [], []
        
    try:
        to_date = datetime.now()
        from_date = to_date - timedelta(days=5) # 5 days to cover weekends
        
        hist_data = kite.historical_data(token, from_date.strftime("%Y-%m-%d"), to_date.strftime("%Y-%m-%d"), "5minute")
        if not hist_data:
            return [], [], []
            
        df = pd.DataFrame(hist_data)
        df['date'] = pd.to_datetime(df['date']).dt.tz_localize(None)
        df.set_index('date', inplace=True)
        
        bullish_obs, bearish_obs, indices = get_smc_order_blocks(df, k=2, lookahead=5)
        
        HISTORICAL_SMC_CACHE[symbol] = (bullish_obs, bearish_obs, indices)
        LAST_SMC_CACHE_DATE = today_str
        
        return bullish_obs, bearish_obs, indices
        
    except Exception as e:
        print(f"Error fetching 5min historical data for {symbol}: {e}")
        return [], [], []

TICK_DATA_CACHE = {}
cache_lock = threading.Lock()

def backfill_missing_morning_data(df):
    try:
        first_tick = df['timestamp'].min()
        if pd.isna(first_tick): return df
        
        today_915 = first_tick.replace(hour=9, minute=15, second=0, microsecond=0)
        
        if first_tick > today_915 + pd.Timedelta(minutes=5):
            print(f"Backfilling morning data from 09:15 to {first_tick.strftime('%H:%M')}...")
            symbols = df['symbol'].unique()
            backfill_dfs = []
            
            for sym in symbols:
                token = SYMBOL_TO_TOKEN.get(sym)
                if not token:
                    continue
                try:
                    hist = kite.historical_data(token, today_915.strftime("%Y-%m-%d %H:%M:%S"), first_tick.strftime("%Y-%m-%d %H:%M:%S"), "minute", oi=True)
                    if hist:
                        hdf = pd.DataFrame(hist)
                        hdf.rename(columns={'date': 'timestamp', 'close': 'ltp'}, inplace=True)
                        hdf['symbol'] = sym
                        if 'oi' in hdf.columns:
                            nz_hdf = pd.to_numeric(hdf['oi'], errors='coerce').replace(0, np.nan).dropna()
                            hdf['open_oi'] = float(nz_hdf.iloc[0]) if not nz_hdf.empty else np.nan
                        backfill_dfs.append(hdf)
                except Exception as e:
                    print(f"Failed to backfill {sym}: {e}")
                    
            if backfill_dfs:
                combined_backfill = pd.concat(backfill_dfs, ignore_index=True)
                
                # Ensure all timestamps are tz-naive to prevent sorting errors
                combined_backfill['timestamp'] = pd.to_datetime(combined_backfill['timestamp'], format='mixed')
                if combined_backfill['timestamp'].dt.tz is not None:
                    combined_backfill['timestamp'] = combined_backfill['timestamp'].dt.tz_localize(None)
                    
                if df['timestamp'].dt.tz is not None:
                    df['timestamp'] = df['timestamp'].dt.tz_localize(None)
                
                for col in df.columns:
                    if col not in combined_backfill.columns:
                        combined_backfill[col] = 0
                
                df = pd.concat([combined_backfill, df], ignore_index=True)
                df.sort_values('timestamp', inplace=True)
                print("Morning backfill complete.")
    except Exception as e:
        print(f"Error in backfilling: {e}")
    return df

HISTORICAL_TICK_CACHE = {}
historical_cache_lock = threading.Lock()
CACHE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cache")
os.makedirs(CACHE_DIR, exist_ok=True)

def load_multi_day_tick_data(index_name, days=10):
    r"""
    Loads multi-day historical spot and option ticks from historical database (if available).
    Computes aggressive buy/sell volumes, tracks open interest, dynamically selects ATM +-3 option strikes,
    and caches pre-resampled 1-minute bars locally to ensure lightning-fast sub-50ms subsequent loads.
    """
    global HISTORICAL_TICK_CACHE, historical_cache_lock
    idx_lower = index_name.lower()
    cache_key = f"{idx_lower}_{days}"
    
    with historical_cache_lock:
        if cache_key in HISTORICAL_TICK_CACHE:
            return HISTORICAL_TICK_CACHE[cache_key]

    base_dir = getattr(user_config, "HISTORICAL_DATA_DIR", "")
    if not base_dir or not os.path.exists(base_dir):
        sample_fallback = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sample_data", "tick_vps")
        if os.path.exists(sample_fallback):
            base_dir = sample_fallback
        else:
            return None

    # Get available sorted dates
    dates = sorted([d for d in os.listdir(base_dir) if re.match(r'^\d{4}-\d{2}-\d{2}$', d)])
    if not dates:
        return None

    target_dates = dates[-days:]
    
    idx_folder = "NIFTY" if idx_lower == "nifty" else "BANKNIFTY" if idx_lower == "banknifty" else "SENSEX"
    spot_symbol = "NSE:NIFTY 50" if idx_lower == "nifty" else "NSE:NIFTY BANK" if idx_lower == "banknifty" else "BSE:SENSEX"
    step = 50 if idx_lower == "nifty" else 100

    day_dfs = []
    for d in target_dates:
        index_dir = os.path.join(base_dir, d, idx_folder)
        disk_cache_file = os.path.join(CACHE_DIR, f"{idx_lower}_{d}.pkl")
        if os.path.exists(disk_cache_file):
            try:
                cached_day = pd.read_pickle(disk_cache_file)
                if cached_day is not None and not cached_day.empty:
                    if cached_day['symbol'].nunique() > 1 and 'buy_vol' in cached_day.columns and ('oi' in cached_day.columns and cached_day['oi'].sum() > 0):
                        # Validate that Futures data is present AND matches date d
                        needs_fut_load = False
                        if not any('FUT' in str(s) for s in cached_day['symbol'].unique()):
                            needs_fut_load = True
                        else:
                            fut_mask = cached_day['symbol'].str.contains('FUT', regex=True, na=False)
                            fut_sample = cached_day.loc[fut_mask, 'timestamp']
                            if not fut_sample.empty:
                                fut_date_str = fut_sample.iloc[0].strftime('%Y-%m-%d')
                                if fut_date_str != d:
                                    # Strip stale/wrong date FUT data
                                    cached_day = cached_day[~fut_mask].copy()
                                    needs_fut_load = True
                            else:
                                needs_fut_load = True

                        if needs_fut_load:
                            fut_files = sorted(glob.glob(os.path.join(index_dir, "*FUT*.csv.gz")))
                            if fut_files:
                                try:
                                    f_fut = fut_files[0]
                                    odf_fut = pd.read_csv(f_fut, usecols=['timestamp', 'last_price', 'volume', 'buy_quantity', 'sell_quantity', 'oi'])
                                    odf_fut.rename(columns={'last_price': 'ltp', 'buy_quantity': 'buy_vol', 'sell_quantity': 'sell_vol'}, inplace=True)
                                    odf_fut['timestamp'] = pd.to_datetime(odf_fut['timestamp'], format='mixed', errors='coerce').dt.tz_localize(None)
                                    odf_fut.dropna(subset=['timestamp'], inplace=True)
                                    odf_fut.set_index('timestamp', inplace=True)
                                    odf_fut = odf_fut.between_time('09:15', '15:30').reset_index()
                                    odf_fut['symbol'] = f"{idx_folder}_FUT"
                                    cached_day = pd.concat([cached_day, odf_fut], ignore_index=True)
                                    try:
                                        cached_day.to_pickle(disk_cache_file)
                                    except Exception:
                                        pass
                                except Exception as ex:
                                    print(f"Error loading FUT for {d}: {ex}")
                        day_dfs.append(cached_day)
                        continue
                    else:
                        print(f"Invalidating incomplete disk cache {disk_cache_file} (symbols: {cached_day['symbol'].nunique()})")
            except Exception as e:
                print(f"Error reading disk cache {disk_cache_file}: {e}")
        if not os.path.exists(index_dir):
            continue

        spot_files = glob.glob(os.path.join(index_dir, "*SPOT*.csv.gz"))
        if not spot_files:
            continue

        try:
            spot_df = pd.read_csv(spot_files[0], usecols=['timestamp', 'last_price'])
            spot_df.rename(columns={'last_price': 'ltp'}, inplace=True)
            spot_df['symbol'] = spot_symbol
            spot_df['timestamp'] = pd.to_datetime(spot_df['timestamp'], format='mixed', errors='coerce').dt.tz_localize(None)
            spot_df.dropna(subset=['timestamp'], inplace=True)
            spot_df.set_index('timestamp', inplace=True)
            spot_df = spot_df.between_time('09:15', '15:30').reset_index()
            if spot_df.empty:
                continue
        except Exception as e:
            print(f"Error loading historical spot for {index_name} on {d}: {e}")
            continue

        current_day_parts = [spot_df]

        # Determine dynamic ATM +- 3 strike boundaries for the day
        s_min = spot_df['ltp'].min()
        s_max = spot_df['ltp'].max()
        min_strike = round(s_min / step) * step - (4 * step)
        max_strike = round(s_max / step) * step + (4 * step)

        opt_files = [f for f in glob.glob(os.path.join(index_dir, "*.csv.gz")) if "SPOT" not in f]
        matched_opts = []
        for f in opt_files:
            m = re.search(r'(\d{5})(?:CE|PE)', f)
            if m and min_strike <= float(m.group(1)) <= max_strike:
                matched_opts.append(f)

        for f in matched_opts:
            sym = os.path.basename(f).replace('.csv.gz', '')
            try:
                sample_cols = pd.read_csv(f, nrows=1).columns.tolist()
                price_col = 'last_price' if 'last_price' in sample_cols else 'ltp' if 'ltp' in sample_cols else 'close'
                vol_col = 'volume' if 'volume' in sample_cols else 'Volume'

                has_qty = 'buy_quantity' in sample_cols and 'sell_quantity' in sample_cols
                has_vol = 'buy_vol' in sample_cols and 'sell_vol' in sample_cols
                has_depth = 'a1_p' in sample_cols and 'b1_p' in sample_cols
                has_oi = 'oi' in sample_cols

                cols_to_read = ['timestamp', price_col, vol_col]
                if has_qty:
                    cols_to_read.extend(['buy_quantity', 'sell_quantity'])
                elif has_vol:
                    cols_to_read.extend(['buy_vol', 'sell_vol'])
                if has_depth:
                    cols_to_read.extend(['a1_p', 'b1_p'])
                if has_oi:
                    cols_to_read.append('oi')

                odf = pd.read_csv(f, usecols=cols_to_read)
                odf.rename(columns={price_col: 'ltp'}, inplace=True)
                odf['timestamp'] = pd.to_datetime(odf['timestamp'], format='mixed', errors='coerce').dt.tz_localize(None)
                odf.dropna(subset=['timestamp'], inplace=True)
                odf.set_index('timestamp', inplace=True)
                sym_open_oi = 0.0
                if 'oi' in odf.columns:
                    _pre_odf = odf.between_time('09:00', '15:30')
                    _nz_odf = pd.to_numeric(_pre_odf['oi'], errors='coerce').replace(0, np.nan).dropna()
                    if not _nz_odf.empty:
                        sym_open_oi = float(_nz_odf.iloc[0])
                odf = odf.between_time('09:15', '15:30')
                if odf.empty:
                    continue

                if has_qty:
                    odf['buy_vol'] = odf['buy_quantity']
                    odf['sell_vol'] = odf['sell_quantity']
                elif has_vol:
                    pass
                elif has_depth:
                    vol_diff = odf[vol_col].diff().fillna(0).clip(lower=0)
                    buy_mask = (odf['ltp'] >= odf['a1_p'].shift(1)) & (odf['a1_p'].shift(1) > 0)
                    sell_mask = (odf['ltp'] <= odf['b1_p'].shift(1)) & (odf['b1_p'].shift(1) > 0)
                    odf['buy_vol'] = np.where(buy_mask, vol_diff, 0)
                    odf['sell_vol'] = np.where(sell_mask, vol_diff, 0)
                else:
                    vol_diff = odf[vol_col].diff().fillna(0).clip(lower=0)
                    price_diff = odf['ltp'].diff().fillna(0)
                    odf['buy_vol'] = np.where(price_diff >= 0, vol_diff, 0)
                    odf['sell_vol'] = np.where(price_diff < 0, vol_diff, 0)

                if not has_oi:
                    odf['oi'] = 0

                # Pre-resample to 1Min to keep disk cache & memory usage optimal
                res_opt = odf.resample('1Min').agg({
                    'ltp': 'last',
                    vol_col: 'last',
                    'oi': 'last',
                    'buy_vol': 'sum',
                    'sell_vol': 'sum'
                }).dropna(subset=['ltp']).reset_index()
                res_opt.rename(columns={vol_col: 'volume'}, inplace=True)
                res_opt['symbol'] = sym
                res_opt['open_oi'] = sym_open_oi

                # If OI was missing or 0 from tick file, fetch exact 1-minute historical OI from Kite API
                if (not has_oi or res_opt['oi'].sum() == 0) and kite is not None:
                    token = SYMBOL_TO_TOKEN.get(sym)
                    if not token:
                        clean_sym = sym.split(":")[-1].replace(" ", "").lower()
                        for s, t in SYMBOL_TO_TOKEN.items():
                            if clean_sym in s.replace(" ", "").lower():
                                token = t
                                break
                    if token:
                        try:
                            hist = kite.historical_data(token, d, d, "minute", oi=True)
                            if hist:
                                hist_df = pd.DataFrame(hist)
                                hist_df['timestamp'] = pd.to_datetime(hist_df['date']).dt.tz_localize(None)
                                hist_df = hist_df[['timestamp', 'oi']].dropna()
                                if not hist_df.empty:
                                    res_opt.drop(columns=['oi'], inplace=True, errors='ignore')
                                    res_opt = pd.merge_asof(
                                        res_opt.sort_values('timestamp'),
                                        hist_df.sort_values('timestamp'),
                                        on='timestamp',
                                        direction='backward'
                                    )
                                    res_opt['oi'] = res_opt['oi'].ffill().bfill().fillna(0)
                                    _nz_h = pd.to_numeric(res_opt['oi'], errors='coerce').replace(0, np.nan).dropna()
                                    if not _nz_h.empty:
                                        res_opt['open_oi'] = float(_nz_h.iloc[0])
                        except Exception as ex:
                            print(f"Error fetching historical OI for {sym} on {d}: {ex}")

                current_day_parts.append(res_opt)
            except Exception as e:
                print(f"Error loading {sym} on {d}: {e}")

        # Also load Futures data if not already present
        fut_files = sorted(glob.glob(os.path.join(index_dir, "*FUT*.csv.gz")))
        if fut_files:
            try:
                f_fut = fut_files[0]
                odf_fut = pd.read_csv(f_fut, usecols=['timestamp', 'last_price', 'volume', 'buy_quantity', 'sell_quantity', 'oi'])
                odf_fut.rename(columns={'last_price': 'ltp', 'buy_quantity': 'buy_vol', 'sell_quantity': 'sell_vol'}, inplace=True)
                odf_fut['timestamp'] = pd.to_datetime(odf_fut['timestamp'], format='mixed', errors='coerce').dt.tz_localize(None)
                odf_fut.dropna(subset=['timestamp'], inplace=True)
                odf_fut.set_index('timestamp', inplace=True)
                odf_fut = odf_fut.between_time('09:15', '15:30').reset_index()
                odf_fut['symbol'] = f"{idx_folder}_FUT"
                current_day_parts.append(odf_fut)
            except Exception as ex:
                print(f"Error loading historical futures for {index_name} on {d}: {ex}")

        if current_day_parts and len(current_day_parts) > 1:
            day_combined = pd.concat(current_day_parts, ignore_index=True)
            day_dfs.append(day_combined)
            try:
                day_combined.to_pickle(disk_cache_file)
                print(f"Cached {len(day_combined)} rows for {idx_lower} on {d} to {disk_cache_file}")
            except Exception as e:
                print(f"Failed to write disk cache {disk_cache_file}: {e}")
        elif current_day_parts:
            day_dfs.append(current_day_parts[0])

    if not day_dfs:
        return None

    combined = pd.concat(day_dfs, ignore_index=True)
    combined.sort_values('timestamp', inplace=True)

    with historical_cache_lock:
        HISTORICAL_TICK_CACHE[cache_key] = combined

    return combined

def load_tick_data(index_name):
    global TICK_DATA_CACHE, cache_lock
    idx_lower = index_name.lower()
    
    # Read if files have not been loaded into memory cache yet
    if idx_lower not in TICK_DATA_CACHE:
        # 1. Load multi-day historical ticks from tick_vps
        hist_df = load_multi_day_tick_data(idx_lower, days=10)
        
        # 2. Check recent local tick files in data/ (yesterday + today)
        today_date_str = pd.Timestamp.now().strftime("%Y%m%d")
        spot_sym = 'NSE:NIFTY 50' if idx_lower == 'nifty' else 'NSE:NIFTY BANK' if idx_lower == 'banknifty' else 'BSE:SENSEX'
        local_dfs = []
        data_dir = os.path.join(DATA_DIR, idx_lower)
        if os.path.exists(data_dir):
            all_files = sorted(glob.glob(os.path.join(data_dir, "kite_ticks_*.csv")))
            # Scan recent files in chronological order
            for fpath in all_files[-10:]:
                m_date = re.search(r'kite_ticks_(\d{8})\.csv', fpath)
                f_date_str = m_date.group(1) if m_date else ""
                
                # If completed past day: load or build pre-resampled 1-minute bars
                if f_date_str and f_date_str < today_date_str:
                    f_iso = f"{f_date_str[:4]}-{f_date_str[4:6]}-{f_date_str[6:]}"
                    disk_cache_file = os.path.join(CACHE_DIR, f"{idx_lower}_{f_iso}.pkl")
                    if os.path.exists(disk_cache_file):
                        try:
                            cached_day = pd.read_pickle(disk_cache_file)
                            if cached_day is not None and not cached_day.empty:
                                local_dfs.append(cached_day)
                                continue
                        except Exception:
                            pass
                    # If not cached yet, load once, pre-resample to 1-minute bars, and save to cache
                    for attempt in range(3):
                        try:
                            df_chunk = pd.read_csv(fpath)
                            if not df_chunk.empty and 'timestamp' in df_chunk.columns:
                                df_chunk['timestamp'] = pd.to_datetime(df_chunk['timestamp'], format='mixed', errors='coerce').dt.tz_localize(None)
                                df_chunk.dropna(subset=['timestamp'], inplace=True)
                                if not df_chunk.empty:
                                    df_chunk.set_index('timestamp', inplace=True)
                                    sym_open_oi = {}
                                    if 'oi' in df_chunk.columns and 'symbol' in df_chunk.columns:
                                        _pre = df_chunk.between_time('09:00', '15:30')
                                        _oi_num = pd.to_numeric(_pre['oi'], errors='coerce')
                                        _valid_pre = _pre.loc[_oi_num > 0, ['symbol']].assign(_oi=_oi_num[_oi_num > 0])
                                        if not _valid_pre.empty:
                                            sym_open_oi = _valid_pre.groupby('symbol')['_oi'].first().to_dict()
                                    df_chunk = df_chunk.between_time('09:15', '15:30')
                                    if not df_chunk.empty:
                                        df_chunk = sanitize_raw_tick_df(df_chunk.reset_index())
                                        df_chunk = backfill_missing_morning_data(df_chunk).set_index('timestamp')
                                        spot_mask = df_chunk['symbol'] == spot_sym
                                        sp_res = df_chunk.loc[spot_mask].resample('1Min').agg({'ltp': 'last'}).dropna().reset_index()
                                        sp_res['symbol'] = spot_sym
                                        sp_res['open_oi'] = np.nan
                                        opt_mask = ~spot_mask
                                        opts_res = df_chunk.loc[opt_mask].groupby([pd.Grouper(freq='1Min'), 'symbol']).agg({
                                            'ltp': 'last', 'volume': 'last' if 'volume' in df_chunk.columns else 'ltp',
                                            'oi': 'last' if 'oi' in df_chunk.columns else 'ltp',
                                            'buy_vol': 'sum' if 'buy_vol' in df_chunk.columns else 'ltp',
                                            'sell_vol': 'sum' if 'sell_vol' in df_chunk.columns else 'ltp'
                                        }).dropna(subset=['ltp']).reset_index()
                                        opts_res['open_oi'] = opts_res['symbol'].map(sym_open_oi).fillna(np.nan)
                                        day_res = pd.concat([sp_res, opts_res], ignore_index=True)
                                        try:
                                            day_res.to_pickle(disk_cache_file)
                                        except Exception:
                                            pass
                                        local_dfs.append(day_res)
                            break
                        except Exception:
                            time.sleep(0.05)
                else:
                    # Today's active day: read CSV
                    for attempt in range(3):
                        try:
                            df_chunk = pd.read_csv(fpath)
                            if not df_chunk.empty and 'timestamp' in df_chunk.columns:
                                df_chunk['timestamp'] = pd.to_datetime(df_chunk['timestamp'], format='mixed', errors='coerce').dt.tz_localize(None)
                                df_chunk.dropna(subset=['timestamp'], inplace=True)
                                if not df_chunk.empty:
                                    df_chunk.set_index('timestamp', inplace=True)
                                    sym_open_oi = {}
                                    if 'oi' in df_chunk.columns and 'symbol' in df_chunk.columns:
                                        _pre = df_chunk.between_time('09:00', '15:30')
                                        _oi_num = pd.to_numeric(_pre['oi'], errors='coerce')
                                        _valid_pre = _pre.loc[_oi_num > 0, ['symbol']].assign(_oi=_oi_num[_oi_num > 0])
                                        if not _valid_pre.empty:
                                            sym_open_oi = _valid_pre.groupby('symbol')['_oi'].first().to_dict()
                                    df_chunk = df_chunk.between_time('09:15', '15:30').reset_index()
                                    if not df_chunk.empty:
                                        df_chunk['open_oi'] = df_chunk['symbol'].map(sym_open_oi).fillna(np.nan)
                                        df_chunk = sanitize_raw_tick_df(df_chunk)
                                        df_chunk = backfill_missing_morning_data(df_chunk)
                                        local_dfs.append(df_chunk)
                            break
                        except Exception:
                            time.sleep(0.05)
                        
        parts = []
        if hist_df is not None and not hist_df.empty:
            parts.append(hist_df)
        for ldf in local_dfs:
            parts.append(ldf)
            
        if parts:
            df = pd.concat(parts, ignore_index=True)
            df.drop_duplicates(subset=['timestamp', 'symbol'], keep='last', inplace=True)
            df.sort_values('timestamp', inplace=True)
        else:
            df = pd.DataFrame()
            
        TICK_DATA_CACHE[idx_lower] = {'df': df, 'last_live_idx': 0}

    cache = TICK_DATA_CACHE[idx_lower]
    
    with cache_lock:
        # Append any new live ticks (consumption model to prevent memory leak)
        if idx_lower in LIVE_TICKS and LIVE_TICKS[idx_lower]:
            new_ticks = LIVE_TICKS[idx_lower][:]
            LIVE_TICKS[idx_lower].clear()
            
            if new_ticks:
                new_df = pd.DataFrame(new_ticks)
                new_df['timestamp'] = pd.to_datetime(new_df['timestamp'], format='mixed', errors='coerce').dt.tz_localize(None)
                new_df.dropna(subset=['timestamp'], inplace=True)
                if not new_df.empty:
                    cache['df'] = pd.concat([cache['df'], new_df], ignore_index=True)
                    
        return cache['df']

def get_smc_order_blocks(ohlc, k=2, lookahead=5):
    """
    Scans an OHLC dataframe for SMC Order Blocks (institutional order zones before displacement).
    """
    highs = ohlc['high'].values
    lows = ohlc['low'].values
    opens = ohlc['open'].values
    closes = ohlc['close'].values
    indices = ohlc.index.tolist()
    n = len(closes)
    if n < 5:
        return [], [], indices
    
    bullish_obs = []
    bearish_obs = []
    
    for i in range(1, n - lookahead):
        body_i = abs(closes[i] - opens[i])
        # Check displacement over next 3-5 candles
        future_high = highs[i+1 : i+1+lookahead].max()
        future_low = lows[i+1 : i+1+lookahead].min()
        
        # Bullish OB: Last bearish/small candle prior to strong upward expansion (>= 1.5x body expansion)
        if closes[i] <= opens[i] or (highs[i] - lows[i]) > 0:
            if (future_high - highs[i]) > max(body_i * 1.5, (highs[i] - lows[i]) * 1.2):
                bullish_obs.append({
                    'start_idx': i,
                    'time': indices[i],
                    'zone_high': highs[i],
                    'zone_low': lows[i],
                    'mitigated': False,
                    'swept': False
                })
                
        # Bearish OB: Last bullish/small candle prior to strong downward expansion (>= 1.5x body expansion)
        if closes[i] >= opens[i] or (highs[i] - lows[i]) > 0:
            if (lows[i] - future_low) > max(body_i * 1.5, (highs[i] - lows[i]) * 1.2):
                bearish_obs.append({
                    'start_idx': i,
                    'time': indices[i],
                    'zone_high': highs[i],
                    'zone_low': lows[i],
                    'mitigated': False,
                    'swept': False
                })
                
    # Process Mitigation / Liquidity Sweeping (subsequent price trading through the candle extreme)
    for ob in bullish_obs:
        for j in range(ob['start_idx'] + 1, n):
            if lows[j] <= ob['zone_low']: # Candle low swept
                ob['mitigated'] = True
                ob['swept'] = True
                ob['end_idx'] = j
                break
                
    for ob in bearish_obs:
        for j in range(ob['start_idx'] + 1, n):
            if highs[j] >= ob['zone_high']: # Candle high swept
                ob['mitigated'] = True
                ob['swept'] = True
                ob['end_idx'] = j
                break
                
    return bullish_obs, bearish_obs, indices

def generate_figure(df, selected_symbol, index_name, timeframe='1Min'):
    if df is None or df.empty or not selected_symbol:
        return go.Figure().update_layout(title="Waiting for data...", template='plotly_dark')
        
    sym_df = df[df['symbol'] == selected_symbol].copy()
    if sym_df.empty:
         return go.Figure().update_layout(title="Waiting for data...", template='plotly_dark')
         
    sym_df.set_index('timestamp', inplace=True)
    
    ohlc = sym_df['ltp'].resample(timeframe).ohlc().dropna()
    if ohlc.empty:
        return go.Figure().update_layout(title=f"Not enough data for {timeframe} bars...", template='plotly_dark')
        
    if 'oi' in sym_df.columns:
        oi_series = sym_df['oi'].resample(timeframe).last()
        oi_series = oi_series.reindex(ohlc.index).ffill()
    else:
        oi_series = None
        
    price_range = float(ohlc['high'].max() - ohlc['low'].min())
    
    # Dynamically adjust grouping tick size based on timeframe
    TICK_SIZE = 0.5
    if timeframe == '5Min':
        TICK_SIZE = 1.0
    elif timeframe == '15Min':
        TICK_SIZE = 2.5
        
    sym_df['price_level'] = round(sym_df['ltp'] / TICK_SIZE) * TICK_SIZE
    
    if 'buy_vol' in sym_df.columns and 'sell_vol' in sym_df.columns:
        vol_profile = sym_df.groupby([pd.Grouper(freq=timeframe), 'price_level'])[['buy_vol', 'sell_vol']].sum().reset_index()
        
        session_vp = sym_df.groupby('price_level')[['buy_vol', 'sell_vol']].sum().reset_index()
        session_vp['total_vol'] = session_vp['buy_vol'] + session_vp['sell_vol']
    else:
        vol_profile = sym_df.groupby([pd.Grouper(freq=timeframe), 'price_level'])[['ask_qty_0', 'bid_qty_0']].last().reset_index()
        vol_profile.rename(columns={'ask_qty_0': 'buy_vol', 'bid_qty_0': 'sell_vol'}, inplace=True)
        
        session_vp = sym_df.groupby('price_level')[['ask_qty_0', 'bid_qty_0']].last().reset_index()
        session_vp.rename(columns={'ask_qty_0': 'buy_vol', 'bid_qty_0': 'sell_vol'}, inplace=True)
        session_vp['total_vol'] = session_vp['buy_vol'] + session_vp['sell_vol']
        
    # OPTIMIZATION: Only render the footprint numbers and POC shapes for the last 60 candles
    # This prevents the UI from becoming extremely sluggish in the second half of the day
    recent_ts = ohlc.index[-60:]
    vol_profile = vol_profile[vol_profile['timestamp'].isin(recent_ts)]
        
    poc_price = None
    va_high = None
    va_low = None
    if not session_vp.empty:
        poc_row = session_vp.loc[session_vp['total_vol'].idxmax()]
        poc_price = poc_row['price_level']
        
        total_day_vol = session_vp['total_vol'].sum()
        target_va_vol = total_day_vol * 0.70
        
        vp_sorted = session_vp.sort_values('total_vol', ascending=False)
        va_vol = 0
        va_prices = []
        for _, row in vp_sorted.iterrows():
            va_vol += row['total_vol']
            va_prices.append(row['price_level'])
            if va_vol >= target_va_vol:
                break
                
        va_high = max(va_prices) if va_prices else poc_price
        va_low = min(va_prices) if va_prices else poc_price
    
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    


    idx_str = ohlc.index.strftime('%Y-%m-%d %H:%M:%S').tolist()
    
    fig.add_trace(go.Candlestick(
        x=idx_str, 
        open=ohlc['open'].tolist(), 
        high=ohlc['high'].tolist(), 
        low=ohlc['low'].tolist(), 
        close=ohlc['close'].tolist(),
        name='Price', opacity=1.0,
        increasing_line_color='green', decreasing_line_color='red'
    ), secondary_y=False)
    
    fig.add_trace(go.Scatter(
        x=idx_str if oi_series is not None else [], 
        y=oi_series.tolist() if oi_series is not None else [], 
        mode='lines', name='OI',
        line=dict(color='cyan', width=2, dash='dot')
    ), secondary_y=True)
    
    # Add horizontal lines AFTER traces so they correctly attach to axes
    if poc_price is not None:
        fig.add_hline(y=poc_price, line_color="rgba(255, 255, 0, 0.5)", line_width=1, line_dash="dash", annotation_text="POC", secondary_y=False)
        fig.add_hline(y=va_high, line_color="rgba(0, 0, 255, 0.5)", line_width=1, line_dash="dot", annotation_text="VAH", secondary_y=False)
        fig.add_hline(y=va_low, line_color="rgba(0, 0, 255, 0.5)", line_width=1, line_dash="dot", annotation_text="VAL", secondary_y=False)
        
    mp_poc, mp_vah, mp_val = get_multi_day_mp_levels(index_name, selected_symbol)
    if mp_poc is not None:
        fig.add_hline(y=mp_poc, line_color="magenta", line_width=2, line_dash="solid", annotation_text="MP POC", secondary_y=False)
        fig.add_hline(y=mp_vah, line_color="cyan", line_width=1, line_dash="solid", annotation_text="MP VAH", secondary_y=False)
        fig.add_hline(y=mp_val, line_color="cyan", line_width=1, line_dash="solid", annotation_text="MP VAL", secondary_y=False)
        
    pdl, pdh, pwl, pwh = get_historical_levels(index_name, selected_symbol)
    if pdl is not None:
        fig.add_hline(y=pdl, line_color="orange", line_width=1, line_dash="solid", annotation_text="PDL", secondary_y=False)
    if pdh is not None:
        fig.add_hline(y=pdh, line_color="orange", line_width=1, line_dash="solid", annotation_text="PDH", secondary_y=False)
    if pwl is not None:
        fig.add_hline(y=pwl, line_color="purple", line_width=1, line_dash="longdash", annotation_text="PWL", secondary_y=False)
    if pwh is not None:
        fig.add_hline(y=pwh, line_color="purple", line_width=1, line_dash="longdash", annotation_text="PWH", secondary_y=False)
        
    if "FUT" in selected_symbol:
        smc_data = get_multi_tf_smc_levels(selected_symbol, spot_df=sym_df)
        tf_styles = {
            '4H': {'bull_fill': 'rgba(156, 39, 176, 0.22)', 'bull_border': '#ab47bc', 'bear_fill': 'rgba(233, 30, 99, 0.22)', 'bear_border': '#ec407a'},
            '1H': {'bull_fill': 'rgba(0, 188, 212, 0.20)', 'bull_border': '#26c6da', 'bear_fill': 'rgba(244, 67, 54, 0.20)', 'bear_border': '#ef5350'},
            '15M': {'bull_fill': 'rgba(139, 195, 74, 0.15)', 'bull_border': '#9ccc65', 'bear_fill': 'rgba(255, 112, 67, 0.15)', 'bear_border': '#ff7043'},
            '5M': {'bull_fill': 'rgba(76, 175, 80, 0.15)', 'bull_border': '#4caf50', 'bear_fill': 'rgba(244, 67, 54, 0.15)', 'bear_border': '#f44336'}
        }
        x_start = idx_str[0] if len(idx_str) > 0 else ""
        x_end = idx_str[-1] if len(idx_str) > 0 else ""
        spot_price = ohlc['close'].iloc[-1]
        min_zone_price = min(spot_price * 0.96, ohlc['low'].min() * 0.995)
        max_zone_price = max(spot_price * 1.04, ohlc['high'].max() * 1.005)
        
        for tf_label in ['4H', '1H', '15M', '5M']:
            if tf_label not in smc_data: continue
            levels = smc_data[tf_label]
            style = tf_styles.get(tf_label, {'bull_fill': 'rgba(0,255,0,0.1)', 'bull_border': 'lime', 'bear_fill': 'rgba(255,0,0,0.1)', 'bear_border': 'red'})
            for ob in levels.get('bullish_obs', [])[-4:]:
                if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                    ob_t = ob.get('time')
                    x0_val = ob_t.strftime('%Y-%m-%d %H:%M:%S') if hasattr(ob_t, 'strftime') else x_start
                    if x0_val < x_start: x0_val = x_start
                    fig.add_shape(type="rect", x0=x0_val, x1=x_end, y0=ob['zone_low'], y1=ob['zone_high'], fillcolor=style['bull_fill'], line=dict(width=1, color=style['bull_border']), row=1, col=1)
                    fig.add_annotation(x=x0_val, y=(ob['zone_low'] + ob['zone_high'])/2, text=f" <b>📍[{tf_label} Bull OB]</b> ", showarrow=True, arrowhead=2, arrowcolor=style['bull_border'], font=dict(color=style['bull_border'], size=8), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=style['bull_border'], borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
            for ob in levels.get('bearish_obs', [])[-4:]:
                if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                    ob_t = ob.get('time')
                    x0_val = ob_t.strftime('%Y-%m-%d %H:%M:%S') if hasattr(ob_t, 'strftime') else x_start
                    if x0_val < x_start: x0_val = x_start
                    fig.add_shape(type="rect", x0=x0_val, x1=x_end, y0=ob['zone_low'], y1=ob['zone_high'], fillcolor=style['bear_fill'], line=dict(width=1, color=style['bear_border']), row=1, col=1)
                    fig.add_annotation(x=x0_val, y=(ob['zone_low'] + ob['zone_high'])/2, text=f" <b>📍[{tf_label} Bear OB]</b> ", showarrow=True, arrowhead=2, arrowcolor=style['bear_border'], font=dict(color=style['bear_border'], size=8), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=style['bear_border'], borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
            for fvg in levels.get('fvgs', [])[-4:]:
                if fvg['top'] >= min_zone_price and fvg['bottom'] <= max_zone_price:
                    is_bull = (fvg['type'] == 'bullish')
                    fvg_fill = "rgba(255, 235, 59, 0.15)" if is_bull else "rgba(255, 64, 129, 0.15)"
                    fvg_border = "#ffeb3b" if is_bull else "#ff4081"
                    fvg_t = fvg.get('time')
                    x0_val = fvg_t.strftime('%Y-%m-%d %H:%M:%S') if hasattr(fvg_t, 'strftime') else x_start
                    if x0_val < x_start: x0_val = x_start
                    txt = f" <i>📍[{tf_label} {'Bull' if is_bull else 'Bear'} FVG]</i> "
                    fig.add_shape(type="rect", x0=x0_val, x1=x_end, y0=fvg['bottom'], y1=fvg['top'], fillcolor=fvg_fill, line=dict(width=1, color=fvg_border, dash="dash"), row=1, col=1)
                    fig.add_annotation(x=x0_val, y=(fvg['bottom'] + fvg['top'])/2, text=txt, showarrow=True, arrowhead=2, arrowcolor=fvg_border, font=dict(color=fvg_border, size=7), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=fvg_border, borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
    else:
        bullish_obs, bearish_obs, ohlc_indices = get_historical_smc_order_blocks_data(selected_symbol)
        
        # Draw unmitigated bullish OBs
        for ob in bullish_obs:
            if not ob['mitigated']:
                fig.add_shape(
                    type="rect",
                    x0=ohlc_indices[ob['start_idx']].strftime('%Y-%m-%d %H:%M:%S'),
                    x1=datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    y0=ob['zone_low'],
                    y1=ob['zone_high'],
                    fillcolor="rgba(0, 255, 0, 0.15)",
                    line=dict(width=0),
                    layer="below"
                )
                
        # Draw unmitigated bearish OBs
        for ob in bearish_obs:
            if not ob['mitigated']:
                fig.add_shape(
                    type="rect",
                    x0=ohlc_indices[ob['start_idx']].strftime('%Y-%m-%d %H:%M:%S'),
                    x1=datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    y0=ob['zone_low'],
                    y1=ob['zone_high'],
                    fillcolor="rgba(255, 0, 0, 0.15)",
                    line=dict(width=0),
                    layer="below"
                )
            
    div_x, div_y, div_text, div_colors = [], [], [], []
    
    if oi_series is not None and not oi_series.empty:
        oi_change = oi_series.diff()
        price_change = ohlc['close'].diff()
        
        if len(oi_change) > 5:
            std_dev = oi_change.abs().std()
            mean_change = oi_change.abs().mean()
            threshold = max(mean_change + (2 * std_dev), 5000)
            
            for idx in oi_change.index:
                if pd.isna(oi_change[idx]) or pd.isna(price_change[idx]):
                    continue
                chg = oi_change[idx]
                pchg = price_change[idx]
                if abs(chg) > threshold:
                    div_x.append(idx.strftime('%Y-%m-%d %H:%M:%S'))
                    if pchg > 0 and chg > 0:
                        txt = "Long Buildup"
                        col = "lime"
                        div_y.append(ohlc.loc[idx, 'high'] + (price_range * 0.05))
                    elif pchg < 0 and chg > 0:
                        txt = "Short Buildup"
                        col = "red"
                        div_y.append(ohlc.loc[idx, 'low'] - (price_range * 0.05))
                    elif pchg > 0 and chg < 0:
                        txt = "Short Covering"
                        col = "yellow"
                        div_y.append(ohlc.loc[idx, 'high'] + (price_range * 0.05))
                    elif pchg < 0 and chg < 0:
                        txt = "Long Unwinding"
                        col = "orange"
                        div_y.append(ohlc.loc[idx, 'low'] - (price_range * 0.05))
                    else:
                        txt = "Large OI Volatility"
                        col = "white"
                        div_y.append(ohlc.loc[idx, 'high'] + (price_range * 0.05))
                        
                    div_text.append(f"<b>{txt}</b><br>OI: {int(chg)}")
                    div_colors.append(col)
                    
    fig.add_trace(go.Scatter(
        x=div_x if div_x else [], y=div_y if div_y else [], mode='text',
        text=div_text if div_text else [],
        textfont=dict(color=div_colors if div_colors else 'white', size=10),
        name='OI Divergence'
    ), secondary_y=False)
                
    stat_x, stat_y, stat_text = [], [], []
    entry_x, entry_y, entry_text = [], [], []
    exit_x, exit_y, exit_text = [], [], []
    
    if 'buy_vol' in sym_df.columns and 'sell_vol' in sym_df.columns:
        bar_stats = sym_df.groupby(pd.Grouper(freq=timeframe))[['buy_vol', 'sell_vol']].sum()
        bar_stats['delta'] = bar_stats['buy_vol'] - bar_stats['sell_vol']
        bar_stats['total_vol'] = bar_stats['buy_vol'] + bar_stats['sell_vol']
        bar_stats['vol_ma'] = bar_stats['total_vol'].rolling(window=10, min_periods=1).mean()
        bar_stats['cvd'] = bar_stats['delta'].cumsum()
        bar_stats['cvd_ma'] = bar_stats['cvd'].rolling(window=10, min_periods=1).mean()
        
        ohlc['tr'] = ohlc['high'] - ohlc['low']
        ohlc['tr_ma'] = ohlc['tr'].rolling(window=10, min_periods=1).mean()
        
        abs_x, abs_y, abs_text, abs_color = [], [], [], []
        
        def format_vol(v):
            if abs(v) >= 1000000: return f"{v/1000000:.1f}m"
            elif abs(v) >= 1000: return f"{v/1000:.1f}k"
            return str(int(v))
            
        lot_size = 65
        if 'banknifty' in str(index_name).lower():
            lot_size = 30
        elif 'sensex' in str(index_name).lower():
            lot_size = 20
            
        for idx, row in bar_stats.iterrows():
            if idx in ohlc.index and not pd.isna(row['buy_vol']):
                low_price = ohlc.loc[idx, 'low']
                high_price = ohlc.loc[idx, 'high']
                b = format_vol(row['buy_vol'] / lot_size)
                s = format_vol(row['sell_vol'] / lot_size)
                d = format_vol(row['delta'] / lot_size)
                if row['delta'] > 0: d = f"+{d}"
                
                txt = f"B: {b}<br>S: {s}<br>Δ: {d}"
                stat_x.append(idx.strftime('%Y-%m-%d %H:%M:%S'))
                stat_y.append(low_price - (price_range * 0.08)) 
                stat_text.append(txt)
                
                if not pd.isna(row['vol_ma']) and not pd.isna(ohlc.loc[idx, 'tr_ma']):
                    if row['total_vol'] > (row['vol_ma'] * 1.5) and ohlc.loc[idx, 'tr'] < (ohlc.loc[idx, 'tr_ma'] * 0.5):
                        abs_x.append(idx.strftime('%Y-%m-%d %H:%M:%S'))
                        if row['delta'] > 0:
                            abs_y.append(low_price - (price_range * 0.04))
                            abs_color.append("cyan")
                            abs_text.append("Bullish Absorption")
                        else:
                            abs_y.append(high_price + (price_range * 0.04))
                            abs_color.append("orange")
                            abs_text.append("Bearish Absorption")
                
        if stat_x:
            fig.add_trace(go.Scatter(
                x=stat_x, y=stat_y, mode='text',
                text=stat_text, textposition="bottom center",
                textfont=dict(color='#cccccc', size=10),
                name='Bar Stats', hoverinfo='none'
            ), secondary_y=False)
            
        if len(bar_stats) > 10:
            bar_stats['delta_ma'] = bar_stats['delta'].abs().rolling(window=10, min_periods=1).mean()
            
            delta_thresh = 10000
            if 'banknifty' in str(index_name).lower():
                delta_thresh = 5000
                
            for idx, row in bar_stats.iterrows():
                if idx in ohlc.index and not pd.isna(row['delta_ma']):
                    delta = row['delta']
                    ma = row['delta_ma']
                    if abs(delta) > (ma * 3) and abs(delta) > delta_thresh:
                        if delta > 0:
                            entry_x.append(idx.strftime('%Y-%m-%d %H:%M:%S'))
                            entry_y.append(ohlc.loc[idx, 'low'] - (price_range * 0.02))
                            entry_text.append("Big Player Entry")
                        else:
                            exit_x.append(idx.strftime('%Y-%m-%d %H:%M:%S'))
                            exit_y.append(ohlc.loc[idx, 'high'] + (price_range * 0.02))
                            exit_text.append("Big Player Exit")
                            
        fig.add_trace(go.Scatter(
            x=bar_stats.index.strftime('%Y-%m-%d %H:%M:%S').tolist(),
            y=bar_stats['cvd'].tolist(),
            mode='lines', name='CVD',
            line=dict(color='rgba(255, 165, 0, 0.5)', width=1, dash='dot')
        ), secondary_y=True)
        
        fig.add_trace(go.Scatter(
            x=bar_stats.index.strftime('%Y-%m-%d %H:%M:%S').tolist(),
            y=bar_stats['cvd_ma'].tolist(),
            mode='lines', name='CVD MA',
            line=dict(color='rgba(255, 165, 0, 1.0)', width=2)
        ), secondary_y=True)
        
        if abs_x:
            fig.add_trace(go.Scatter(
                x=abs_x, y=abs_y, mode='markers',
                marker=dict(symbol='diamond', size=16, color=abs_color, line=dict(width=2, color='white')),
                hovertext=abs_text, hoverinfo="text",
                name='Absorption'
            ), secondary_y=False)
            
    fig.add_trace(go.Scatter(
        x=entry_x if entry_x else [], y=entry_y if entry_y else [], mode='markers',
        marker=dict(symbol='triangle-up', size=14, color='lime'),
        hovertext=entry_text if entry_text else [], hoverinfo="text",
        name='Big Player Entry'
    ), secondary_y=False)
    
    fig.add_trace(go.Scatter(
        x=exit_x if exit_x else [], y=exit_y if exit_y else [], mode='markers',
        marker=dict(symbol='triangle-down', size=14, color='red'),
        hovertext=exit_text if exit_text else [], hoverinfo="text",
        name='Big Player Exit'
    ), secondary_y=False)
        
    x_buy, y_buy, text_buy, size_buy, color_buy = [], [], [], [], []
    x_sell, y_sell, text_sell, size_sell, color_sell = [], [], [], [], []
    exh_x, exh_y, exh_text, exh_symbol = [], [], [], []
    
    vol_profile['total_vol'] = vol_profile['buy_vol'].fillna(0) + vol_profile['sell_vol'].fillna(0)
    poc_x, poc_y = [], []
    max_vol_per_ts = vol_profile.groupby('timestamp')['total_vol'].max().to_dict()
    
    for ts, group in vol_profile.groupby('timestamp'):
        poc_idx = group['total_vol'].idxmax()
        if pd.notna(poc_idx):
            poc_row = group.loc[poc_idx]
            if poc_row['total_vol'] > 0:
                poc_x.append(str(ts))
                poc_y.append(float(poc_row['price_level']))
                
        if ts in ohlc.index:
            high = ohlc.loc[ts, 'high']
            low = ohlc.loc[ts, 'low']
            
            high_level = round(high / TICK_SIZE) * TICK_SIZE
            low_level = round(low / TICK_SIZE) * TICK_SIZE
            
            high_row = group[group['price_level'] == high_level]
            low_row = group[group['price_level'] == low_level]
            
            if not high_row.empty:
                h_b = high_row['buy_vol'].values[0] if not pd.isna(high_row['buy_vol'].values[0]) else 0
                h_s = high_row['sell_vol'].values[0] if not pd.isna(high_row['sell_vol'].values[0]) else 0
                if h_b == 0 and h_s > 0:
                    exh_x.append(ts.strftime('%Y-%m-%d %H:%M:%S'))
                    exh_y.append(high + (price_range * 0.02))
                    exh_text.append("Buyers Exhausted (0 Bid Vol)")
                    exh_symbol.append("triangle-down")
                    
            if not low_row.empty:
                l_b = low_row['buy_vol'].values[0] if not pd.isna(low_row['buy_vol'].values[0]) else 0
                l_s = low_row['sell_vol'].values[0] if not pd.isna(low_row['sell_vol'].values[0]) else 0
                if l_s == 0 and l_b > 0:
                    exh_x.append(ts.strftime('%Y-%m-%d %H:%M:%S'))
                    exh_y.append(low - (price_range * 0.02))
                    exh_text.append("Sellers Exhausted (0 Ask Vol)")
                    exh_symbol.append("triangle-up")
                
    for x_val, y_val in zip(poc_x, poc_y):
        fig.add_shape(
            type="rect",
            x0=(pd.to_datetime(x_val) - pd.Timedelta(seconds=15)).strftime('%Y-%m-%d %H:%M:%S'),
            x1=(pd.to_datetime(x_val) + pd.Timedelta(seconds=15)).strftime('%Y-%m-%d %H:%M:%S'),
            y0=y_val - 0.25,
            y1=y_val + 0.25,
            line=dict(color="yellow", width=1.5),
            fillcolor="rgba(255,255,0,0.1)",
            layer="below"
        )
    
    shift_secs = 20 if timeframe == '1Min' else 60 if timeframe == '5Min' else 180
    shift = pd.Timedelta(seconds=shift_secs)
    
    for _, row in vol_profile.iterrows():
        b_vol = row['buy_vol'] if not pd.isna(row['buy_vol']) else 0
        s_vol = row['sell_vol'] if not pd.isna(row['sell_vol']) else 0
        t_vol = row['total_vol'] if not pd.isna(row['total_vol']) else 0
        
        ts = pd.to_datetime(row['timestamp'])
        max_v = max_vol_per_ts.get(ts, 1)
        if max_v == 0: max_v = 1
        
        # Scale bubble from 0 to 25 based on relative volume in the candle
        size_scale = (t_vol / max_v) * 25
            
        if b_vol > 0 or s_vol > 0:
            buy_imb = b_vol > (s_vol * 3) and b_vol > 500
            sell_imb = s_vol > (b_vol * 3) and s_vol > 500
            
            x_buy.append((ts - shift).strftime('%Y-%m-%d %H:%M:%S'))
            y_buy.append(float(row['price_level']))
            text_buy.append(f"{format_vol(b_vol)}" if b_vol > 0 else "0")
            size_buy.append(size_scale if buy_imb else max(0, size_scale * 0.5))
            color_buy.append("rgba(0, 255, 0, 0.7)" if buy_imb else "rgba(0, 100, 0, 0.1)")
            
            x_sell.append((ts + shift).strftime('%Y-%m-%d %H:%M:%S'))
            y_sell.append(float(row['price_level']))
            text_sell.append(f"{format_vol(s_vol)}" if s_vol > 0 else "0")
            size_sell.append(size_scale if sell_imb else max(0, size_scale * 0.5))
            color_sell.append("rgba(255, 0, 0, 0.7)" if sell_imb else "rgba(100, 0, 0, 0.1)")
            
    if exh_x:
        fig.add_trace(go.Scatter(
            x=exh_x, y=exh_y, mode='markers',
            marker=dict(symbol=exh_symbol, size=14, color='yellow', line=dict(width=1, color='black')),
            hovertext=exh_text, hoverinfo="text",
            name='Exhaustion'
        ), secondary_y=False)
            
    fig.add_trace(go.Scatter(
        x=x_buy if x_buy else [], y=y_buy if y_buy else [], mode='markers+text',
        marker=dict(size=size_buy if size_buy else 10, color=color_buy if color_buy else 'rgba(0,0,0,0)'),
        text=text_buy if text_buy else [], textposition="middle center",
        textfont=dict(color='#00ff00', size=11, weight='bold'),
        name='Buy Vol', hoverinfo='none'
    ), secondary_y=False)
    
    fig.add_trace(go.Scatter(
        x=x_sell if x_sell else [], y=y_sell if y_sell else [], mode='markers+text',
        marker=dict(size=size_sell if size_sell else 10, color=color_sell if color_sell else 'rgba(0,0,0,0)'),
        text=text_sell if text_sell else [], textposition="middle center",
        textfont=dict(color='#ff3333', size=11, weight='bold'),
        name='Sell Vol', hoverinfo='none'
    ), secondary_y=False)
    
    fig.update_layout(
        title=f'Live Footprint - {selected_symbol}',
        xaxis_title='Time',
        template='plotly_dark',
        dragmode='pan',
        xaxis_rangeslider_visible=False,
        margin=dict(l=40, r=40, t=40, b=40),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )
    fig.update_xaxes(
        type='date',
        fixedrange=False,
        rangebreaks=[
            dict(bounds=["sat", "mon"]),
            dict(bounds=[15.5, 9.25], pattern="hour")
        ]
    )
    fig.update_yaxes(title_text="Price", secondary_y=False, fixedrange=False)
    return fig

MULTI_TF_SMC_CACHE = {}
LAST_MULTI_TF_CACHE_DATE = None

def get_multi_tf_smc_levels(spot_symbol, spot_df=None):
    """
    Fetches or computes 4H, 1H, 15M, and 5M candles for spot underlying
    and computes Order Blocks, FVGs, and market structure levels for the 10-day range.
    Seamlessly falls back to local tick data resampling if Kite API is expired or offline.
    """
    global MULTI_TF_SMC_CACHE, LAST_MULTI_TF_CACHE_DATE, SYMBOL_TO_TOKEN
    today_str = pd.Timestamp.now().strftime("%Y%m%d")
    
    if LAST_MULTI_TF_CACHE_DATE == today_str and spot_symbol in MULTI_TF_SMC_CACHE and MULTI_TF_SMC_CACHE[spot_symbol]:
        return MULTI_TF_SMC_CACHE[spot_symbol]
        
    results = {}
    timeframes = {
        '4H': ('60minute', 25, True),
        '1H': ('60minute', 20, False),
        '15M': ('15minute', 18, False),
        '5M': ('5minute', 18, False)
    }
    
    token = SYMBOL_TO_TOKEN.get(spot_symbol)
    if not token:
        clean_name = spot_symbol.split(":")[-1].replace(" ", "").lower()
        for sym, t in SYMBOL_TO_TOKEN.items():
            if clean_name in sym.replace(" ", "").lower():
                token = t
                break
                
    to_date = datetime.now()
    kite_success = False
    
    if token and kite is not None:
        for tf_label, (interval, days_back, resample_4h) in timeframes.items():
            try:
                from_date = to_date - timedelta(days=days_back)
                hist = kite.historical_data(token, from_date.strftime("%Y-%m-%d"), to_date.strftime("%Y-%m-%d %H:%M:%S"), interval)
                if not hist:
                    continue
                df = pd.DataFrame(hist)
                df['date'] = pd.to_datetime(df['date']).dt.tz_localize(None)
                df.set_index('date', inplace=True)
                
                if resample_4h:
                    df = df.resample('4h', closed='left', label='left').agg({
                        'open': 'first',
                        'high': 'max',
                        'low': 'min',
                        'close': 'last',
                        'volume': 'sum'
                    }).dropna()
                
                bull_obs, bear_obs, indices = get_smc_order_blocks(df, k=2, lookahead=5)
                
                highs = df['high'].values
                lows = df['low'].values
                idx_list = df.index.tolist()
                fvgs = []
                for i in range(2, len(df)):
                    if lows[i] > highs[i-2]:
                        fvgs.append({
                            'type': 'bullish',
                            'time': idx_list[i-1],
                            'top': lows[i],
                            'bottom': highs[i-2],
                            'tf': tf_label
                        })
                    elif highs[i] < lows[i-2]:
                        fvgs.append({
                            'type': 'bearish',
                            'time': idx_list[i-1],
                            'top': lows[i-2],
                            'bottom': highs[i],
                            'tf': tf_label
                        })
                
                active_fvgs = []
                for fvg in fvgs:
                    f_time = fvg['time']
                    f_idx = idx_list.index(f_time) if f_time in idx_list else -1
                    if f_idx >= 0 and f_idx + 1 < len(df):
                        sub_highs = highs[f_idx+1:]
                        sub_lows = lows[f_idx+1:]
                        if fvg['type'] == 'bullish':
                            if not np.any(sub_lows <= fvg['bottom']):
                                active_fvgs.append(fvg)
                        else:
                            if not np.any(sub_highs >= fvg['top']):
                                active_fvgs.append(fvg)
                    else:
                        active_fvgs.append(fvg)
                        
                results[tf_label] = {
                    'bullish_obs': [ob for ob in bull_obs if not ob['mitigated']],
                    'bearish_obs': [ob for ob in bear_obs if not ob['mitigated']],
                    'fvgs': active_fvgs,
                    'indices': indices
                }
                kite_success = True
            except Exception as e:
                # Token expired or network failure; fall back immediately
                break

    # Seamless Offline Fallback: compute directly from spot_df or TICK_DATA_CACHE
    if not kite_success or len(results) < 4:
        if spot_df is None or spot_df.empty:
            idx = "sensex" if "SENSEX" in spot_symbol or "BSE" in spot_symbol else "banknifty" if "BANK" in spot_symbol else "nifty"
            if idx in TICK_DATA_CACHE and TICK_DATA_CACHE[idx].get('df') is not None:
                cached_full_df = TICK_DATA_CACHE[idx]['df']
                if not cached_full_df.empty and 'symbol' in cached_full_df.columns:
                    s_mask = (cached_full_df['symbol'] == spot_symbol) | (cached_full_df['symbol'].str.contains("NIFTY 50|BANK|SENSEX", regex=True, na=False))
                    spot_df = cached_full_df[s_mask].copy()

        if spot_df is not None and not spot_df.empty:
            s_df = spot_df.copy()
            if 'timestamp' in s_df.columns:
                s_df['timestamp'] = pd.to_datetime(s_df['timestamp'])
                s_df.set_index('timestamp', inplace=True)
            s_df.sort_index(inplace=True)
            price_col = 'ltp' if 'ltp' in s_df.columns else 'close' if 'close' in s_df.columns else s_df.columns[0]
            
            tf_resample_map = {
                '4H': '4h',
                '1H': '60Min',
                '15M': '15Min',
                '5M': '5Min'
            }
            
            for tf_label, freq in tf_resample_map.items():
                try:
                    ohlc_tf = s_df[price_col].resample(freq).ohlc().dropna()
                    if len(ohlc_tf) < 3:
                        continue
                    bull_obs, bear_obs, indices = get_smc_order_blocks(ohlc_tf, k=2, lookahead=5)
                    
                    highs = ohlc_tf['high'].values
                    lows = ohlc_tf['low'].values
                    idx_list = ohlc_tf.index.tolist()
                    fvgs = []
                    for i in range(2, len(ohlc_tf)):
                        if lows[i] > highs[i-2]:
                            fvgs.append({
                                'type': 'bullish',
                                'time': idx_list[i-1],
                                'top': lows[i],
                                'bottom': highs[i-2],
                                'tf': tf_label
                            })
                        elif highs[i] < lows[i-2]:
                            fvgs.append({
                                'type': 'bearish',
                                'time': idx_list[i-1],
                                'top': lows[i-2],
                                'bottom': highs[i],
                                'tf': tf_label
                            })
                    
                    active_fvgs = []
                    for fvg in fvgs:
                        f_time = fvg['time']
                        f_idx = idx_list.index(f_time) if f_time in idx_list else -1
                        if f_idx >= 0 and f_idx + 1 < len(ohlc_tf):
                            sub_highs = highs[f_idx+1:]
                            sub_lows = lows[f_idx+1:]
                            if fvg['type'] == 'bullish':
                                if not np.any(sub_lows <= fvg['bottom']):
                                    active_fvgs.append(fvg)
                            else:
                                if not np.any(sub_highs >= fvg['top']):
                                    active_fvgs.append(fvg)
                        else:
                            active_fvgs.append(fvg)
                            
                    results[tf_label] = {
                        'bullish_obs': [ob for ob in bull_obs if not ob['mitigated']],
                        'bearish_obs': [ob for ob in bear_obs if not ob['mitigated']],
                        'fvgs': active_fvgs,
                        'indices': indices
                    }
                except Exception as ex:
                    print(f"Error computing offline {tf_label} SMC: {ex}")

    if results:
        MULTI_TF_SMC_CACHE[spot_symbol] = results
        LAST_MULTI_TF_CACHE_DATE = today_str
        
    return results

def get_current_future(df, index_name):
    # e.g. index_name='nifty' -> 'NIFTY', 'banknifty' -> 'BANKNIFTY'
    prefix = "NIFTY" if index_name.lower() == "nifty" else "BANKNIFTY" if index_name.lower() == "banknifty" else "SENSEX"
    futs = df[df['symbol'].str.contains(f"{prefix}.*FUT", regex=True, na=False)]['symbol'].unique()
    if len(futs) == 0:
        return None
    return sorted(futs)[0]  # nearest expiry

def generate_spot_figure(df, index_name, timeframe='1Min'):
    if df is None or df.empty:
        return go.Figure().update_layout(title="Waiting for tick data...", template='plotly_dark')
        
    fut_symbol = get_current_future(df, index_name)
    if not fut_symbol:
        return go.Figure().update_layout(title=f"Waiting for Futures ticks for {index_name}...", template='plotly_dark')
        
    spot_df = df[df['symbol'] == fut_symbol].copy()
    spot_df.set_index('timestamp', inplace=True)
    spot_df.sort_index(inplace=True)
    
    ohlc = spot_df['ltp'].resample(timeframe).ohlc().dropna()
    if ohlc.empty:
        return go.Figure().update_layout(title=f"Not enough Futures data for {timeframe}...", template='plotly_dark')
        
    price_range = float(ohlc['high'].max() - ohlc['low'].min())
    if price_range == 0: price_range = 10.0

    fig = make_subplots(
        rows=2, cols=1,
        shared_xaxes=True,
        vertical_spacing=0.1,
        row_heights=[0.65, 0.35],
        subplot_titles=(f"{fut_symbol} (Futures) MTF SMC & Volume", "Delta Imbalance / CVD")
    )
    
    idx_str = ohlc.index.strftime('%Y-%m-%d %H:%M:%S').tolist()
    
    fig.add_trace(go.Candlestick(
        x=idx_str,
        open=ohlc['open'].tolist(),
        high=ohlc['high'].tolist(),
        low=ohlc['low'].tolist(),
        close=ohlc['close'].tolist(),
        name='Futures Price',
        increasing_line_color='#00c853',
        decreasing_line_color='#ff1744'
    ), row=1, col=1)
    
    smc_data = get_multi_tf_smc_levels(fut_symbol, spot_df=spot_df)
    
    tf_styles = {
        '4H': {'bull_fill': 'rgba(156, 39, 176, 0.22)', 'bull_border': '#ab47bc', 'bear_fill': 'rgba(233, 30, 99, 0.22)', 'bear_border': '#ec407a'},
        '1H': {'bull_fill': 'rgba(0, 188, 212, 0.20)', 'bull_border': '#26c6da', 'bear_fill': 'rgba(244, 67, 54, 0.20)', 'bear_border': '#ef5350'},
        '15M': {'bull_fill': 'rgba(139, 195, 74, 0.15)', 'bull_border': '#9ccc65', 'bear_fill': 'rgba(255, 112, 67, 0.15)', 'bear_border': '#ff7043'},
        '5M': {'bull_fill': 'rgba(76, 175, 80, 0.15)', 'bull_border': '#4caf50', 'bear_fill': 'rgba(244, 67, 54, 0.15)', 'bear_border': '#f44336'}
    }
    
    spot_price = ohlc['close'].iloc[-1]
    min_zone_price = min(spot_price * 0.96, ohlc['low'].min() * 0.995)
    max_zone_price = max(spot_price * 1.04, ohlc['high'].max() * 1.005)
    
    x_start = idx_str[0] if len(idx_str) > 0 else ""
    x_end = idx_str[-1] if len(idx_str) > 0 else ""
    
    for tf_label in ['4H', '1H', '15M', '5M']:
        if tf_label not in smc_data: continue
        levels = smc_data[tf_label]
        style = tf_styles.get(tf_label, {'bull_fill': 'rgba(0,255,0,0.1)', 'bull_border': 'lime', 'bear_fill': 'rgba(255,0,0,0.1)', 'bear_border': 'red'})
        
        for ob in levels.get('bullish_obs', [])[-4:]:
            if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                ob_t = ob.get('time')
                x0_val = ob_t.strftime('%Y-%m-%d %H:%M:%S') if hasattr(ob_t, 'strftime') else x_start
                if x0_val < x_start: x0_val = x_start
                fig.add_shape(type="rect", x0=x0_val, x1=x_end, y0=ob['zone_low'], y1=ob['zone_high'], fillcolor=style['bull_fill'], line=dict(width=1, color=style['bull_border']), row=1, col=1)
                fig.add_annotation(x=x0_val, y=(ob['zone_low'] + ob['zone_high'])/2, text=f" <b>📍[{tf_label} Bull OB]</b> ", showarrow=True, arrowhead=2, arrowcolor=style['bull_border'], font=dict(color=style['bull_border'], size=8), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=style['bull_border'], borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
        for ob in levels.get('bearish_obs', [])[-4:]:
            if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                ob_t = ob.get('time')
                x0_val = ob_t.strftime('%Y-%m-%d %H:%M:%S') if hasattr(ob_t, 'strftime') else x_start
                if x0_val < x_start: x0_val = x_start
                fig.add_shape(type="rect", x0=x0_val, x1=x_end, y0=ob['zone_low'], y1=ob['zone_high'], fillcolor=style['bear_fill'], line=dict(width=1, color=style['bear_border']), row=1, col=1)
                fig.add_annotation(x=x0_val, y=(ob['zone_low'] + ob['zone_high'])/2, text=f" <b>📍[{tf_label} Bear OB]</b> ", showarrow=True, arrowhead=2, arrowcolor=style['bear_border'], font=dict(color=style['bear_border'], size=8), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=style['bear_border'], borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
        
        for fvg in levels.get('fvgs', [])[-4:]:
            if fvg['top'] >= min_zone_price and fvg['bottom'] <= max_zone_price:
                is_bull = (fvg['type'] == 'bullish')
                fvg_fill = "rgba(255, 235, 59, 0.15)" if is_bull else "rgba(255, 64, 129, 0.15)"
                fvg_border = "#ffeb3b" if is_bull else "#ff4081"
                fvg_t = fvg.get('time')
                x0_val = fvg_t.strftime('%Y-%m-%d %H:%M:%S') if hasattr(fvg_t, 'strftime') else x_start
                if x0_val < x_start: x0_val = x_start
                txt = f" <i>📍[{tf_label} {'Bull' if is_bull else 'Bear'} FVG]</i> "
                fig.add_shape(type="rect", x0=x0_val, x1=x_end, y0=fvg['bottom'], y1=fvg['top'], fillcolor=fvg_fill, line=dict(width=1, color=fvg_border, dash="dash"), row=1, col=1)
                fig.add_annotation(x=x0_val, y=(fvg['bottom'] + fvg['top'])/2, text=txt, showarrow=True, arrowhead=2, arrowcolor=fvg_border, font=dict(color=fvg_border, size=7), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=fvg_border, borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)

                
    if 'buy_vol' in spot_df.columns and 'sell_vol' in spot_df.columns:
        lot_size = 65 if index_name.lower() == 'nifty' else 30 if index_name.lower() == 'banknifty' else 20
        bar_stats = spot_df.groupby(pd.Grouper(freq=timeframe))[['buy_vol', 'sell_vol']].sum()
        bar_stats['delta'] = (bar_stats['buy_vol'] - bar_stats['sell_vol']) / lot_size
        bar_stats['cvd'] = bar_stats['delta'].cumsum()
        
        fig.add_trace(go.Bar(x=bar_stats.index.strftime('%Y-%m-%d %H:%M:%S'), y=bar_stats['delta'], name='Delta', marker_color=['#00c853' if d > 0 else '#ff1744' for d in bar_stats['delta']]), row=2, col=1)
        fig.add_trace(go.Scatter(x=bar_stats.index.strftime('%Y-%m-%d %H:%M:%S'), y=bar_stats['cvd'], name='CVD', mode='lines', line=dict(color='yellow', width=2)), row=2, col=1)

    fig.update_layout(template='plotly_dark', dragmode='pan', height=800, margin=dict(l=40, r=40, t=25, b=25), xaxis_rangeslider_visible=False)
    x_range = None
    if spot_df is not None and not spot_df.empty:
        t_min = spot_df.index.min() if isinstance(spot_df.index, pd.DatetimeIndex) else spot_df['timestamp'].min()
        t_max = spot_df.index.max() if isinstance(spot_df.index, pd.DatetimeIndex) else spot_df['timestamp'].max()
        x_range = [pd.to_datetime(t_min).strftime('%Y-%m-%d %H:%M:%S'), pd.to_datetime(t_max).strftime('%Y-%m-%d %H:%M:%S')]
    fig.update_xaxes(
        range=x_range,
        type='date',
        showticklabels=True,
        rangebreaks=[
            dict(bounds=["sat", "mon"]),
            dict(bounds=[15.5, 9.25], pattern="hour")
        ]
    )
    fig.update_yaxes(showticklabels=True)
    return fig





def generate_spot_figure(df, index_name, timeframe='1Min'):
    if df is None or df.empty:
        return go.Figure().update_layout(title="Waiting for tick data...", template='plotly_dark')
        
    spot_symbol = "NSE:NIFTY 50" if index_name.lower() == "nifty" else "NSE:NIFTY BANK" if index_name.lower() == "banknifty" else "BSE:SENSEX"
    
    spot_df = df[df['symbol'] == spot_symbol].copy()
    if spot_df.empty:
        spot_df = df[df['symbol'].str.contains("NIFTY 50|BANK|SENSEX", regex=True, na=False)].copy()
        
    if spot_df.empty:
        return go.Figure().update_layout(title=f"Waiting for Spot ticks for {index_name}...", template='plotly_dark')
        
    spot_df.set_index('timestamp', inplace=True)
    spot_df.sort_index(inplace=True)
    
    ohlc = spot_df['ltp'].resample(timeframe).ohlc().dropna()
    if ohlc.empty:
        return go.Figure().update_layout(title=f"Not enough Spot data for {timeframe}...", template='plotly_dark')
        
    price_range = float(ohlc['high'].max() - ohlc['low'].min())
    if price_range == 0: price_range = 10.0

    lot_size = 65 if index_name.lower() == 'nifty' else 30 if index_name.lower() == 'banknifty' else 20
    step = 50 if index_name.lower() == 'nifty' else 100
    
    latest_spot = ohlc['close'].iloc[-1]
    current_atm = round(latest_spot / step) * step
    atm_strikes = [current_atm + (i * step) for i in range(-3, 4)] # ATM +- 3
    
    opts_df = df[df['symbol'] != spot_symbol].copy()
    
    ce_oi_change_series = pd.Series(0, index=ohlc.index)
    pe_oi_change_series = pd.Series(0, index=ohlc.index)
    
    if not opts_df.empty and 'buy_vol' in opts_df.columns:
        opts_df.set_index('timestamp', inplace=True)
        opts_df.sort_index(inplace=True)
        
        atm_mask = opts_df['symbol'].apply(lambda s: any(str(int(st)) in s for st in atm_strikes))
        target_opts = opts_df[atm_mask]
        
        if not target_opts.empty:
            ce_mask = target_opts['symbol'].str.contains('CE', na=False)
            pe_mask = target_opts['symbol'].str.contains('PE', na=False)
            
            ce_df = target_opts[ce_mask]
            pe_df = target_opts[pe_mask]
            
            ce_stats = ce_df.groupby(pd.Grouper(freq=timeframe))[['buy_vol', 'sell_vol']].sum().reindex(ohlc.index).fillna(0)
            pe_stats = pe_df.groupby(pd.Grouper(freq=timeframe))[['buy_vol', 'sell_vol']].sum().reindex(ohlc.index).fillna(0)
            
            # Net buying pressure: CE buys + PE sells (Bullish)
            # Net selling pressure: CE sells + PE buys (Bearish)
            buy_lots = ((ce_stats['buy_vol'] + pe_stats['sell_vol']) / lot_size).round()
            sell_lots = ((ce_stats['sell_vol'] + pe_stats['buy_vol']) / lot_size).round()
            
            if 'oi' in target_opts.columns:
                if not ce_df.empty:
                    ce_oi_df = ce_df.groupby([pd.Grouper(freq=timeframe), 'symbol'])['oi'].last().unstack().ffill().fillna(0)
                    total_ce_oi = ce_oi_df.sum(axis=1).reindex(ohlc.index).ffill()
                    ce_oi_change_series = (total_ce_oi.groupby(total_ce_oi.index.date).diff().fillna(0) / lot_size).round()
                
                if not pe_df.empty:
                    pe_oi_df = pe_df.groupby([pd.Grouper(freq=timeframe), 'symbol'])['oi'].last().unstack().ffill().fillna(0)
                    total_pe_oi = pe_oi_df.sum(axis=1).reindex(ohlc.index).ffill()
                    pe_oi_change_series = (total_pe_oi.groupby(total_pe_oi.index.date).diff().fillna(0) / lot_size).round()
                
    net_delta = buy_lots - sell_lots
    cvd = net_delta.cumsum()
    
    fig = make_subplots(
        rows=3, cols=1,
        shared_xaxes=False,
        vertical_spacing=0.15,
        row_heights=[0.4, 0.3, 0.3],
        subplot_titles=(f"{spot_symbol} (Spot) SMC + ATM±3 Orderflow", "ATM±3 Delta & CVD (Lots)", "ATM±3 Net OI Change (Lots)")
    )
    
    idx_str = ohlc.index.strftime('%Y-%m-%d %H:%M:%S').tolist()
    
    fig.add_trace(go.Candlestick(
        x=idx_str,
        open=ohlc['open'].tolist(),
        high=ohlc['high'].tolist(),
        low=ohlc['low'].tolist(),
        close=ohlc['close'].tolist(),
        name='Spot Price',
        increasing_line_color='#00c853',
        decreasing_line_color='#ff1744'
    ), row=1, col=1)
    
    # SMC Levels
    smc_data = get_multi_tf_smc_levels(spot_symbol, spot_df=spot_df)
    tf_styles = {
        '4H': {'bull_fill': 'rgba(156, 39, 176, 0.22)', 'bull_border': '#ab47bc', 'bear_fill': 'rgba(233, 30, 99, 0.22)', 'bear_border': '#ec407a'},
        '1H': {'bull_fill': 'rgba(0, 188, 212, 0.20)', 'bull_border': '#26c6da', 'bear_fill': 'rgba(244, 67, 54, 0.20)', 'bear_border': '#ef5350'},
        '15M': {'bull_fill': 'rgba(139, 195, 74, 0.15)', 'bull_border': '#9ccc65', 'bear_fill': 'rgba(255, 112, 67, 0.15)', 'bear_border': '#ff7043'},
        '5M': {'bull_fill': 'rgba(76, 175, 80, 0.15)', 'bull_border': '#4caf50', 'bear_fill': 'rgba(244, 67, 54, 0.15)', 'bear_border': '#f44336'}
    }
    
    spot_price = ohlc['close'].iloc[-1]
    min_zone_price = min(spot_price * 0.96, ohlc['low'].min() * 0.995)
    max_zone_price = max(spot_price * 1.04, ohlc['high'].max() * 1.005)
    x_start = idx_str[0] if len(idx_str) > 0 else ""
    x_end = idx_str[-1] if len(idx_str) > 0 else ""
    
    for tf_label in ['4H', '1H', '15M', '5M']:
        if tf_label not in smc_data: continue
        levels = smc_data[tf_label]
        style = tf_styles.get(tf_label, {'bull_fill': 'rgba(0,255,0,0.1)', 'bull_border': 'lime', 'bear_fill': 'rgba(255,0,0,0.1)', 'bear_border': 'red'})
        
        for ob in levels.get('bullish_obs', [])[-4:]:
            if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                fig.add_shape(type="rect", x0=x_start, x1=x_end, y0=ob['zone_low'], y1=ob['zone_high'], fillcolor=style['bull_fill'], line=dict(width=1, color=style['bull_border']), row=1, col=1)
                fig.add_annotation(x=x_start, y=(ob['zone_low'] + ob['zone_high'])/2, text=f" <b>[{tf_label} Bull OB]</b> ", showarrow=False, font=dict(color=style['bull_border'], size=8), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=style['bull_border'], borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
        for ob in levels.get('bearish_obs', [])[-4:]:
            if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                fig.add_shape(type="rect", x0=x_start, x1=x_end, y0=ob['zone_low'], y1=ob['zone_high'], fillcolor=style['bear_fill'], line=dict(width=1, color=style['bear_border']), row=1, col=1)
                fig.add_annotation(x=x_start, y=(ob['zone_low'] + ob['zone_high'])/2, text=f" <b>[{tf_label} Bear OB]</b> ", showarrow=False, font=dict(color=style['bear_border'], size=8), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=style['bear_border'], borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
        for fvg in levels.get('fvgs', [])[-4:]:
            if fvg['top'] >= min_zone_price and fvg['bottom'] <= max_zone_price:
                is_bull = (fvg['type'] == 'bullish')
                fvg_fill = "rgba(255, 235, 59, 0.15)" if is_bull else "rgba(255, 64, 129, 0.15)"
                fvg_border = "#ffeb3b" if is_bull else "#ff4081"
                txt = f" <i>[{tf_label} {'Bull' if is_bull else 'Bear'} FVG]</i> "
                fig.add_shape(type="rect", x0=x_start, x1=x_end, y0=fvg['bottom'], y1=fvg['top'], fillcolor=fvg_fill, line=dict(width=1, color=fvg_border, dash="dash"), row=1, col=1)
                fig.add_annotation(x=x_start, y=(fvg['bottom'] + fvg['top'])/2, text=txt, showarrow=False, font=dict(color=fvg_border, size=7), bgcolor="rgba(20, 20, 20, 0.85)", bordercolor=fvg_border, borderwidth=1, xanchor="left", yanchor="middle", row=1, col=1)
                
    # Plot CVD & Delta
    fig.add_trace(go.Bar(x=idx_str, y=net_delta.tolist(), name='Delta', marker_color=['#00c853' if d > 0 else '#ff1744' for d in net_delta]), row=2, col=1)
    fig.add_trace(go.Scatter(x=idx_str, y=cvd.tolist(), name='CVD', mode='lines', line=dict(color='yellow', width=2)), row=2, col=1)
    
    # Plot OI Change
    fig.add_trace(go.Bar(x=idx_str, y=oi_change_series.tolist(), name='OI Change', marker_color=['cyan' if d > 0 else 'orange' for d in oi_change_series]), row=3, col=1)

    fig.update_layout(template='plotly_dark', dragmode='pan', height=1000, margin=dict(l=40, r=40, t=25, b=25), xaxis_rangeslider_visible=False)
    x_range = None
    if spot_df is not None and not spot_df.empty:
        t_min = spot_df.index.min() if isinstance(spot_df.index, pd.DatetimeIndex) else spot_df['timestamp'].min()
        t_max = spot_df.index.max() if isinstance(spot_df.index, pd.DatetimeIndex) else spot_df['timestamp'].max()
        x_range = [pd.to_datetime(t_min).strftime('%Y-%m-%d %H:%M:%S'), pd.to_datetime(t_max).strftime('%Y-%m-%d %H:%M:%S')]
    fig.update_xaxes(
        matches='x',
        range=x_range,
        type='date',
        showticklabels=True,
        rangebreaks=[
            dict(bounds=["sat", "mon"]),
            dict(bounds=[15.5, 9.25], pattern="hour")
        ]
    )

    fig.update_yaxes(showticklabels=True)
    return fig

@app.route("/api/chart/<index_name>/spot/<timeframe>")
def get_spot_chart(index_name, timeframe):
    global MULTI_DAY_TICK_CACHE
    
    today_str = pd.Timestamp.now().strftime("%Y%m%d")
    cache_key = f"{index_name}_{today_str}"
    
    if cache_key not in MULTI_DAY_TICK_CACHE:
        multi_df = load_multi_day_tick_data(index_name, days=10)
        MULTI_DAY_TICK_CACHE[cache_key] = multi_df
        
    live_df = load_tick_data(index_name)
    hist_df = MULTI_DAY_TICK_CACHE.get(cache_key)
    
    if hist_df is not None and live_df is not None:
        df = pd.concat([hist_df, live_df]).drop_duplicates(subset=['timestamp', 'symbol'], keep='last')
    elif hist_df is not None:
        df = hist_df
    else:
        df = live_df
        
    fig = generate_spot_figure(df, index_name, timeframe)
    return json.dumps(fig, cls=plotly.utils.PlotlyJSONEncoder)


MULTI_DAY_TICK_CACHE = {}

@app.route("/api/chart/<index_name>/oi/<timeframe>")
def get_oi_chart(index_name, timeframe):
    global MULTI_DAY_TICK_CACHE
    
    # Cache multi-day data to avoid slow reads on every poll
    today_str = pd.Timestamp.now().strftime("%Y%m%d")
    cache_key = f"{index_name}_{today_str}"
    
    if cache_key not in MULTI_DAY_TICK_CACHE:
        multi_df = load_multi_day_tick_data(index_name, days=10)
        MULTI_DAY_TICK_CACHE[cache_key] = multi_df
    
    # We still want the absolute latest live ticks, so we append the live cached df to the historical
    live_df = load_tick_data(index_name)
    hist_df = MULTI_DAY_TICK_CACHE.get(cache_key)
    
    if hist_df is not None and live_df is not None:
        # Combine historical and live, dropping duplicates
        df = pd.concat([hist_df, live_df]).drop_duplicates(subset=['timestamp', 'symbol'], keep='last')
    elif hist_df is not None:
        df = hist_df
    else:
        df = live_df

    if df is None or df.empty:
        return json.dumps(go.Figure().update_layout(title="Waiting for tick data...", template='plotly_dark'), cls=plotly.utils.PlotlyJSONEncoder)
        
    spot_symbol = "NSE:NIFTY 50" if index_name.lower() == "nifty" else "NSE:NIFTY BANK" if index_name.lower() == "banknifty" else "BSE:SENSEX"
    spot_df = df[df['symbol'] == spot_symbol].copy()
    if spot_df.empty:
        spot_df = df[df['symbol'].str.contains("NIFTY 50|BANK|SENSEX", regex=True, na=False)].copy()
        
    if spot_df.empty:
        return json.dumps(go.Figure(), cls=plotly.utils.PlotlyJSONEncoder)
        
    spot_df.set_index('timestamp', inplace=True)
    spot_df.sort_index(inplace=True)
    ohlc = spot_df['ltp'].resample(timeframe).last().dropna()
    
    step = 50 if index_name.lower() == 'nifty' else 100
    latest_spot = ohlc.iloc[-1]
    current_atm = round(latest_spot / step) * step
    atm_strikes = [current_atm + (i * step) for i in range(-3, 4)]
    
    opts_df = df[df['symbol'] != spot_symbol].copy()
    if opts_df.empty or 'oi' not in opts_df.columns:
        return json.dumps(go.Figure(), cls=plotly.utils.PlotlyJSONEncoder)
        
    opts_df.set_index('timestamp', inplace=True)
    opts_df.sort_index(inplace=True)
    
    atm_mask = opts_df['symbol'].apply(lambda s: any(str(int(st)) in s for st in atm_strikes))
    target_opts = opts_df[atm_mask]
    
    ce_mask = target_opts['symbol'].str.contains('CE', na=False)
    pe_mask = target_opts['symbol'].str.contains('PE', na=False)
    
    ce_df = target_opts[ce_mask]
    pe_df = target_opts[pe_mask]
    
    # Resample to get end-of-candle absolute OI
    ce_oi_abs = ce_df.groupby([pd.Grouper(freq=timeframe), 'symbol'])['oi'].last().unstack().ffill().fillna(0).sum(axis=1)
    pe_oi_abs = pe_df.groupby([pd.Grouper(freq=timeframe), 'symbol'])['oi'].last().unstack().ffill().fillna(0).sum(axis=1)
    
    ce_oi_abs = ce_oi_abs.reindex(ohlc.index).ffill()
    pe_oi_abs = pe_oi_abs.reindex(ohlc.index).ffill()
    
    # Cumulative OI from Start of Day (morning 09:15 baseline for each day)
    ce_cum_oi = ce_oi_abs.groupby(ce_oi_abs.index.date, group_keys=False).apply(lambda g: g - g.iloc[0] if len(g) > 0 else g)
    pe_cum_oi = pe_oi_abs.groupby(pe_oi_abs.index.date, group_keys=False).apply(lambda g: g - g.iloc[0] if len(g) > 0 else g)
    
    # Change per candle, grouped by date to avoid overnight gap spikes ruining the scale
    ce_change = ce_oi_abs.groupby(ce_oi_abs.index.date, group_keys=False).diff().fillna(0)
    pe_change = pe_oi_abs.groupby(pe_oi_abs.index.date, group_keys=False).diff().fillna(0)
    
    fig = make_subplots(
        rows=2, cols=1,
        shared_xaxes=True,
        vertical_spacing=0.1,
        row_heights=[0.5, 0.5],
        subplot_titles=("Cumulative OI Change from Morning (ATM±3)", "OI Change per Candle (ATM±3)")
    )
    
    idx_str = ohlc.index.strftime('%Y-%m-%d %H:%M:%S').tolist()
    
    # Top Panel: Cumulative OI Change from Morning Start
    fig.add_trace(go.Scatter(x=idx_str, y=ce_cum_oi.tolist(), name='CE Cumulative OI', mode='lines', line=dict(color='#ff1744', width=2)), row=1, col=1)
    fig.add_trace(go.Scatter(x=idx_str, y=pe_cum_oi.tolist(), name='PE Cumulative OI', mode='lines', line=dict(color='#00c853', width=2)), row=1, col=1)
    
    # Bottom Panel: Net change per candle
    fig.add_trace(go.Bar(x=idx_str, y=pe_change.tolist(), name='PE OI Change', marker_color='rgba(0, 200, 83, 0.7)'), row=2, col=1)
    fig.add_trace(go.Bar(x=idx_str, y=ce_change.tolist(), name='CE OI Change', marker_color='rgba(255, 23, 68, 0.7)'), row=2, col=1)
    
    fig.update_layout(template='plotly_dark', dragmode='pan', height=800, margin=dict(l=40, r=40, t=30, b=25), barmode='group')
    x_range = None
    if not ohlc.empty:
        x_range = [ohlc.index.min().strftime('%Y-%m-%d %H:%M:%S'), ohlc.index.max().strftime('%Y-%m-%d %H:%M:%S')]
    fig.update_xaxes(
        range=x_range,
        type='date',
        showticklabels=True,
        rangebreaks=[
            dict(bounds=["sat", "mon"]),
            dict(bounds=[15.5, 9.25], pattern="hour")
        ]
    )
    fig.update_yaxes(showticklabels=True)
    return json.dumps(fig, cls=plotly.utils.PlotlyJSONEncoder)

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/api/symbols/<index_name>")
def get_symbols(index_name):
    df = load_tick_data(index_name)
    if df is None or df.empty:
        return jsonify({'symbols': [], 'atm_pe': '', 'atm_ce': ''})
    
    symbols = df['symbol'].unique().tolist()
    
    underlying_sym = None
    if index_name.lower() == 'nifty':
        underlying_sym = 'NSE:NIFTY 50'
    elif index_name.lower() == 'banknifty':
        underlying_sym = 'NSE:NIFTY BANK'
    elif index_name.lower() == 'sensex':
        underlying_sym = 'BSE:SENSEX'
        
    atm_strike = None
    if underlying_sym and underlying_sym in symbols:
        spot_df = df[df['symbol'] == underlying_sym]
        if not spot_df.empty:
            spot_price = spot_df['ltp'].iloc[-1]
            if index_name.lower() == 'nifty':
                atm_strike = round(spot_price / 50) * 50
            elif index_name.lower() == 'banknifty':
                atm_strike = round(spot_price / 100) * 100
            elif index_name.lower() == 'sensex':
                atm_strike = round(spot_price / 100) * 100
                
    atm_pe = ''
    atm_ce = ''
    if atm_strike:
        pe_matches = [s for s in symbols if str(int(atm_strike)) in s and 'PE' in s]
        if pe_matches: atm_pe = pe_matches[0]
        
        ce_matches = [s for s in symbols if str(int(atm_strike)) in s and 'CE' in s]
        if ce_matches: atm_ce = ce_matches[0]
        
    return jsonify({
        'symbols': symbols,
        'atm_pe': atm_pe,
        'atm_ce': atm_ce
    })

PROFILE_LEVELS_CACHE = {}
profile_cache_lock = threading.Lock()

def compute_profile_levels(spot_df, fut_df, index_name, timeframe='5Min'):
    """
    Computes Point of Control (POC), Value Area High (VAH), and Value Area Low (VAL)
    based on both Market Profile (TPO Profile) and Volume Profile (VP).
    - For Intraday (1M, 5M, 15M): computes developing daily session TPO & VP, Initial Balance (IB), and d-1 POC.
    - For Macro / Swing (1H, 4H): computes Multi-Day Composite Volume Profile (C-VPOC, C-VAH, C-VAL),
      Composite TPO Profile (C-TPOC, C-TVAH, C-TVAL), and active Naked POCs (untested prior day POCs).
    Cached by (index_name, latest_session_timestamp, data_length, is_macro) for sub-millisecond response.
    """
    if spot_df is None or spot_df.empty:
        return {}

    try:
        if 'timestamp' in spot_df.columns:
            spot_df = spot_df.copy()
            spot_df['timestamp'] = pd.to_datetime(spot_df['timestamp'])
            spot_df.set_index('timestamp', inplace=True)
            spot_df.sort_index(inplace=True)

        if fut_df is not None and not fut_df.empty and 'timestamp' in fut_df.columns:
            fut_df = fut_df.copy()
            fut_df['timestamp'] = pd.to_datetime(fut_df['timestamp'])
            fut_df.set_index('timestamp', inplace=True)
            fut_df.sort_index(inplace=True)

        step = 5.0 if index_name.lower() == 'nifty' else 25.0 if index_name.lower() == 'banknifty' else 50.0
        dates = sorted(pd.Series(spot_df.index.date).unique())
        if not dates:
            return {}
        latest_date = dates[-1]
        is_macro = str(timeframe).lower() in ['1h', '60min', '4h', '240min']
        cache_key = (index_name.lower(), str(latest_date), len(spot_df), is_macro)

        with profile_cache_lock:
            if cache_key in PROFILE_LEVELS_CACHE:
                return PROFILE_LEVELS_CACHE[cache_key]

        # --- 1. Multi-Day Composite Volume Profile & Naked POCs ---
        comp_vp_poc, comp_vp_vah, comp_vp_val = None, None, None
        naked_pocs = []

        if fut_df is not None and not fut_df.empty:
            fut_all = fut_df.copy()
            fut_all['trade_vol'] = fut_all.get('buy_vol', 0) + fut_all.get('sell_vol', 0)
            fut_all['p_bin'] = (fut_all['ltp'] / step).round() * step
            comp_fut_vp = fut_all.groupby('p_bin')['trade_vol'].sum().sort_index()

            if not comp_fut_vp.empty and comp_fut_vp.sum() > 0:
                comp_vp_poc = float(comp_fut_vp.idxmax())
                tgt_vol = comp_fut_vp.sum() * 0.70
                cum_c = 0
                va_cbins = []
                for p, v in comp_fut_vp.sort_values(ascending=False).items():
                    cum_c += v
                    va_cbins.append(p)
                    if cum_c >= tgt_vol:
                        break
                comp_vp_vah = float(max(va_cbins)) if va_cbins else comp_vp_poc
                comp_vp_val = float(min(va_cbins)) if va_cbins else comp_vp_poc

            # Compute Naked POCs (Virgin POCs from previous days that have not been re-tested)
            daily_pocs = []
            for d in dates:
                day_fut = fut_all[fut_all.index.date == d]
                if day_fut.empty:
                    continue
                day_vp = day_fut.groupby('p_bin')['trade_vol'].sum()
                if day_vp.empty or day_vp.sum() == 0:
                    continue
                daily_pocs.append((d, float(day_vp.idxmax())))

            for i, (d_i, poc_i) in enumerate(daily_pocs[:-1]):
                tested = False
                for j in range(i + 1, len(daily_pocs)):
                    d_j = daily_pocs[j][0]
                    day_j_spot = spot_df[spot_df.index.date == d_j]
                    if not day_j_spot.empty:
                        low_j = day_j_spot['ltp'].min()
                        high_j = day_j_spot['ltp'].max()
                        if low_j <= poc_i <= high_j:
                            tested = True
                            break
                if not tested:
                    naked_pocs.append({'date': str(d_i), 'poc': round(poc_i, 1)})

        # --- 2. Multi-Day Composite TPO Profile ---
        spot_30m_all = spot_df['ltp'].resample('30min').agg(['min', 'max']).dropna()
        comp_tpo = {}
        for _, row in spot_30m_all.iterrows():
            p_min = int(np.floor(row['min'] / step) * step)
            p_max = int(np.ceil(row['max'] / step) * step)
            for p in range(p_min, p_max + int(step), int(step)):
                comp_tpo[p] = comp_tpo.get(p, 0) + 1
        s_tpo_all = pd.Series(comp_tpo).sort_index()
        comp_tpo_poc = float(s_tpo_all.idxmax()) if not s_tpo_all.empty else None
        tgt_tpo_all = s_tpo_all.sum() * 0.70
        cum_tall = 0
        va_tall = []
        for p, cnt in s_tpo_all.sort_values(ascending=False).items():
            cum_tall += cnt
            va_tall.append(p)
            if cum_tall >= tgt_tpo_all:
                break
        comp_tpo_vah = float(max(va_tall)) if va_tall else comp_tpo_poc
        comp_tpo_val = float(min(va_tall)) if va_tall else comp_tpo_poc

        # --- 3. Intraday Session Profile (Today) ---
        spot_today = spot_df[spot_df.index.date == latest_date]
        spot_tpo_poc, spot_tpo_vah, spot_tpo_val = None, None, None
        ib_high, ib_low = None, None
        fut_vp_poc, fut_vp_vah, fut_vp_val = None, None, None
        fut_tpo_poc, fut_tpo_vah, fut_tpo_val = None, None, None
        spot_vp_poc, spot_vp_vah, spot_vp_val = None, None, None

        if not spot_today.empty:
            spot_30m = spot_today['ltp'].resample('30min').agg(['min', 'max']).dropna()
            tpo_spot = {}
            for _, row in spot_30m.iterrows():
                p_min = int(np.floor(row['min'] / step) * step)
                p_max = int(np.ceil(row['max'] / step) * step)
                for p in range(p_min, p_max + int(step), int(step)):
                    tpo_spot[p] = tpo_spot.get(p, 0) + 1

            s_tpo = pd.Series(tpo_spot).sort_index()
            spot_tpo_poc = float(s_tpo.idxmax()) if not s_tpo.empty else None
            tot_tpo = s_tpo.sum()
            tgt_tpo = tot_tpo * 0.70
            cum = 0
            va_tpo = []
            for p, cnt in s_tpo.sort_values(ascending=False).items():
                cum += cnt
                va_tpo.append(p)
                if cum >= tgt_tpo:
                    break
            spot_tpo_vah = float(max(va_tpo)) if va_tpo else spot_tpo_poc
            spot_tpo_val = float(min(va_tpo)) if va_tpo else spot_tpo_poc

            # Initial Balance (09:15 - 10:15)
            ib_df = spot_today.between_time('09:15', '10:15')
            ib_high = float(ib_df['ltp'].max()) if not ib_df.empty else None
            ib_low = float(ib_df['ltp'].min()) if not ib_df.empty else None

            if fut_df is not None and not fut_df.empty:
                fut_today = fut_df[fut_df.index.date == latest_date].copy()
                if not fut_today.empty:
                    fut_today['trade_vol'] = fut_today.get('buy_vol', 0) + fut_today.get('sell_vol', 0)
                    fut_today['p_bin'] = (fut_today['ltp'] / step).round() * step
                    
                    # Futures VP
                    fut_vp = fut_today.groupby('p_bin')['trade_vol'].sum().sort_index()
                    if not fut_vp.empty and fut_vp.sum() > 0:
                        fut_vp_poc = float(fut_vp.idxmax())
                        tgt_fvol = fut_vp.sum() * 0.70
                        cum_v = 0
                        va_vp = []
                        for p, v in fut_vp.sort_values(ascending=False).items():
                            cum_v += v
                            va_vp.append(p)
                            if cum_v >= tgt_fvol:
                                break
                        fut_vp_vah = float(max(va_vp)) if va_vp else fut_vp_poc
                        fut_vp_val = float(min(va_vp)) if va_vp else fut_vp_poc

                    # Futures TPO
                    fut_30m = fut_today['ltp'].resample('30min').agg(['min', 'max']).dropna()
                    tpo_fut = {}
                    for _, row in fut_30m.iterrows():
                        p_min = int(np.floor(row['min'] / step) * step)
                        p_max = int(np.ceil(row['max'] / step) * step)
                        for p in range(p_min, p_max + int(step), int(step)):
                            tpo_fut[p] = tpo_fut.get(p, 0) + 1
                    s_tpo_f = pd.Series(tpo_fut).sort_index()
                    if not s_tpo_f.empty:
                        fut_tpo_poc = float(s_tpo_f.idxmax())
                        cum_f = 0
                        va_f = []
                        for p, cnt in s_tpo_f.sort_values(ascending=False).items():
                            cum_f += cnt
                            va_f.append(p)
                            if cum_f >= s_tpo_f.sum() * 0.70:
                                break
                        fut_tpo_vah = float(max(va_f)) if va_f else fut_tpo_poc
                        fut_tpo_val = float(min(va_f)) if va_f else fut_tpo_poc

                    # Spot Volume Profile (1m Spot candles combined with 1m Futures volume)
                    spot_1m = spot_today['ltp'].resample('1min').ohlc().dropna()
                    fut_1m_vol = fut_today['trade_vol'].resample('1min').sum().reindex(spot_1m.index).fillna(0)
                    typ_prices = ((spot_1m['high'] + spot_1m['low'] + spot_1m['close']) / (3.0 * step)).round() * step
                    spot_vp_series = fut_1m_vol.groupby(typ_prices).sum()
                    if not spot_vp_series.empty and spot_vp_series.sum() > 0:
                        spot_vp_poc = float(spot_vp_series.idxmax())
                        tgt_svol = spot_vp_series.sum() * 0.70
                        cum_sv = 0
                        va_svp = []
                        for p, v in spot_vp_series.sort_values(ascending=False).items():
                            cum_sv += v
                            va_svp.append(p)
                            if cum_sv >= tgt_svol:
                                break
                        spot_vp_vah = float(max(va_svp)) if va_svp else spot_vp_poc
                        spot_vp_val = float(min(va_svp)) if va_svp else spot_vp_poc

        # --- 4. Previous Session Profile ---
        prev_levels = {}
        if len(dates) >= 2:
            prev_date = dates[-2]
            spot_prev = spot_df[spot_df.index.date == prev_date]
            if not spot_prev.empty:
                spot_30m_p = spot_prev['ltp'].resample('30min').agg(['min', 'max']).dropna()
                tpo_prev = {}
                for _, row in spot_30m_p.iterrows():
                    p_min = int(np.floor(row['min'] / step) * step)
                    p_max = int(np.ceil(row['max'] / step) * step)
                    for p in range(p_min, p_max + int(step), int(step)):
                        tpo_prev[p] = tpo_prev.get(p, 0) + 1
                s_tpo_p = pd.Series(tpo_prev).sort_index()
                if not s_tpo_p.empty:
                    prev_poc = float(s_tpo_p.idxmax())
                    cum_p = 0
                    va_p = []
                    for p, cnt in s_tpo_p.sort_values(ascending=False).items():
                        cum_p += cnt
                        va_p.append(p)
                        if cum_p >= s_tpo_p.sum() * 0.70:
                            break
                    prev_levels['prev_spot_tpo'] = {
                        'poc': prev_poc,
                        'vah': float(max(va_p)) if va_p else prev_poc,
                        'val': float(min(va_p)) if va_p else prev_poc
                    }

        res = {
            'timeframe': timeframe,
            'is_composite': is_macro,
            'date': str(latest_date),
            'spot_tpo': {'poc': spot_tpo_poc, 'vah': spot_tpo_vah, 'val': spot_tpo_val},
            'spot_vp': {'poc': spot_vp_poc or fut_vp_poc, 'vah': spot_vp_vah or fut_vp_vah, 'val': spot_vp_val or fut_vp_val},
            'fut_tpo': {'poc': fut_tpo_poc or spot_tpo_poc, 'vah': fut_tpo_vah or spot_tpo_vah, 'val': fut_tpo_val or spot_tpo_val},
            'fut_vp': {'poc': fut_vp_poc, 'vah': fut_vp_vah, 'val': fut_vp_val},
            'initial_balance': {'ib_high': ib_high, 'ib_low': ib_low},
            'composite': {
                'vp_poc': comp_vp_poc,
                'vp_vah': comp_vp_vah,
                'vp_val': comp_vp_val,
                'tpo_poc': comp_tpo_poc,
                'tpo_vah': comp_tpo_vah,
                'tpo_val': comp_tpo_val
            },
            'naked_pocs': naked_pocs,
            **prev_levels
        }

        with profile_cache_lock:
            if len(PROFILE_LEVELS_CACHE) > 50:
                PROFILE_LEVELS_CACHE.clear()
            PROFILE_LEVELS_CACHE[cache_key] = res

        return res
    except Exception as e:
        print(f"Error computing profile levels: {e}")
        return {}

def compute_strike_oi_frames(opts_res, ohlc, step, lot_size):
    """
    Computes per-timestamp, per-strike Open Interest, Intraday OI Change, Buy/Sell Orderflow,
    4-Quadrant OI Action tags (LB/SB/SC/LU), Above/Below Spot OI Weights, and Black-Scholes Gamma Flip
    for all trading sessions present in both ohlc and opts_res.
    """
    if opts_res is None or opts_res.empty or ohlc is None or ohlc.empty:
        return {}
    try:
        ohlc_dates = set(ohlc.index.date)
        opt_dates = set(opts_res['date'].dropna().unique())
        active_dates = sorted(ohlc_dates & opt_dates)
        if not active_dates:
            return {}

        def _quad_tags(d_row, up_row, b_row, s_row):
            tags = []
            for j in range(len(d_row)):
                dv = d_row[j]
                is_buy = (b_row[j] > s_row[j]) or (b_row[j] == s_row[j] and up_row[j])
                if dv >= 0:
                    tags.append("LB" if is_buy else "SB")
                else:
                    tags.append("SC" if is_buy else "LU")
            return tags

        frames = {}

        for day_dt in active_dates:
            day_ohlc = ohlc[ohlc.index.date == day_dt]
            if day_ohlc.empty:
                continue
            day_ts = day_ohlc.index

            t_opts = opts_res[(opts_res['date'] == day_dt) & opts_res['strike'].notna()].copy()
            if t_opts.empty:
                continue

            if 'open_oi' not in t_opts.columns:
                t_opts = t_opts.copy()
                t_opts['open_oi'] = np.nan
            else:
                t_opts = t_opts.copy()
                t_opts['open_oi'] = pd.to_numeric(t_opts['open_oi'], errors='coerce').replace(0.0, np.nan)
            grp = t_opts.groupby(['timestamp', 'strike', 'opt_type'], as_index=False).agg(
                oi=('oi', 'last'),
                open_oi=('open_oi', 'first'),
                buy_vol=('buy_vol', 'sum'),
                sell_vol=('sell_vol', 'sum'),
                opt_open=('opt_open', 'first'),
                opt_close=('opt_close', 'last')
            )

            ce_df = grp[grp['opt_type'] == 'CE']
            pe_df = grp[grp['opt_type'] == 'PE']
            if ce_df.empty or pe_df.empty:
                continue

            all_strikes = sorted(grp['strike'].unique().tolist())
            if not all_strikes:
                continue

            def _build_mats(sub_df):
                oi_m = sub_df.pivot(index='timestamp', columns='strike', values='oi').reindex(index=day_ts, columns=all_strikes).ffill().fillna(0.0)
                fallback_open = oi_m.replace(0.0, np.nan).bfill().iloc[0].fillna(0.0)
                if 'open_oi' in sub_df.columns:
                    ooi_s = pd.to_numeric(
                        sub_df.pivot(index='timestamp', columns='strike', values='open_oi')
                        .reindex(index=day_ts, columns=all_strikes)
                        .replace(0.0, np.nan)
                        .bfill()
                        .iloc[0],
                        errors='coerce'
                    )
                    open_oi_s = ooi_s.where(ooi_s > 0, fallback_open).fillna(0.0)
                else:
                    open_oi_s = fallback_open
                bar_d_m = oi_m.diff().fillna(0.0)
                if len(bar_d_m) > 0:
                    bar_d_m.iloc[0] = np.where((oi_m.iloc[0] > 0) & (open_oi_s > 0), oi_m.iloc[0] - open_oi_s, 0.0)
                ses_d_m = oi_m.sub(open_oi_s, axis=1).where(oi_m > 0, 0.0)

                buy_m = sub_df.pivot(index='timestamp', columns='strike', values='buy_vol').reindex(index=day_ts, columns=all_strikes).fillna(0.0)
                sell_m = sub_df.pivot(index='timestamp', columns='strike', values='sell_vol').reindex(index=day_ts, columns=all_strikes).fillna(0.0)
                cum_buy_m = buy_m.cumsum()
                cum_sell_m = sell_m.cumsum()

                close_m = sub_df.pivot(index='timestamp', columns='strike', values='opt_close').reindex(index=day_ts, columns=all_strikes).ffill().fillna(0.0)
                open_m = sub_df.pivot(index='timestamp', columns='strike', values='opt_open').reindex(index=day_ts, columns=all_strikes).ffill().fillna(0.0)
                day_open_px = open_m.replace(0.0, np.nan).bfill().iloc[0].fillna(0.0)
                bar_up = close_m >= open_m
                ses_up = close_m.ge(day_open_px, axis=1)
                return oi_m, bar_d_m, ses_d_m, buy_m, sell_m, cum_buy_m, cum_sell_m, close_m, bar_up, ses_up

            ce_oi_m, ce_bd_m, ce_sd_m, ce_b_m, ce_s_m, ce_cb_m, ce_cs_m, ce_cl_m, ce_bup_m, ce_sup_m = _build_mats(ce_df)
            pe_oi_m, pe_bd_m, pe_sd_m, pe_b_m, pe_s_m, pe_cb_m, pe_cs_m, pe_cl_m, pe_bup_m, pe_sup_m = _build_mats(pe_df)

            strikes_all_arr = np.array(all_strikes, dtype=np.float64)
            spot_arr = day_ohlc['close'].values.astype(np.float64)

            # Emit Strike OI & Deltas in raw Qty/Contracts matching Broker/Kite UI (flow stays in Lots)
            ce_oi_np = ce_oi_m.values.round().astype(np.int64)
            pe_oi_np = pe_oi_m.values.round().astype(np.int64)
            ce_bd_np = ce_bd_m.values.round().astype(np.int64)
            pe_bd_np = pe_bd_m.values.round().astype(np.int64)
            ce_sd_np = ce_sd_m.values.round().astype(np.int64)
            pe_sd_np = pe_sd_m.values.round().astype(np.int64)

            ce_b_np = (ce_b_m.values / lot_size).round().astype(np.int64)
            ce_s_np = (ce_s_m.values / lot_size).round().astype(np.int64)
            pe_b_np = (pe_b_m.values / lot_size).round().astype(np.int64)
            pe_s_np = (pe_s_m.values / lot_size).round().astype(np.int64)

            ce_cb_np = (ce_cb_m.values / lot_size).round().astype(np.int64)
            ce_cs_np = (ce_cs_m.values / lot_size).round().astype(np.int64)
            pe_cb_np = (pe_cb_m.values / lot_size).round().astype(np.int64)
            pe_cs_np = (pe_cs_m.values / lot_size).round().astype(np.int64)

            ce_cl_np = ce_cl_m.values
            pe_cl_np = pe_cl_m.values
            ce_bup_np = ce_bup_m.values
            pe_bup_np = pe_bup_m.values
            ce_sup_np = ce_sup_m.values
            pe_sup_np = pe_sup_m.values

            n_rows = len(day_ts)
            for i in range(n_rows):
                t_sec = str(int(day_ts[i].timestamp()))
                sp = float(spot_arr[i])
                atm_k = round(sp / step) * step
                win_mask = np.abs(strikes_all_arr - atm_k) <= (7 * step)
                if not win_mask.any():
                    win_mask = np.ones(len(strikes_all_arr), dtype=bool)

                k_win = strikes_all_arr[win_mask]
                co = ce_oi_np[i, win_mask]
                po = pe_oi_np[i, win_mask]
                cbd = ce_bd_np[i, win_mask]
                pbd = pe_bd_np[i, win_mask]
                csd = ce_sd_np[i, win_mask]
                psd = pe_sd_np[i, win_mask]
                cb = ce_b_np[i, win_mask]
                cs = ce_s_np[i, win_mask]
                pb = pe_b_np[i, win_mask]
                ps = pe_s_np[i, win_mask]
                ccb = ce_cb_np[i, win_mask]
                ccs = ce_cs_np[i, win_mask]
                pcb = pe_cb_np[i, win_mask]
                pcs = pe_cs_np[i, win_mask]

                cq = _quad_tags(cbd, ce_bup_np[i, win_mask], cb, cs)
                pq = _quad_tags(pbd, pe_bup_np[i, win_mask], pb, ps)
                csq = _quad_tags(csd, ce_sup_np[i, win_mask], ccb, ccs)
                psq = _quad_tags(psd, pe_sup_np[i, win_mask], pcb, pcs)

                atm_idx = int(np.argmin(np.abs(strikes_all_arr - atm_k)))
                straddle_px = float(ce_cl_np[i, atm_idx] + pe_cl_np[i, atm_idx])
                sig_sq_t = float(np.clip(straddle_px / (0.79788 * sp), 0.004, 0.08)) if (straddle_px > 0 and sp > 0) else 0.012

                s_grid = np.linspace(k_win[0], k_win[-1], 41)
                d1_mat = (np.log(s_grid[:, None] / k_win[None, :]) + 0.5 * (sig_sq_t ** 2)) / sig_sq_t
                oi_net_diff = ((co - po).astype(np.float64)) / float(lot_size)
                gex_curve = np.sum(oi_net_diff[None, :] * np.exp(-0.5 * (d1_mat ** 2)), axis=1)

                d1_spot = (np.log(sp / k_win) + 0.5 * (sig_sq_t ** 2)) / sig_sq_t
                gamma_w = np.exp(-0.5 * (d1_spot ** 2))
                gex_spot = float(np.sum(oi_net_diff * gamma_w))

                # Gamma-weighted Call & Put Walls (Dealer Defense Zones)
                ce_gex_k = (co.astype(np.float64) / float(lot_size)) * gamma_w
                pe_gex_k = (po.astype(np.float64) / float(lot_size)) * gamma_w
                ce_abv_mask = k_win >= (sp - 0.25 * step)
                pe_bel_mask = k_win <= (sp + 0.25 * step)
                ce_sub_idx = np.where(ce_abv_mask)[0] if ce_abv_mask.any() else np.arange(len(k_win))
                pe_sub_idx = np.where(pe_bel_mask)[0] if pe_bel_mask.any() else np.arange(len(k_win))
                cw_idx = int(ce_sub_idx[int(np.argmax(ce_gex_k[ce_sub_idx]))])
                pw_idx = int(pe_sub_idx[int(np.argmax(pe_gex_k[pe_sub_idx]))])
                call_wall_k = int(k_win[cw_idx])
                put_wall_k = int(k_win[pw_idx])
                call_wall_gex = round(float(ce_gex_k[cw_idx]), 1)
                put_wall_gex = round(float(pe_gex_k[pw_idx]), 1)

                flip_val = None
                best_dist = float('inf')
                for g_i in range(len(gex_curve) - 1):
                    g1, g2 = gex_curve[g_i], gex_curve[g_i + 1]
                    if g1 == 0.0 or (g1 < 0 < g2) or (g1 > 0 > g2):
                        frac = abs(g1) / (abs(g1) + abs(g2)) if (abs(g1) + abs(g2)) > 0 else 0.5
                        cross_s = float(s_grid[g_i] + frac * (s_grid[g_i + 1] - s_grid[g_i]))
                        if abs(cross_s - sp) < best_dist:
                            best_dist = abs(cross_s - sp)
                            flip_val = round(cross_s, 1)

                abv_m = strikes_all_arr > sp
                bel_m = strikes_all_arr < sp
                tot_oi_all = ce_oi_np[i] + pe_oi_np[i]
                tot_sd_all = ce_sd_np[i] + pe_sd_np[i]

                abv_oi = int(tot_oi_all[abv_m].sum())
                bel_oi = int(tot_oi_all[bel_m].sum())
                tot_ab_bel = abv_oi + bel_oi
                abv_pct = round((abv_oi / tot_ab_bel) * 100.0, 1) if tot_ab_bel > 0 else 50.0
                bel_pct = round(100.0 - abv_pct, 1)
                abv_chg = int(tot_sd_all[abv_m].sum())
                bel_chg = int(tot_sd_all[bel_m].sum())

                frames[t_sec] = {
                    "sp": round(sp, 1),
                    "fl": flip_val,
                    "gx": 1 if gex_spot >= 0 else -1,
                    "gv": round(gex_spot, 1),
                    "cw": call_wall_k,
                    "pw": put_wall_k,
                    "cwg": call_wall_gex,
                    "pwg": put_wall_gex,
                    "sv": round(straddle_px, 1),
                    "iv": round(sig_sq_t * 100.0, 2),
                    "ap": abv_pct,
                    "bp": bel_pct,
                    "ac": abv_chg,
                    "bc": bel_chg,
                    "k": [int(x) for x in k_win],
                    "co": co.tolist(),
                    "po": po.tolist(),
                    "cbd": cbd.tolist(),
                    "pbd": pbd.tolist(),
                    "csd": csd.tolist(),
                    "psd": psd.tolist(),
                    "cb": cb.tolist(),
                    "cs": cs.tolist(),
                    "pb": pb.tolist(),
                    "ps": ps.tolist(),
                    "ccb": ccb.tolist(),
                    "ccs": ccs.tolist(),
                    "pcb": pcb.tolist(),
                    "pcs": pcs.tolist(),
                    "cq": cq,
                    "pq": pq,
                    "csq": csq,
                    "psq": psq
                }
        return frames
    except Exception as ex:
        print(f"Error computing strike_oi_frames: {ex}")
        return {}

def generate_tv_json(df, symbol, index_name, timeframe):
    tf_lower = str(timeframe).lower()
    if tf_lower in ['1m', '1min']:
        timeframe = '1Min'
    elif tf_lower in ['5m', '5min']:
        timeframe = '5Min'
    elif tf_lower in ['15m', '15min']:
        timeframe = '15Min'
    elif tf_lower in ['1h', '60min']:
        timeframe = '1h'
    elif tf_lower in ['4h', '240min']:
        timeframe = '4h'

    spot_symbol = 'NSE:NIFTY 50' if index_name.lower() == 'nifty' else 'NSE:NIFTY BANK' if index_name.lower() == 'banknifty' else 'BSE:SENSEX'
    spot_df = df[df['symbol'] == spot_symbol].copy()
    if spot_df.empty:
        spot_df = df[df['symbol'].str.contains("NIFTY 50|BANK|SENSEX", regex=True, na=False)].copy()
        
    if spot_df.empty: return {"error": "Waiting for Spot ticks"}
        
    spot_df.set_index('timestamp', inplace=True)
    spot_df.sort_index(inplace=True)
    
    ohlc = spot_df['ltp'].resample(timeframe).ohlc().dropna()
    if ohlc.empty: return {"error": "Not enough Spot data"}
        
    lot_size = 65 if index_name.lower() == 'nifty' else 30 if index_name.lower() == 'banknifty' else 20
    step = 50 if index_name.lower() == 'nifty' else 100
    margin_per_lot = 130000.0 if index_name.lower() == 'nifty' else 140000.0 if index_name.lower() == 'banknifty' else 120000.0
    
    latest_spot = ohlc['close'].iloc[-1]
    current_atm = round(latest_spot / step) * step
    atm_strikes = [current_atm + (i * step) for i in range(-3, 4)]
    
    opts_df = df[df['symbol'] != spot_symbol].copy()
    
    buy_lots = pd.Series(0, index=ohlc.index)
    sell_lots = pd.Series(0, index=ohlc.index)
    ce_buy_lots = pd.Series(0.0, index=ohlc.index)
    pe_buy_lots = pd.Series(0.0, index=ohlc.index)
    ce_sell_lots = pd.Series(0.0, index=ohlc.index)
    pe_sell_lots = pd.Series(0.0, index=ohlc.index)
    ce_oi_change_series = pd.Series(0, index=ohlc.index)
    pe_oi_change_series = pd.Series(0, index=ohlc.index)
    ce_writing_cr_series = pd.Series(0.0, index=ohlc.index)
    pe_writing_cr_series = pd.Series(0.0, index=ohlc.index)
    ce_write_lots_series = pd.Series(0, index=ohlc.index)
    pe_write_lots_series = pd.Series(0, index=ohlc.index)
    ce_buy_cr_series = pd.Series(0.0, index=ohlc.index)
    pe_buy_cr_series = pd.Series(0.0, index=ohlc.index)
    ce_sell_cr_series = pd.Series(0.0, index=ohlc.index)
    pe_sell_cr_series = pd.Series(0.0, index=ohlc.index)
    
    iceberg_bear_map = {}
    iceberg_bull_map = {}
    strike_oi_frames = {}
    
    if not opts_df.empty and 'buy_vol' in opts_df.columns:
        opts_df.set_index('timestamp', inplace=True)
        opts_df.sort_index(inplace=True)
        
        # 1. Resample options with full OHLC and volume
        if 'open_oi' not in opts_df.columns:
            opts_df = opts_df.copy()
            opts_df['open_oi'] = np.nan
        else:
            opts_df = opts_df.copy()
            opts_df['open_oi'] = pd.to_numeric(opts_df['open_oi'], errors='coerce').replace(0.0, np.nan)
        if 'ltp' in opts_df.columns:
            opts_res = opts_df.groupby([pd.Grouper(freq=timeframe), 'symbol']).agg(
                buy_vol=('buy_vol', 'sum'),
                sell_vol=('sell_vol', 'sum'),
                oi=('oi', 'last'),
                open_oi=('open_oi', 'first'),
                opt_open=('ltp', 'first'),
                opt_high=('ltp', 'max'),
                opt_low=('ltp', 'min'),
                opt_close=('ltp', 'last')
            ).reset_index()
            opts_res['ltp'] = opts_res['opt_close']
        else:
            opts_res = opts_df.groupby([pd.Grouper(freq=timeframe), 'symbol']).agg(
                buy_vol=('buy_vol', 'sum'),
                sell_vol=('sell_vol', 'sum'),
                oi=('oi', 'last'),
                open_oi=('open_oi', 'first')
            ).reset_index()
            opts_res['opt_open'] = 0.0
            opts_res['opt_high'] = 0.0
            opts_res['opt_low'] = 0.0
            opts_res['opt_close'] = 0.0
            opts_res['ltp'] = 0.0
        
        unique_syms = opts_res['symbol'].unique()
        sym_to_strike = {}
        sym_to_type = {}
        for s in unique_syms:
            m = re.search(r'(\d{5})(CE|PE)', s)
            if m:
                sym_to_strike[s] = float(m.group(1))
                sym_to_type[s] = m.group(2)
        opts_res['strike'] = opts_res['symbol'].map(sym_to_strike)
        opts_res['opt_type'] = opts_res['symbol'].map(sym_to_type)
        
        # 2. Calculate Intraday OI Change per symbol
        opts_res.sort_values(['symbol', 'timestamp'], inplace=True)
        opts_res['date'] = opts_res['timestamp'].dt.date
        opts_res['oi_change'] = opts_res.groupby(['symbol', 'date'])['oi'].diff().fillna(0)
        
        # 3. Join Spot Close to dynamically calculate ATM per timeframe bucket
        opts_res = opts_res.merge(ohlc['close'].rename('spot_close'), left_on='timestamp', right_index=True, how='inner')
        opts_res['atm'] = (opts_res['spot_close'] / step).round() * step
        opts_res['is_target'] = abs(opts_res['strike'] - opts_res['atm']) <= (3 * step)
        
        strike_oi_frames = compute_strike_oi_frames(opts_res, ohlc, step, lot_size)
        target_opts = opts_res[opts_res['is_target']].copy()
        
        # --- Iceberg Order Absorption Detection on Derivative Options ("Second Ticker") ---
        if not target_opts.empty and 'opt_close' in target_opts.columns:
            target_opts['tot_vol'] = target_opts['buy_vol'] + target_opts['sell_vol']
            target_opts['lots'] = (target_opts['tot_vol'] / lot_size).round()
            target_opts['delta'] = target_opts['buy_vol'] - target_opts['sell_vol']
            target_opts['delta_ratio'] = abs(target_opts['delta']) / target_opts['tot_vol'].replace(0, 1)
            target_opts['rng'] = target_opts['opt_high'] - target_opts['opt_low']
            target_opts['upper_wick'] = np.where(target_opts['rng'] > 0, (target_opts['opt_high'] - np.maximum(target_opts['opt_open'], target_opts['opt_close'])) / target_opts['rng'], 0.0)
            target_opts['lower_wick'] = np.where(target_opts['rng'] > 0, (np.minimum(target_opts['opt_open'], target_opts['opt_close']) - target_opts['opt_low']) / target_opts['rng'], 0.0)

            # Rolling volume stats per symbol to detect institutional volume anomalies
            target_opts.sort_values(['symbol', 'timestamp'], inplace=True)
            target_opts['vol_mean'] = target_opts.groupby('symbol')['tot_vol'].transform(lambda s: s.rolling(10, min_periods=3).mean())
            target_opts['vol_std'] = target_opts.groupby('symbol')['tot_vol'].transform(lambda s: s.rolling(10, min_periods=3).std())
            target_opts['vol_z'] = np.where(target_opts['vol_std'] > 0, (target_opts['tot_vol'] - target_opts['vol_mean']) / target_opts['vol_std'], 0.0)

            # High-conviction Iceberg candidates: high volume anomaly, significant lots, and aggressive taker flow
            ice_cand = target_opts[(target_opts['lots'] >= 250) & (target_opts['vol_z'] >= 1.8) & (target_opts['delta_ratio'] >= 0.08)].copy()

            if not ice_cand.empty:
                # Bearish Absorption on Underlying:
                # A) Call Ask Iceberg: Aggressive call buyers absorbed at ask (delta > 0, but price rejected: opt_close <= opt_open or upper_wick >= 0.45)
                # B) Put Bid Iceberg: Aggressive put sellers absorbed at bid (delta < 0, but price supported: opt_close >= opt_open or lower_wick >= 0.45)
                bear_ce = ice_cand[(ice_cand['opt_type'] == 'CE') & (ice_cand['delta'] > 0) & ((ice_cand['opt_close'] <= ice_cand['opt_open']) | (ice_cand['upper_wick'] >= 0.45))].copy()
                bear_ce['ice_type'] = 'CE_ASK_ICEBERG'
                bear_ce['side_desc'] = 'Call Ask Absorbed'

                bear_pe = ice_cand[(ice_cand['opt_type'] == 'PE') & (ice_cand['delta'] < 0) & ((ice_cand['opt_close'] >= ice_cand['opt_open']) | (ice_cand['lower_wick'] >= 0.45))].copy()
                bear_pe['ice_type'] = 'PE_BID_ICEBERG'
                bear_pe['side_desc'] = 'Put Bid Absorbed'

                bear_all = pd.concat([bear_ce, bear_pe]).sort_values(['timestamp', 'tot_vol'], ascending=[True, False])
                for dt_val, group in bear_all.groupby('timestamp'):
                    top_row = group.iloc[0]
                    iceberg_bear_map[dt_val] = {
                        'symbol': top_row['symbol'],
                        'strike': top_row['strike'],
                        'opt_type': top_row['opt_type'],
                        'lots': top_row['lots'],
                        'vol_z': top_row['vol_z'],
                        'ice_type': top_row['ice_type'],
                        'side_desc': top_row['side_desc'],
                        'premium_cr': (top_row['tot_vol'] * top_row['opt_close']) / 10000000.0 if pd.notna(top_row.get('opt_close')) else 0.0
                    }

                # Bullish Absorption on Underlying:
                # A) Put Ask Iceberg: Aggressive panic put buyers absorbed at ask (delta > 0, but price rejected: opt_close <= opt_open or upper_wick >= 0.45) -> Institutional Floor
                # B) Call Bid Iceberg: Aggressive call sellers absorbed at bid (delta < 0, but price supported: opt_close >= opt_open or lower_wick >= 0.45) -> Institutional Accumulation
                bull_pe = ice_cand[(ice_cand['opt_type'] == 'PE') & (ice_cand['delta'] > 0) & ((ice_cand['opt_close'] <= ice_cand['opt_open']) | (ice_cand['upper_wick'] >= 0.45))].copy()
                bull_pe['ice_type'] = 'PE_ASK_ICEBERG'
                bull_pe['side_desc'] = 'Put Ask Absorbed'

                bull_ce = ice_cand[(ice_cand['opt_type'] == 'CE') & (ice_cand['delta'] < 0) & ((ice_cand['opt_close'] >= ice_cand['opt_open']) | (ice_cand['lower_wick'] >= 0.45))].copy()
                bull_ce['ice_type'] = 'CE_BID_ICEBERG'
                bull_ce['side_desc'] = 'Call Bid Absorbed'

                bull_all = pd.concat([bull_pe, bull_ce]).sort_values(['timestamp', 'tot_vol'], ascending=[True, False])
                for dt_val, group in bull_all.groupby('timestamp'):
                    top_row = group.iloc[0]
                    iceberg_bull_map[dt_val] = {
                        'symbol': top_row['symbol'],
                        'strike': top_row['strike'],
                        'opt_type': top_row['opt_type'],
                        'lots': top_row['lots'],
                        'vol_z': top_row['vol_z'],
                        'ice_type': top_row['ice_type'],
                        'side_desc': top_row['side_desc'],
                        'premium_cr': (top_row['tot_vol'] * top_row['opt_close']) / 10000000.0 if pd.notna(top_row.get('opt_close')) else 0.0
                    }
        
        if not target_opts.empty:
            # 4. Aggregate back up to timeframe
            agg_stats = target_opts.groupby(['timestamp', 'opt_type'])[['buy_vol', 'sell_vol', 'oi_change']].sum().unstack(fill_value=0)
            
            ce_buy = agg_stats.get(('buy_vol', 'CE'), pd.Series(0, index=agg_stats.index))
            pe_sell = agg_stats.get(('sell_vol', 'PE'), pd.Series(0, index=agg_stats.index))
            ce_sell = agg_stats.get(('sell_vol', 'CE'), pd.Series(0, index=agg_stats.index))
            pe_buy = agg_stats.get(('buy_vol', 'PE'), pd.Series(0, index=agg_stats.index))
            
            # Open Interest converted to LOTS (dividing by lot_size)
            ce_oi_change_series = (agg_stats.get(('oi_change', 'CE'), pd.Series(0, index=agg_stats.index)) / lot_size).round().reindex(ohlc.index).fillna(0)
            pe_oi_change_series = (agg_stats.get(('oi_change', 'PE'), pd.Series(0, index=agg_stats.index)) / lot_size).round().reindex(ohlc.index).fillna(0)
            
            # Delta in Lots
            buy_lots = ((ce_buy + pe_sell) / lot_size).round().reindex(ohlc.index).fillna(0)
            sell_lots = ((ce_sell + pe_buy) / lot_size).round().reindex(ohlc.index).fillna(0)
            
            # Individual Call & Put Buying / Selling in Lots
            ce_buy_lots = (ce_buy / lot_size).round().reindex(ohlc.index).fillna(0)
            pe_buy_lots = (pe_buy / lot_size).round().reindex(ohlc.index).fillna(0)
            ce_sell_lots = (ce_sell / lot_size).round().reindex(ohlc.index).fillna(0)
            pe_sell_lots = (pe_sell / lot_size).round().reindex(ohlc.index).fillna(0)
            
            # Institutional Capital Deployed:
            # Option Selling Margin (Cr): Selling requires SPAN + Exposure margin per lot
            ce_write_lots_series = (ce_sell / lot_size).round().reindex(ohlc.index).fillna(0)
            pe_write_lots_series = (pe_sell / lot_size).round().reindex(ohlc.index).fillna(0)
            ce_writing_cr_series = (ce_write_lots_series * margin_per_lot) / 10000000.0
            pe_writing_cr_series = (pe_write_lots_series * margin_per_lot) / 10000000.0
            
            # Option Traded Premium Outlay (Cr): Buying requires LTP premium outlay
            if 'ltp' in target_opts.columns:
                target_opts['buy_premium'] = target_opts['buy_vol'] * target_opts['ltp'].fillna(0)
                target_opts['sell_premium'] = target_opts['sell_vol'] * target_opts['ltp'].fillna(0)
                prem_stats = target_opts.groupby(['timestamp', 'opt_type'])[['buy_premium', 'sell_premium']].sum().unstack(fill_value=0)
                ce_buy_cr_series = (prem_stats.get(('buy_premium', 'CE'), pd.Series(0, index=prem_stats.index)) / 10000000.0).reindex(ohlc.index).fillna(0)
                pe_buy_cr_series = (prem_stats.get(('buy_premium', 'PE'), pd.Series(0, index=prem_stats.index)) / 10000000.0).reindex(ohlc.index).fillna(0)
                ce_sell_cr_series = (prem_stats.get(('sell_premium', 'CE'), pd.Series(0, index=prem_stats.index)) / 10000000.0).reindex(ohlc.index).fillna(0)
                pe_sell_cr_series = (prem_stats.get(('sell_premium', 'PE'), pd.Series(0, index=prem_stats.index)) / 10000000.0).reindex(ohlc.index).fillna(0)
            else:
                ce_sell_cr_series = pd.Series(0.0, index=ohlc.index)
                pe_sell_cr_series = pd.Series(0.0, index=ohlc.index)
                
    tot_bought_cr_series = ce_buy_cr_series + pe_buy_cr_series
    tot_sold_cr_series = ce_sell_cr_series + pe_sell_cr_series
            
    net_delta = buy_lots - sell_lots
    cvd = net_delta.groupby(net_delta.index.date).cumsum()
    buy_cvd = buy_lots.groupby(buy_lots.index.date).cumsum()
    sell_cvd = sell_lots.groupby(sell_lots.index.date).cumsum()

    # Option Buying CVDs (Daily resetting)
    ce_buy_cvd = ce_buy_lots.groupby(ce_buy_lots.index.date).cumsum()
    pe_buy_cvd = pe_buy_lots.groupby(pe_buy_lots.index.date).cumsum()
    net_buy_cvd = (ce_buy_lots - pe_buy_lots).groupby(ohlc.index.date).cumsum()

    # Option Selling CVDs (Daily resetting)
    ce_sell_cvd = ce_sell_lots.groupby(ce_sell_lots.index.date).cumsum()
    pe_sell_cvd = pe_sell_lots.groupby(pe_sell_lots.index.date).cumsum()
    net_sell_cvd = (pe_sell_lots - ce_sell_lots).groupby(ohlc.index.date).cumsum()
    
    ce_oi_cum_series = ce_oi_change_series.groupby(ce_oi_change_series.index.date).cumsum()
    pe_oi_cum_series = pe_oi_change_series.groupby(pe_oi_change_series.index.date).cumsum()
    
    # Anomaly Detection (Rolling Z-score)
    delta_abs = net_delta.abs()
    delta_mean = delta_abs.rolling(window=20, min_periods=5).mean()
    delta_std = delta_abs.rolling(window=20, min_periods=5).std()
    
    ce_abs = ce_oi_change_series.abs()
    ce_mean = ce_abs.rolling(window=20, min_periods=5).mean()
    ce_std = ce_abs.rolling(window=20, min_periods=5).std()
    
    pe_abs = pe_oi_change_series.abs()
    pe_mean = pe_abs.rolling(window=20, min_periods=5).mean()
    pe_std = pe_abs.rolling(window=20, min_periods=5).std()

    tot_vol = (buy_lots + sell_lots)
    vol_ma = tot_vol.rolling(10, min_periods=1).mean()
    ohlc['tr'] = ohlc['high'] - ohlc['low']
    ohlc['tr_ma'] = ohlc['tr'].rolling(10, min_periods=1).mean()
    rolling_h = ohlc['high'].rolling(10).max().shift(1)
    rolling_l = ohlc['low'].rolling(10).min().shift(1)

    ce_w_mean = ce_writing_cr_series.rolling(window=20, min_periods=5).mean()
    ce_w_std = ce_writing_cr_series.rolling(window=20, min_periods=5).std()
    pe_w_mean = pe_writing_cr_series.rolling(window=20, min_periods=5).mean()
    pe_w_std = pe_writing_cr_series.rolling(window=20, min_periods=5).std()

    ce_b_mean = ce_buy_cr_series.rolling(window=20, min_periods=5).mean()
    ce_b_std = ce_buy_cr_series.rolling(window=20, min_periods=5).std()
    pe_b_mean = pe_buy_cr_series.rolling(window=20, min_periods=5).mean()
    pe_b_std = pe_buy_cr_series.rolling(window=20, min_periods=5).std()
    
    # 10-period SMA of Delta for 3x Delta on SMA Engine (matching ATM Orderflow strategy)
    cb_ma = ce_buy_lots.rolling(window=10, min_periods=1).mean()
    pb_ma = pe_buy_lots.rolling(window=10, min_periods=1).mean()
    cs_ma = ce_sell_lots.rolling(window=10, min_periods=1).mean()
    ps_ma = pe_sell_lots.rolling(window=10, min_periods=1).mean()

    cb_ma_prev = ce_buy_lots.shift(1).rolling(window=10, min_periods=1).mean().bfill()
    pb_ma_prev = pe_buy_lots.shift(1).rolling(window=10, min_periods=1).mean().bfill()
    cs_ma_prev = ce_sell_lots.shift(1).rolling(window=10, min_periods=1).mean().bfill()
    ps_ma_prev = pe_sell_lots.shift(1).rolling(window=10, min_periods=1).mean().bfill()

    net_d_abs = net_delta.abs()
    net_d_ma = net_d_abs.rolling(window=10, min_periods=1).mean()
    net_d_ma_prev = net_d_abs.shift(1).rolling(window=10, min_periods=1).mean().bfill()
    
    candles = []
    delta_data = []
    buy_delta_data = []
    sell_delta_data = []
    cvd_data = []
    buy_cvd_data = []
    sell_cvd_data = []
    
    # Separated Option Buying arrays
    ce_buy_delta_data = []
    pe_buy_delta_data = []
    ce_buy_cvd_data = []
    pe_buy_cvd_data = []
    net_buy_cvd_data = []

    # Separated Option Selling arrays
    ce_sell_delta_data = []
    pe_sell_delta_data = []
    ce_sell_cvd_data = []
    pe_sell_cvd_data = []
    net_sell_cvd_data = []
    
    ce_oi_data = []
    pe_oi_data = []
    ce_oi_cum_data = []
    pe_oi_cum_data = []
    markers_dict = {}
    inst_alerts = []
    orderflow_markers = []
    oi_markers = []
    
    idx_dt = ohlc.index
    t_sec_arr = (idx_dt.astype('int64') // 10**9).values
    opens = ohlc['open'].values
    highs = ohlc['high'].values
    lows = ohlc['low'].values
    closes = ohlc['close'].values

    d_vals = net_delta.reindex(idx_dt).fillna(0.0).values
    c_vals = cvd.reindex(idx_dt).fillna(0.0).values
    b_lots_arr = buy_lots.reindex(idx_dt).fillna(0.0).values
    s_lots_arr = sell_lots.reindex(idx_dt).fillna(0.0).values
    ce_oi_vals = ce_oi_change_series.reindex(idx_dt).fillna(0.0).values
    pe_oi_vals = pe_oi_change_series.reindex(idx_dt).fillna(0.0).values
    ce_oi_cums = ce_oi_cum_series.reindex(idx_dt).fillna(0.0).values
    pe_oi_cums = pe_oi_cum_series.reindex(idx_dt).fillna(0.0).values

    ce_b_lots = ce_buy_lots.reindex(idx_dt).fillna(0.0).values
    pe_b_lots = pe_buy_lots.reindex(idx_dt).fillna(0.0).values
    ce_s_lots = ce_sell_lots.reindex(idx_dt).fillna(0.0).values
    pe_s_lots = pe_sell_lots.reindex(idx_dt).fillna(0.0).values

    cb_mas = cb_ma.reindex(idx_dt).fillna(0.0).values
    pb_mas = pb_ma.reindex(idx_dt).fillna(0.0).values
    cs_mas = cs_ma.reindex(idx_dt).fillna(0.0).values
    ps_mas = ps_ma.reindex(idx_dt).fillna(0.0).values

    cb_smas = cb_ma_prev.reindex(idx_dt).fillna(0.0).values
    pb_smas = pb_ma_prev.reindex(idx_dt).fillna(0.0).values
    cs_smas = cs_ma_prev.reindex(idx_dt).fillna(0.0).values
    ps_smas = ps_ma_prev.reindex(idx_dt).fillna(0.0).values
    d_smas = net_d_ma_prev.reindex(idx_dt).fillna(0.0).values
    net_d_mas = net_d_ma.reindex(idx_dt).fillna(0.0).values

    ce_w_crs = ce_writing_cr_series.reindex(idx_dt).fillna(0.0).values
    pe_w_crs = pe_writing_cr_series.reindex(idx_dt).fillna(0.0).values
    ce_b_crs = ce_buy_cr_series.reindex(idx_dt).fillna(0.0).values
    pe_b_crs = pe_buy_cr_series.reindex(idx_dt).fillna(0.0).values

    d_means = delta_mean.reindex(idx_dt).fillna(0.0).values
    d_stds = delta_std.reindex(idx_dt).fillna(0.0).values
    ce_means = ce_mean.reindex(idx_dt).fillna(0.0).values
    ce_stds = ce_std.reindex(idx_dt).fillna(0.0).values
    pe_means = pe_mean.reindex(idx_dt).fillna(0.0).values
    pe_stds = pe_std.reindex(idx_dt).fillna(0.0).values

    ce_w_means = ce_w_mean.reindex(idx_dt).fillna(0.0).values
    ce_w_stds = ce_w_std.reindex(idx_dt).fillna(0.0).values
    pe_w_means = pe_w_mean.reindex(idx_dt).fillna(0.0).values
    pe_w_stds = pe_w_std.reindex(idx_dt).fillna(0.0).values

    ce_b_means = ce_b_mean.reindex(idx_dt).fillna(0.0).values
    ce_b_stds = ce_b_std.reindex(idx_dt).fillna(0.0).values
    pe_b_means = pe_b_mean.reindex(idx_dt).fillna(0.0).values
    pe_b_stds = pe_b_std.reindex(idx_dt).fillna(0.0).values

    tot_vols = tot_vol.reindex(idx_dt).fillna(0.0).values
    vol_mas = vol_ma.reindex(idx_dt).fillna(1.0).values
    tr_mas = ohlc['tr_ma'].values
    rolling_hs = rolling_h.values
    rolling_ls = rolling_l.values

    ce_write_lots_arr = ce_write_lots_series.reindex(idx_dt).fillna(0).values
    pe_write_lots_arr = pe_write_lots_series.reindex(idx_dt).fillna(0).values

    tot_bought_crs = tot_bought_cr_series.reindex(idx_dt).fillna(0.0).values
    tot_sold_crs = tot_sold_cr_series.reindex(idx_dt).fillna(0.0).values
    ce_sell_crs = ce_sell_cr_series.reindex(idx_dt).fillna(0.0).values
    pe_sell_crs = pe_sell_cr_series.reindex(idx_dt).fillna(0.0).values

    b_cvd_vals = buy_cvd.reindex(idx_dt).fillna(0.0).values
    s_cvd_vals = sell_cvd.reindex(idx_dt).fillna(0.0).values

    ce_b_cvds = ce_buy_cvd.reindex(idx_dt).fillna(0.0).values
    pe_b_cvds = pe_buy_cvd.reindex(idx_dt).fillna(0.0).values
    net_b_cvds = net_buy_cvd.reindex(idx_dt).fillna(0.0).values

    ce_s_cvds = ce_sell_cvd.reindex(idx_dt).fillna(0.0).values
    pe_s_cvds = pe_sell_cvd.reindex(idx_dt).fillna(0.0).values
    net_s_cvds = net_sell_cvd.reindex(idx_dt).fillna(0.0).values

    for i in range(len(idx_dt)):
        dt = idx_dt[i]
        t_sec = int(t_sec_arr[i])
        open_val = float(opens[i])
        high_val = float(highs[i])
        low_val = float(lows[i])
        close_val = float(closes[i])
        candles.append({"time": t_sec, "open": open_val, "high": high_val, "low": low_val, "close": close_val})

        d_val = float(d_vals[i])
        c_val = float(c_vals[i])
        b_lots = float(b_lots_arr[i])
        s_lots = float(s_lots_arr[i])
        ce_oi_val = float(ce_oi_vals[i])
        pe_oi_val = float(pe_oi_vals[i])
        ce_oi_cum_val = float(ce_oi_cums[i])
        pe_oi_cum_val = float(pe_oi_cums[i])

        ce_b_l = float(ce_b_lots[i])
        pe_b_l = float(pe_b_lots[i])
        ce_s_l = float(ce_s_lots[i])
        pe_s_l = float(pe_s_lots[i])

        cb_ma_val = float(cb_mas[i])
        pb_ma_val = float(pb_mas[i])
        cs_ma_val = float(cs_mas[i])
        ps_ma_val = float(ps_mas[i])

        cb_sma_val = float(cb_smas[i]) if cb_smas[i] > 0 else cb_ma_val
        pb_sma_val = float(pb_smas[i]) if pb_smas[i] > 0 else pb_ma_val
        cs_sma_val = float(cs_smas[i]) if cs_smas[i] > 0 else cs_ma_val
        ps_sma_val = float(ps_smas[i]) if ps_smas[i] > 0 else ps_ma_val
        d_sma_val = float(d_smas[i]) if d_smas[i] > 0 else (float(net_d_mas[i]) if net_d_mas[i] > 0 else 0.0)

        ce_w_cr = float(ce_w_crs[i])
        pe_w_cr = float(pe_w_crs[i])
        ce_b_cr = float(ce_b_crs[i])
        pe_b_cr = float(pe_b_crs[i])

        d_z = (abs(d_val) - d_means[i]) / d_stds[i] if d_stds[i] > 0 else 0
        ce_z = (abs(ce_oi_val) - ce_means[i]) / ce_stds[i] if ce_stds[i] > 0 else 0
        pe_z = (abs(pe_oi_val) - pe_means[i]) / pe_stds[i] if pe_stds[i] > 0 else 0

        ce_w_z = (ce_w_cr - ce_w_means[i]) / ce_w_stds[i] if ce_w_stds[i] > 0 else 0
        pe_w_z = (pe_w_cr - pe_w_means[i]) / pe_w_stds[i] if pe_w_stds[i] > 0 else 0
        ce_b_z = (ce_b_cr - ce_b_means[i]) / ce_b_stds[i] if ce_b_stds[i] > 0 else 0
        pe_b_z = (pe_b_cr - pe_b_means[i]) / pe_b_stds[i] if pe_b_stds[i] > 0 else 0

        is_d_spike = d_z > 2.5
        is_ce_spike = ce_z > 2.5
        is_pe_spike = pe_z > 2.5

        # 3x OI Extreme Skew & Spikes
        is_ce_oi_3x = (ce_oi_val >= 3 * pe_oi_val and ce_oi_val > 100) or (ce_oi_val > 0 and is_ce_spike)
        is_pe_oi_3x = (pe_oi_val >= 3 * ce_oi_val and pe_oi_val > 100) or (pe_oi_val > 0 and is_pe_spike)

        # 3x Net Delta on SMA Glow (Bar Delta >= 3.0 * SMA)
        is_net_3x = ((d_sma_val > 0 and abs(d_val) >= 3.0 * d_sma_val) or (float(net_d_mas[i]) > 0 and abs(d_val) >= 3.0 * float(net_d_mas[i]))) and (abs(d_val) >= 50)
        if d_val >= 0:
            d_color = "rgba(0, 255, 0, 1.0)" if (is_d_spike or is_net_3x) else "rgba(0, 200, 83, 0.6)"
        else:
            d_color = "rgba(255, 0, 0, 1.0)" if (is_d_spike or is_net_3x) else "rgba(255, 23, 68, 0.6)"

        # --- 4-QUADRANT INSTITUTIONAL MATRIX CLASSIFICATION ---
        is_spot_up = close_val >= open_val
        ce_net_buy = ce_b_l >= ce_s_l
        pe_net_buy = pe_b_l >= pe_s_l
        put_price_up = not is_spot_up  # Put option price moves inverse to spot price

        # 1. Call Options (CE) Classification
        if ce_oi_val >= 0:
            if is_spot_up or ce_net_buy:
                ce_quad = "LONG_BUILDUP"
                ce_quad_lbl = "Long Buildup (Call Buying)"
                ce_bias = "Bullish Momentum"
                ce_quad_col = "#00e676"
            else:
                ce_quad = "SHORT_BUILDUP"
                ce_quad_lbl = "Short Buildup (Call Writing)"
                ce_bias = "Bearish Resistance"
                ce_quad_col = "#ff1744"
        else:
            if (not is_spot_up) or (not ce_net_buy):
                ce_quad = "LONG_UNWINDING"
                ce_quad_lbl = "Long Unwinding (Call Exit)"
                ce_bias = "Bearish Drag"
                ce_quad_col = "#90a4ae"
            else:
                ce_quad = "SHORT_COVERING"
                ce_quad_lbl = "Short Covering (Call Squeeze)"
                ce_bias = "Violent Bullish Squeeze"
                ce_quad_col = "#00e5ff"

        # 2. Put Options (PE) Classification
        if pe_oi_val >= 0:
            if put_price_up or pe_net_buy:
                pe_quad = "LONG_BUILDUP"
                pe_quad_lbl = "Long Buildup (Put Buying)"
                pe_bias = "Bearish Momentum"
                pe_quad_col = "#e040fb"
            else:
                pe_quad = "SHORT_BUILDUP"
                pe_quad_lbl = "Short Buildup (Put Writing)"
                pe_bias = "Bullish Support"
                pe_quad_col = "#00ffaa"
        else:
            if (not put_price_up) or (not pe_net_buy):
                pe_quad = "LONG_UNWINDING"
                pe_quad_lbl = "Long Unwinding (Put Exit)"
                pe_bias = "Bullish Relief"
                pe_quad_col = "#ffb74d"
            else:
                pe_quad = "SHORT_COVERING"
                pe_quad_lbl = "Short Covering (Put Panic)"
                pe_bias = "Violent Bearish Flush"
                pe_quad_col = "#ff0055"

        # 3. Confluent Institutional Market Regime Bias
        if ce_quad == "LONG_BUILDUP" and pe_quad == "SHORT_BUILDUP":
            net_bias_title = "Strong Bullish Drive"
            net_bias_desc = "Call Buyers Driving + Put Writers Defending Support"
            net_bias_col = "#00e676"
        elif ce_quad == "SHORT_BUILDUP" and pe_quad == "LONG_BUILDUP":
            net_bias_title = "Heavy Bearish Drive"
            net_bias_desc = "Call Writers Capping Resistance + Put Buyers Driving"
            net_bias_col = "#ff1744"
        elif ce_quad == "SHORT_COVERING" and (pe_quad in ["LONG_UNWINDING", "SHORT_BUILDUP"]):
            net_bias_title = "Explosive Call Short Squeeze"
            net_bias_desc = "Trapped Call Sellers Panicking & Covering Into Uptrend"
            net_bias_col = "#00e5ff"
        elif pe_quad == "SHORT_COVERING" and (ce_quad in ["LONG_UNWINDING", "SHORT_BUILDUP"]):
            net_bias_title = "Panic Put Liquidation Flush"
            net_bias_desc = "Trapped Put Writers Squaring Off Into Breakdown"
            net_bias_col = "#ff0055"
        elif ce_quad == "SHORT_BUILDUP" and pe_quad == "SHORT_BUILDUP":
            net_bias_title = "Range-Bound Writing (Iron Trap)"
            net_bias_desc = "Institutional Writers Selling Both CE & PE (Range Defense)"
            net_bias_col = "#ffd600"
        elif ce_quad == "LONG_BUILDUP" and pe_quad == "LONG_BUILDUP":
            net_bias_title = "Volatility Expansion (Straddle Buying)"
            net_bias_desc = "Takers Buying Both CE & PE Expecting Impending Expansion"
            net_bias_col = "#b388ff"
        elif ce_quad == "LONG_UNWINDING" and pe_quad == "LONG_UNWINDING":
            net_bias_title = "Position Liquidation (Sideways Drag)"
            net_bias_desc = "Longs Squaring Off Across Calls and Puts"
            net_bias_col = "#8e8e93"
        else:
            net_bias_title = f"{ce_bias} vs {pe_bias}"
            net_bias_desc = f"CE: {ce_quad_lbl} | PE: {pe_quad_lbl}"
            net_bias_col = "#26c6da" if is_spot_up else "#ff7043"

        # CE OI Colors (Option A: Red / Crimson for Calls / Overhead Resistance)
        if ce_oi_val >= 0:
            # Positive CE OI = Call Buildup (Solid Crimson, Vivid Neon if 3x Skew)
            ce_color = "rgba(255, 23, 68, 1.0)" if is_ce_oi_3x else "rgba(255, 23, 68, 0.70)"
        else:
            # Negative CE OI = Call Unwinding (Translucent / Muted Red)
            ce_color = "rgba(255, 82, 82, 0.75)" if is_ce_oi_3x else "rgba(255, 82, 82, 0.35)"

        # PE OI Colors (Option A: Green / Emerald for Puts / Downside Support)
        if pe_oi_val >= 0:
            # Positive PE OI = Put Buildup (Solid Emerald, Vivid Neon if 3x Skew)
            pe_color = "rgba(0, 255, 128, 1.0)" if is_pe_oi_3x else "rgba(0, 230, 118, 0.70)"
        else:
            # Negative PE OI = Put Unwinding (Translucent / Muted Green)
            pe_color = "rgba(0, 230, 118, 0.75)" if is_pe_oi_3x else "rgba(0, 230, 118, 0.35)"

            
        # --- AT MOST 1 HIGH-CONVICTION MARKER PER CANDLE (NO STACKING / CLUTTER) ---
        candle_marker = None
        candle_range = high_val - low_val

        def format_cr_str(val):
            if val >= 1000:
                return f"{val/1000:.1f}k Cr"
            elif val >= 10:
                return f"{val:.0f}Cr"
            else:
                return f"{val:.1f}Cr"

        def add_marker(pos, color, shape, text, cat):
            key = (t_sec, pos)
            if key not in markers_dict:
                markers_dict[key] = {
                    "time": t_sec,
                    "position": pos,
                    "color": color,
                    "shape": shape,
                    "text": text,
                    "category": cat
                }
            elif markers_dict[key].get("category") == "inst" and cat == "iceberg":
                orig = markers_dict[key]["text"]
                if not orig.startswith("🧊"):
                    markers_dict[key]["text"] = f"🧊{orig}"

        # --- 1. Institutional Surges (Evaluated independently: CE aboveBar, PE belowBar) ---
        if ce_w_z > 2.5 and ce_oi_val > 0:
            ce_w_lots = int(ce_write_lots_series.loc[dt]) if dt in ce_write_lots_series.index else 0
            cr_label = format_cr_str(ce_w_cr)
            inst_alerts.append({
                "time": t_sec,
                "time_str": dt.strftime("%H:%M"),
                "type": "CE_WRITING",
                "cr": round(ce_w_cr, 1),
                "lots": ce_w_lots,
                "side": "BEARISH_RESISTANCE",
                "text": f"⚡ Inst CE Writing Surge: {ce_w_lots} lots (~₹{ce_w_cr:.1f} Cr - Bearish Resistance)"
            })
            add_marker("aboveBar", "#D500F9", "arrowDown", f"⚡CE {cr_label}", "inst")

        if pe_w_z > 2.5 and pe_oi_val > 0:
            pe_w_lots = int(pe_write_lots_series.loc[dt]) if dt in pe_write_lots_series.index else 0
            cr_label = format_cr_str(pe_w_cr)
            inst_alerts.append({
                "time": t_sec,
                "time_str": dt.strftime("%H:%M"),
                "type": "PE_WRITING",
                "cr": round(pe_w_cr, 1),
                "lots": pe_w_lots,
                "side": "BULLISH_SUPPORT",
                "text": f"⚡ Inst PE Writing Surge: {pe_w_lots} lots (~₹{pe_w_cr:.1f} Cr - Bullish Support)"
            })
            add_marker("belowBar", "#00E676", "arrowUp", f"⚡PE {cr_label}", "inst")

        if ce_b_z > 2.5:
            cr_label = format_cr_str(ce_b_cr)
            inst_alerts.append({
                "time": t_sec,
                "time_str": dt.strftime("%H:%M"),
                "type": "CE_BUYING",
                "cr": round(ce_b_cr, 1),
                "side": "BULLISH_MOMENTUM",
                "text": f"🐋 Inst Call Buying Sweep: ~₹{ce_b_cr:.1f} Cr"
            })
            add_marker("belowBar", "#00B0FF", "circle", f"🐋 {cr_label}", "inst")

        if pe_b_z > 2.5:
            cr_label = format_cr_str(pe_b_cr)
            inst_alerts.append({
                "time": t_sec,
                "time_str": dt.strftime("%H:%M"),
                "type": "PE_BUYING",
                "cr": round(pe_b_cr, 1),
                "side": "BEARISH_MOMENTUM",
                "text": f"🐋 Inst Put Buying Sweep: ~₹{pe_b_cr:.1f} Cr"
            })
            add_marker("aboveBar", "#FF3D00", "circle", f"🐋 {cr_label}", "inst")

        # --- 2. Iceberg Order Absorption (Identified on Second Ticker & Underlying) ---
        # A. Bearish Absorption (Resistance / Ceiling)
        if dt in iceberg_bear_map:
            ib = iceberg_bear_map[dt]
            strike_str = f"{int(ib['strike']) if pd.notna(ib['strike']) else ''}{ib['opt_type']}"
            lots_str = f"{int(ib['lots']):,} lots" if ib['lots'] < 10000 else f"{int(ib['lots']/1000)}k lots"
            inst_alerts.append({
                "time": t_sec,
                "time_str": dt.strftime("%H:%M"),
                "type": "ICEBERG_BEAR",
                "cr": round(ib['premium_cr'], 1),
                "lots": int(ib['lots']),
                "side": "BEARISH_ABSORPTION",
                "text": f"🧊 Iceberg Absorption on {strike_str}: ~{lots_str} ({ib['side_desc']} - Bearish Resistance)"
            })
            add_marker("aboveBar", "#FF1744", "arrowDown", f"🧊 {strike_str}", "iceberg")
        elif candle_range > 0:
            tv = tot_vols[i]
            vma = vol_mas[i]
            trma = tr_mas[i]
            if (tv > vma * 1.5 and candle_range < trma * 0.75 and d_val > 0) or (d_z > 2.0 and d_val > 0 and (close_val <= open_val or (high_val - close_val)/candle_range > 0.6)):
                inst_alerts.append({
                    "time": t_sec,
                    "time_str": dt.strftime("%H:%M"),
                    "type": "ICEBERG_BEAR",
                    "cr": round(b_cr, 1),
                    "lots": int(b_lots),
                    "side": "BEARISH_ABSORPTION",
                    "text": f"🧊 Spot Iceberg Absorption: Market buy pump absorbed at Ask ({format_cr_str(b_cr)})"
                })
                add_marker("aboveBar", "#FF1744", "arrowDown", "🧊 Spot Ice", "iceberg")

        # B. Bullish Absorption (Support / Floor)
        if dt in iceberg_bull_map:
            ib = iceberg_bull_map[dt]
            strike_str = f"{int(ib['strike']) if pd.notna(ib['strike']) else ''}{ib['opt_type']}"
            lots_str = f"{int(ib['lots']):,} lots" if ib['lots'] < 10000 else f"{int(ib['lots']/1000)}k lots"
            inst_alerts.append({
                "time": t_sec,
                "time_str": dt.strftime("%H:%M"),
                "type": "ICEBERG_BULL",
                "cr": round(ib['premium_cr'], 1),
                "lots": int(ib['lots']),
                "side": "BULLISH_ABSORPTION",
                "text": f"🧊 Iceberg Absorption on {strike_str}: ~{lots_str} ({ib['side_desc']} - Bullish Support)"
            })
            add_marker("belowBar", "#00E5FF", "arrowUp", f"🧊 {strike_str}", "iceberg")
        elif candle_range > 0:
            tv = tot_vols[i]
            vma = vol_mas[i]
            trma = tr_mas[i]
            if (tv > vma * 1.5 and candle_range < trma * 0.75 and d_val < 0) or (d_z > 2.0 and d_val < 0 and (close_val >= open_val or (close_val - low_val)/candle_range > 0.6)):
                inst_alerts.append({
                    "time": t_sec,
                    "time_str": dt.strftime("%H:%M"),
                    "type": "ICEBERG_BULL",
                    "cr": round(s_cr, 1),
                    "lots": int(s_lots),
                    "side": "BULLISH_ABSORPTION",
                    "text": f"🧊 Spot Iceberg Absorption: Market sell dump absorbed at Bid ({format_cr_str(s_cr)})"
                })
                add_marker("belowBar", "#00E5FF", "arrowUp", "🧊 Spot Ice", "iceberg")

        # --- 3. Exhaustion (EXH) ---
        if pd.notna(rolling_hs[i]):
            tv = tot_vols[i]
            vma = vol_mas[i]
            # Bearish Buyer Exhaustion at Swing High
            if high_val >= rolling_hs[i] and (tv < vma * 0.65 or (d_val < 0 and d_z > 0.5)):
                add_marker("aboveBar", "#FF6D00", "circle", "EXH", "signal")
            # Bullish Seller Exhaustion at Swing Low
            elif low_val <= rolling_ls[i] and (tv < vma * 0.65 or (d_val > 0 and d_z > 0.5)):
                add_marker("belowBar", "#00E5FF", "circle", "EXH", "signal")

        # --- 4. 3x OI Extreme Skew (> 2.0 std dev) ---
        if ce_oi_val > 0 and pe_oi_val > 0 and ce_oi_val >= 3 * pe_oi_val and ce_z > 2.0:
            add_marker("aboveBar", "#E91E63", "arrowDown", "3x", "signal")
        elif pe_oi_val > 0 and ce_oi_val > 0 and pe_oi_val >= 3 * ce_oi_val and pe_z > 2.0:
            add_marker("belowBar", "#00C853", "arrowUp", "3x", "signal")

        # Extract cr figures for Orderflow and OI comparisons
        b_cr = float(tot_bought_crs[i])
        s_cr = float(tot_sold_crs[i])
        cb_cr = float(ce_b_crs[i])
        ps_cr = float(pe_sell_crs[i])
        cs_cr = float(ce_sell_crs[i])
        pb_cr = float(pe_b_crs[i])

        b_cvd_val = float(b_cvd_vals[i])
        s_cvd_val = float(s_cvd_vals[i])

        buy_delta_data.append({"time": t_sec, "value": b_lots, "color": "rgba(0, 230, 118, 0.75)"})
        sell_delta_data.append({"time": t_sec, "value": -s_lots, "color": "rgba(255, 23, 68, 0.75)"})
        buy_cvd_data.append({"time": t_sec, "value": b_cvd_val})
        sell_cvd_data.append({"time": t_sec, "value": s_cvd_val})

        # Option Buying (Call Buy is Green, Put Buy is Magenta/Purple)
        ce_b_cvd_val = float(ce_buy_cvd.loc[dt]) if dt in ce_buy_cvd.index else 0.0
        pe_b_cvd_val = float(pe_buy_cvd.loc[dt]) if dt in pe_buy_cvd.index else 0.0
        net_b_cvd_val = float(net_buy_cvd.loc[dt]) if dt in net_buy_cvd.index else 0.0

        # 3x Option Buying Delta on SMA Glow (Bar Delta >= 3.0 * SMA(10))
        is_ce_buy_3x = ((cb_sma_val > 0 and ce_b_l >= 3.0 * cb_sma_val) or (cb_ma_val > 0 and ce_b_l >= 3.0 * cb_ma_val)) and (ce_b_l >= 50)
        is_pe_buy_3x = ((pb_sma_val > 0 and pe_b_l >= 3.0 * pb_sma_val) or (pb_ma_val > 0 and pe_b_l >= 3.0 * pb_ma_val)) and (pe_b_l >= 50)

        # High-contrast visual glow: Muted 0.35 base vs Vivid Neon 1.0 glow
        ce_buy_color = "rgba(0, 255, 102, 1.0)" if is_ce_buy_3x else "rgba(0, 160, 60, 0.35)"
        pe_buy_color = "rgba(255, 0, 255, 1.0)" if is_pe_buy_3x else "rgba(156, 39, 176, 0.35)"

        ce_buy_delta_data.append({"time": t_sec, "value": ce_b_l, "color": ce_buy_color, "is_3x": bool(is_ce_buy_3x)})
        pe_buy_delta_data.append({"time": t_sec, "value": -pe_b_l, "color": pe_buy_color, "is_3x": bool(is_pe_buy_3x)})
        ce_buy_cvd_data.append({
            "time": t_sec, 
            "value": ce_b_cvd_val,
            "ce_buy_lots": ce_b_l,
            "ce_buy_sma": round(cb_sma_val, 0),
            "ce_buy_cr": round(cb_cr, 2),
            "pe_buy_lots": pe_b_l,
            "pe_buy_sma": round(pb_sma_val, 0),
            "pe_buy_cr": round(pb_cr, 2),
            "pe_buy_cvd": pe_b_cvd_val,
            "net_buy_cvd": round(net_b_cvd_val, 0),
            "is_ce_buy_3x": bool(is_ce_buy_3x),
            "is_pe_buy_3x": bool(is_pe_buy_3x),
            "ce_quad": ce_quad,
            "ce_quad_lbl": ce_quad_lbl,
            "ce_bias": ce_bias,
            "ce_quad_col": ce_quad_col,
            "confluence": net_bias_title,
            "confluence_desc": net_bias_desc,
            "confluence_col": net_bias_col
        })
        pe_buy_cvd_data.append({"time": t_sec, "value": pe_b_cvd_val})
        net_buy_cvd_data.append({"time": t_sec, "value": net_b_cvd_val})

        # Option Selling (Put Sell is Green support, Call Sell is Red resistance)
        ce_s_cvd_val = float(ce_s_cvds[i])
        pe_s_cvd_val = float(pe_s_cvds[i])
        net_s_cvd_val = float(net_s_cvds[i])

        # 3x Option Selling Delta on SMA Glow (Bar Delta >= 3.0 * SMA(10))
        is_pe_sell_3x = ((ps_sma_val > 0 and pe_s_l >= 3.0 * ps_sma_val) or (ps_ma_val > 0 and pe_s_l >= 3.0 * ps_ma_val)) and (pe_s_l >= 50)
        is_ce_sell_3x = ((cs_sma_val > 0 and ce_s_l >= 3.0 * cs_sma_val) or (cs_ma_val > 0 and ce_s_l >= 3.0 * cs_ma_val)) and (ce_s_l >= 50)

        # High-contrast visual glow: Muted 0.35 base vs Vivid Neon 1.0 glow
        pe_sell_color = "rgba(0, 255, 170, 1.0)" if is_pe_sell_3x else "rgba(0, 160, 70, 0.35)"
        ce_sell_color = "rgba(255, 23, 68, 1.0)" if is_ce_sell_3x else "rgba(213, 0, 0, 0.35)"

        ce_sell_delta_data.append({"time": t_sec, "value": -ce_s_l, "color": ce_sell_color, "is_3x": bool(is_ce_sell_3x)})
        pe_sell_delta_data.append({"time": t_sec, "value": pe_s_l, "color": pe_sell_color, "is_3x": bool(is_pe_sell_3x)})
        ce_sell_cvd_data.append({
            "time": t_sec,
            "value": ce_s_cvd_val,
            "ce_sell_lots": ce_s_l,
            "ce_sell_sma": round(cs_sma_val, 0),
            "ce_sell_cr": round(cs_cr, 2),
            "ce_margin_cr": round(ce_w_cr, 2),
            "pe_sell_lots": pe_s_l,
            "pe_sell_sma": round(ps_sma_val, 0),
            "pe_sell_cr": round(ps_cr, 2),
            "pe_margin_cr": round(pe_w_cr, 2),
            "pe_sell_cvd": pe_s_cvd_val,
            "net_sell_cvd": round(net_s_cvd_val, 0),
            "is_ce_sell_3x": bool(is_ce_sell_3x),
            "is_pe_sell_3x": bool(is_pe_sell_3x),
            "pe_quad": pe_quad,
            "pe_quad_lbl": pe_quad_lbl,
            "pe_bias": pe_bias,
            "pe_quad_col": pe_quad_col,
            "confluence": net_bias_title,
            "confluence_desc": net_bias_desc,
            "confluence_col": net_bias_col
        })
        pe_sell_cvd_data.append({"time": t_sec, "value": pe_s_cvd_val})
        net_sell_cvd_data.append({"time": t_sec, "value": net_s_cvd_val})

        delta_data.append({
            "time": t_sec,
            "value": d_val,
            "buy_lots": b_lots,
            "sell_lots": s_lots,
            "buy_cvd": b_cvd_val,
            "sell_cvd": s_cvd_val,
            "net_cvd": c_val,
            "color": d_color,
            "bought_cr": round(b_cr, 2),
            "sold_cr": round(s_cr, 2),
            "of_text": f"{'Buy' if b_cr >= s_cr else 'Sell'} {format_cr_str(max(b_cr, s_cr))}" if (b_cr > 0 or s_cr > 0) else ""
        })
        cvd_data.append({"time": t_sec, "value": c_val})
        ce_oi_data.append({
            "time": t_sec, 
            "value": ce_oi_val, 
            "color": ce_color, 
            "is_3x": bool(is_ce_oi_3x),
            "ce_quad": ce_quad,
            "ce_quad_lbl": ce_quad_lbl,
            "ce_bias": ce_bias,
            "ce_quad_col": ce_quad_col
        })
        pe_oi_data.append({
            "time": t_sec,
            "value": pe_oi_val,
            "color": pe_color,
            "call_buy_cr": round(cb_cr, 2),
            "put_sell_cr": round(ps_cr, 2),
            "put_sell_margin_cr": round(pe_w_cr, 2),
            "oi_text": f"{'Call Buy' if cb_cr >= ps_cr else 'Put Sell'} {format_cr_str(max(cb_cr, ps_cr))}" if (cb_cr > 0 or ps_cr > 0) else "",
            "is_3x": bool(is_pe_oi_3x),
            "pe_quad": pe_quad,
            "pe_quad_lbl": pe_quad_lbl,
            "pe_bias": pe_bias,
            "pe_quad_col": pe_quad_col,
            "confluence": net_bias_title,
            "confluence_desc": net_bias_desc,
            "confluence_col": net_bias_col
        })
        ce_oi_cum_data.append({"time": t_sec, "value": ce_oi_cum_val})
        pe_oi_cum_data.append({"time": t_sec, "value": pe_oi_cum_val})

    # CVD Divergence Post-Processing (Only added if slot does not already have a marker)
    if not ohlc.empty:
        cvd_high = cvd.rolling(10).max().shift(1).values
        cvd_low = cvd.rolling(10).min().shift(1).values
        
        for i in range(len(idx_dt)):
            if pd.isna(rolling_hs[i]) or pd.isna(cvd_high[i]): continue
            t_sec = int(t_sec_arr[i])
            h_val = float(highs[i])
            l_val = float(lows[i])
            cvd_val = float(c_vals[i])
            
            # Bearish Divergence: Price higher, CVD lower
            if h_val >= rolling_hs[i] and cvd_val < cvd_high[i] * 0.95:
                if (t_sec, "aboveBar") not in markers_dict:
                    markers_dict[(t_sec, "aboveBar")] = {"time": t_sec, "position": "aboveBar", "color": "#E040FB", "shape": "circle", "text": "DIV", "category": "signal"}
            # Bullish Divergence: Price lower, CVD higher
            elif l_val <= rolling_ls[i] and cvd_val > cvd_low[i] * 0.95:
                if (t_sec, "belowBar") not in markers_dict:
                    markers_dict[(t_sec, "belowBar")] = {"time": t_sec, "position": "belowBar", "color": "#E040FB", "shape": "circle", "text": "DIV", "category": "signal"}
                
    tf_styles = {
        '4H': {'bull_fill': 'rgba(156, 39, 176, 0.22)', 'bull_border': '#ab47bc', 'bear_fill': 'rgba(233, 30, 99, 0.22)', 'bear_border': '#ec407a'},
        '1H': {'bull_fill': 'rgba(0, 188, 212, 0.20)', 'bull_border': '#26c6da', 'bear_fill': 'rgba(244, 67, 54, 0.20)', 'bear_border': '#ef5350'},
        '15M': {'bull_fill': 'rgba(139, 195, 74, 0.15)', 'bull_border': '#9ccc65', 'bear_fill': 'rgba(255, 112, 67, 0.15)', 'bear_border': '#ff7043'},
        '5M': {'bull_fill': 'rgba(76, 175, 80, 0.15)', 'bull_border': '#4caf50', 'bear_fill': 'rgba(244, 67, 54, 0.15)', 'bear_border': '#f44336'}
    }
    
    smc_data = get_multi_tf_smc_levels(spot_symbol, spot_df=spot_df)
    
    # 10-day price range boundary
    spot_price = ohlc['close'].iloc[-1]
    min_zone_price = min(spot_price * 0.96, ohlc['low'].min() * 0.995)
    max_zone_price = max(spot_price * 1.04, ohlc['high'].max() * 1.005)
    
    smc_zones = []
    for tf in ['4H', '1H', '15M', '5M']:
        if tf not in smc_data: continue
        data = smc_data[tf]
        style = tf_styles.get(tf, {'bull_fill': 'rgba(0,255,0,0.1)', 'bull_border': '#00e676', 'bear_fill': 'rgba(255,0,0,0.1)', 'bear_border': '#ff1744'})
        
        # Bullish unmitigated / unswept OBs in range
        for ob in data.get('bullish_obs', [])[-4:]:
            if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                ob_t = ob.get('time')
                c_time = int(ob_t.timestamp()) if hasattr(ob_t, 'timestamp') else (int(ob_t) if ob_t else 0)
                t_str = ob_t.strftime('%d %b %H:%M') if hasattr(ob_t, 'strftime') else ''
                smc_zones.append({
                    "top": ob['zone_high'],
                    "bottom": ob['zone_low'],
                    "fill": style['bull_fill'],
                    "border": style['bull_border'],
                    "type": "ob",
                    "side": "bullish",
                    "tf": tf,
                    "candle_time": c_time,
                    "time_str": t_str
                })
                # Add pointer marker directly on the responsible candle
                if c_time > 0 and not ohlc.empty:
                    c_dt = pd.to_datetime(c_time, unit='s')
                    match = ohlc.index[ohlc.index <= c_dt]
                    snap_t = int(match[-1].timestamp()) if len(match) > 0 else c_time
                    key = (snap_t, "belowBar")
                    if key not in markers_dict:
                        markers_dict[key] = {
                            "time": snap_t,
                            "position": "belowBar",
                            "color": style['bull_border'],
                            "shape": "arrowUp",
                            "text": f"📍{tf} Bull OB",
                            "category": f"smc_{tf.lower()}"
                        }
                        
        # Bearish unmitigated / unswept OBs in range
        for ob in data.get('bearish_obs', [])[-4:]:
            if ob['zone_high'] >= min_zone_price and ob['zone_low'] <= max_zone_price:
                ob_t = ob.get('time')
                c_time = int(ob_t.timestamp()) if hasattr(ob_t, 'timestamp') else (int(ob_t) if ob_t else 0)
                t_str = ob_t.strftime('%d %b %H:%M') if hasattr(ob_t, 'strftime') else ''
                smc_zones.append({
                    "top": ob['zone_high'],
                    "bottom": ob['zone_low'],
                    "fill": style['bear_fill'],
                    "border": style['bear_border'],
                    "type": "ob",
                    "side": "bearish",
                    "tf": tf,
                    "candle_time": c_time,
                    "time_str": t_str
                })
                # Add pointer marker directly on the responsible candle
                if c_time > 0 and not ohlc.empty:
                    c_dt = pd.to_datetime(c_time, unit='s')
                    match = ohlc.index[ohlc.index <= c_dt]
                    snap_t = int(match[-1].timestamp()) if len(match) > 0 else c_time
                    key = (snap_t, "aboveBar")
                    if key not in markers_dict:
                        markers_dict[key] = {
                            "time": snap_t,
                            "position": "aboveBar",
                            "color": style['bear_border'],
                            "shape": "arrowDown",
                            "text": f"📍{tf} Bear OB",
                            "category": f"smc_{tf.lower()}"
                        }
                        
        # Active unmitigated / unswept FVGs in range
        for fvg in data.get('fvgs', [])[-4:]:
            if fvg['top'] >= min_zone_price and fvg['bottom'] <= max_zone_price:
                is_bull = (fvg['type'] == 'bullish')
                fill = "rgba(255, 235, 59, 0.15)" if is_bull else "rgba(255, 64, 129, 0.15)"
                border = "#ffeb3b" if is_bull else "#ff4081"
                fvg_t = fvg.get('time')
                c_time = int(fvg_t.timestamp()) if hasattr(fvg_t, 'timestamp') else (int(fvg_t) if fvg_t else 0)
                t_str = fvg_t.strftime('%d %b %H:%M') if hasattr(fvg_t, 'strftime') else ''
                smc_zones.append({
                    "top": fvg['top'],
                    "bottom": fvg['bottom'],
                    "fill": fill,
                    "border": border,
                    "type": "fvg",
                    "side": fvg['type'],
                    "tf": tf,
                    "candle_time": c_time,
                    "time_str": t_str
                })
                # Add pointer marker directly on the responsible displacement candle
                if c_time > 0 and not ohlc.empty:
                    c_dt = pd.to_datetime(c_time, unit='s')
                    match = ohlc.index[ohlc.index <= c_dt]
                    snap_t = int(match[-1].timestamp()) if len(match) > 0 else c_time
                    pos = "belowBar" if is_bull else "aboveBar"
                    shape = "arrowUp" if is_bull else "arrowDown"
                    key = (snap_t, pos)
                    if key not in markers_dict:
                        markers_dict[key] = {
                            "time": snap_t,
                            "position": pos,
                            "color": border,
                            "shape": shape,
                            "text": f"📍{tf} {'Bull' if is_bull else 'Bear'} FVG",
                            "category": f"smc_{tf.lower()}"
                        }

    # 1. Market Profile (TPO) & Volume Profile (VP) Levels
    fut_df = df[df['symbol'].str.contains("FUT", regex=True, na=False)].copy()
    profile_levels = compute_profile_levels(spot_df, fut_df, index_name, timeframe)

    # Strategy entry/exit/SL simulation removed per user request for performance and clarity
    strat_trades = []
    active_trade = {"is_active": False}
    strat_metrics = {}

    # Sort markers chronologically for Lightweight Charts
    markers = sorted(list(markers_dict.values()), key=lambda x: x['time'])

    # --- FUTURES PROCESSING (Candles, CVD, OI, Orderflow Concepts) ---
    fut_df = df[df['symbol'].str.contains("FUT", regex=True, na=False)].copy()
    fut_candles = []
    fut_vwap_data = []
    fut_vwap_vol_s = pd.Series(dtype=np.float64)
    fut_delta_data = []
    fut_cvd_data = []
    fut_buy_cvd_data = []
    fut_sell_cvd_data = []
    fut_oi_data = []
    fut_oi_cum_data = []
    fut_markers_dict = {}
    session_fut_summary = {}

    if not fut_df.empty and 'ltp' in fut_df.columns:
        fut_df.set_index('timestamp', inplace=True)
        fut_df.sort_index(inplace=True)
        fut_ohlc = fut_df['ltp'].resample(timeframe).ohlc().dropna()
        if not fut_ohlc.empty:
            fut_buy_vol = fut_df['buy_vol'].resample(timeframe).sum().reindex(fut_ohlc.index).fillna(0)
            fut_sell_vol = fut_df['sell_vol'].resample(timeframe).sum().reindex(fut_ohlc.index).fillna(0)
            fut_tot_vol = fut_buy_vol + fut_sell_vol

            # Daily Session Futures VWAP (resets at 09:15; prefers cumulative exchange volume diff with buy+sell fallback)
            if 'volume' in fut_df.columns:
                fut_cum_vol_s = fut_df['volume'].resample(timeframe).last().reindex(fut_ohlc.index).ffill()
                fut_diff_vol = fut_cum_vol_s.groupby(fut_ohlc.index.date).diff().fillna(0.0).clip(lower=0.0)
                fut_vwap_vol_arr = np.where(fut_diff_vol.values > 0, fut_diff_vol.values, fut_tot_vol.values)
            else:
                fut_vwap_vol_arr = fut_tot_vol.values
            fut_vwap_vol_s = pd.Series(fut_vwap_vol_arr, index=fut_ohlc.index, dtype=np.float64)
            fut_tp_s = (fut_ohlc['high'] + fut_ohlc['low'] + fut_ohlc['close']) / 3.0
            fut_cum_pv = (fut_tp_s * fut_vwap_vol_s).groupby(fut_ohlc.index.date).cumsum()
            fut_cum_v = fut_vwap_vol_s.groupby(fut_ohlc.index.date).cumsum()
            fut_vwap_s = pd.Series(
                np.divide(
                    fut_cum_pv.values,
                    fut_cum_v.values,
                    out=fut_tp_s.values.copy(),
                    where=(fut_cum_v.values > 0),
                ),
                index=fut_ohlc.index,
                dtype=np.float64
            )
            fut_buy_lots = (fut_buy_vol / lot_size).round()
            fut_sell_lots = (fut_sell_vol / lot_size).round()
            fut_net_delta = fut_buy_lots - fut_sell_lots
            fut_net_cvd = fut_net_delta.groupby(fut_net_delta.index.date).cumsum()
            fut_buy_cvd = fut_buy_lots.groupby(fut_buy_lots.index.date).cumsum()
            fut_sell_cvd = fut_sell_lots.groupby(fut_sell_lots.index.date).cumsum()

            # Futures Capital & Turnover in Crores (Aggressor Turnover & Exchange SPAN Margin)
            fut_buy_cr_series = ((fut_df['buy_vol'] * fut_df['ltp']).resample(timeframe).sum().reindex(fut_ohlc.index).fillna(0)) / 10000000.0
            fut_sell_cr_series = ((fut_df['sell_vol'] * fut_df['ltp']).resample(timeframe).sum().reindex(fut_ohlc.index).fillna(0)) / 10000000.0
            fut_buy_margin_cr_series = (fut_buy_lots * margin_per_lot) / 10000000.0
            fut_sell_margin_cr_series = (fut_sell_lots * margin_per_lot) / 10000000.0

            if 'oi' in fut_df.columns:
                fut_oi_series = fut_df['oi'].resample(timeframe).last().reindex(fut_ohlc.index).ffill()
                fut_oi_lots = (fut_oi_series / lot_size).round()
                fut_oi_change = fut_oi_lots.groupby(fut_oi_lots.index.date).diff().fillna(0)
                fut_oi_cum = fut_oi_change.groupby(fut_oi_change.index.date).cumsum()
            else:
                fut_oi_change = pd.Series(0, index=fut_ohlc.index)
                fut_oi_cum = pd.Series(0, index=fut_ohlc.index)
                fut_oi_lots = pd.Series(0, index=fut_ohlc.index)

            # Rolling stats for orderflow analytics
            fut_delta_ma = fut_net_delta.abs().rolling(10, min_periods=1).mean()
            fut_delta_std = fut_net_delta.abs().rolling(20, min_periods=1).std()
            fut_delta_mean = fut_net_delta.abs().rolling(20, min_periods=1).mean()
            fut_vol_ma = fut_tot_vol.rolling(10, min_periods=1).mean()

            tr1 = fut_ohlc['high'] - fut_ohlc['low']
            tr2 = (fut_ohlc['high'] - fut_ohlc['close'].shift(1)).abs()
            tr3 = (fut_ohlc['low'] - fut_ohlc['close'].shift(1)).abs()
            fut_tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
            fut_tr_ma = fut_tr.rolling(14, min_periods=1).mean()

            fut_rolling_h = fut_ohlc['high'].rolling(10).max().shift(1)
            fut_rolling_l = fut_ohlc['low'].rolling(10).min().shift(1)
            fut_cvd_h = fut_net_cvd.rolling(10).max().shift(1)
            fut_cvd_l = fut_net_cvd.rolling(10).min().shift(1)

            fut_oi_chg_abs = fut_oi_change.abs()
            fut_oi_ma = fut_oi_chg_abs.rolling(10, min_periods=1).mean()
            fut_oi_std = fut_oi_chg_abs.rolling(20, min_periods=1).std()
            fut_oi_mean = fut_oi_chg_abs.rolling(20, min_periods=1).mean()

            def add_fut_marker(t, pos, color, shape, text, cat):
                key = (t, pos)
                prio_map = {"absorption": 4, "rapid_oi": 3, "exhaustion": 2, "divergence": 1}
                curr_cat = fut_markers_dict[key].get("category") if key in fut_markers_dict else None
                if key not in fut_markers_dict or prio_map.get(cat, 0) > prio_map.get(curr_cat, 0):
                    fut_markers_dict[key] = {
                        "time": t,
                        "position": pos,
                        "color": color,
                        "shape": shape,
                        "text": text,
                        "category": cat
                    }

            for dt, row in fut_ohlc.iterrows():
                t_sec = int(dt.timestamp())
                c_range = float(row['high'] - row['low'])
                fd_val = float(fut_net_delta.loc[dt]) if dt in fut_net_delta.index else 0.0
                fb_lots = float(fut_buy_lots.loc[dt]) if dt in fut_buy_lots.index else 0.0
                fs_lots = float(fut_sell_lots.loc[dt]) if dt in fut_sell_lots.index else 0.0
                f_cvd_val = float(fut_net_cvd.loc[dt]) if dt in fut_net_cvd.index else 0.0
                fb_cvd_val = float(fut_buy_cvd.loc[dt]) if dt in fut_buy_cvd.index else 0.0
                fs_cvd_val = float(fut_sell_cvd.loc[dt]) if dt in fut_sell_cvd.index else 0.0
                fb_cr = float(fut_buy_cr_series.loc[dt]) if dt in fut_buy_cr_series.index else 0.0
                fs_cr = float(fut_sell_cr_series.loc[dt]) if dt in fut_sell_cr_series.index else 0.0
                fb_m_cr = float(fut_buy_margin_cr_series.loc[dt]) if dt in fut_buy_margin_cr_series.index else 0.0
                fs_m_cr = float(fut_sell_margin_cr_series.loc[dt]) if dt in fut_sell_margin_cr_series.index else 0.0

                foi_val = float(fut_oi_change.loc[dt]) if dt in fut_oi_change.index else 0.0
                foi_cum_val = float(fut_oi_cum.loc[dt]) if dt in fut_oi_cum.index else 0.0
                foi_tot_val = float(fut_oi_lots.loc[dt]) if dt in fut_oi_lots.index else 0.0

                f_ma_val = float(fut_delta_ma.loc[dt]) if dt in fut_delta_ma.index else 0.0
                f_std_val = float(fut_delta_std.loc[dt]) if (dt in fut_delta_std.index and pd.notna(fut_delta_std.loc[dt]) and fut_delta_std.loc[dt] > 0) else 1.0
                f_mean_val = float(fut_delta_mean.loc[dt]) if dt in fut_delta_mean.index and pd.notna(fut_delta_mean.loc[dt]) else 0.0
                fd_z = (abs(fd_val) - f_mean_val) / f_std_val

                foi_std_val = float(fut_oi_std.loc[dt]) if (dt in fut_oi_std.index and pd.notna(fut_oi_std.loc[dt]) and fut_oi_std.loc[dt] > 0) else 1.0
                foi_mean_val = float(fut_oi_mean.loc[dt]) if dt in fut_oi_mean.index and pd.notna(fut_oi_mean.loc[dt]) else 0.0
                foi_z = (abs(foi_val) - foi_mean_val) / foi_std_val

                # 4-Quadrant Futures Classification
                is_fut_up = row['close'] >= row['open']
                if foi_val >= 0:
                    if is_fut_up:
                        regime = "LONG_BUILDUP"
                        regime_lbl = "Long Buildup"
                        regime_col = "#00e676"
                    else:
                        regime = "SHORT_BUILDUP"
                        regime_lbl = "Short Buildup"
                        regime_col = "#ff1744"
                else:
                    if is_fut_up:
                        regime = "SHORT_COVERING"
                        regime_lbl = "Short Covering"
                        regime_col = "#00e5ff"
                    else:
                        regime = "LONG_UNWINDING"
                        regime_lbl = "Long Unwinding"
                        regime_col = "#ff9100"

                # 3x Net Delta Surge on SMA
                is_f_3x = (f_ma_val > 0 and abs(fd_val) >= 3.0 * f_ma_val) and abs(fd_val) >= 50
                if fd_val >= 0:
                    fd_col = "rgba(0, 255, 0, 1.0)" if is_f_3x else "rgba(0, 200, 83, 0.6)"
                else:
                    fd_col = "rgba(255, 0, 0, 1.0)" if is_f_3x else "rgba(255, 23, 68, 0.6)"

                # --- 1. ABSORPTION DETECTION ---
                is_abs_bear = False
                is_abs_bull = False
                if c_range > 0:
                    f_tot_v = float(fut_tot_vol.loc[dt]) if dt in fut_tot_vol.index else 0.0
                    f_vma = float(fut_vol_ma.loc[dt]) if dt in fut_vol_ma.index else 1.0
                    f_trma = float(fut_tr_ma.loc[dt]) if dt in fut_tr_ma.index else 1.0
                    is_compressed = (f_tot_v > f_vma * 1.4 and c_range < f_trma * 0.75)

                    # Bearish Absorption: Heavy buy flow absorbed at resistance
                    has_heavy_buy = (fd_val > 0 and (fd_z >= 1.8 or (f_ma_val > 0 and fd_val >= 2.0 * f_ma_val) or fb_lots >= 250))
                    if has_heavy_buy and (row['close'] <= row['open'] or (row['high'] - row['close'])/c_range >= 0.55 or is_compressed):
                        is_abs_bear = True
                        add_fut_marker(t_sec, "aboveBar", "#FF1744", "arrowDown", "🧊 ABS", "absorption")
                        inst_alerts.append({
                            "time": t_sec,
                            "time_str": dt.strftime("%H:%M"),
                            "type": "ICEBERG_BEAR",
                            "cr": round(fb_lots * lot_size * float(row['close']) / 1e7, 1),
                            "lots": int(fb_lots),
                            "side": "FUT_BEARISH_ABSORPTION",
                            "text": f"🧊 Futures Bearish Absorption: {int(fb_lots)} buy lots swallowed at Ask (Ceiling)"
                        })

                    # Bullish Absorption: Heavy sell flow absorbed at support
                    has_heavy_sell = (fd_val < 0 and (fd_z >= 1.8 or (f_ma_val > 0 and abs(fd_val) >= 2.0 * f_ma_val) or fs_lots >= 250))
                    if has_heavy_sell and (row['close'] >= row['open'] or (row['close'] - row['low'])/c_range >= 0.55 or is_compressed):
                        is_abs_bull = True
                        add_fut_marker(t_sec, "belowBar", "#00E5FF", "arrowUp", "🧊 ABS", "absorption")
                        inst_alerts.append({
                            "time": t_sec,
                            "time_str": dt.strftime("%H:%M"),
                            "type": "ICEBERG_BULL",
                            "cr": round(fs_lots * lot_size * float(row['close']) / 1e7, 1),
                            "lots": int(fs_lots),
                            "side": "FUT_BULLISH_ABSORPTION",
                            "text": f"🧊 Futures Bullish Absorption: {int(fs_lots)} sell lots swallowed at Bid (Support)"
                        })

                # --- 2. RAPID OI CHANGES (Spikes >= 2.0 std dev) ---
                is_rapid_oi = False
                rapid_oi_tag = ""
                foi_ma_val = float(fut_oi_ma.loc[dt]) if (dt in fut_oi_ma.index and pd.notna(fut_oi_ma.loc[dt])) else 0.0
                if (foi_z >= 2.0 or (foi_ma_val > 0 and abs(foi_val) >= 2.5 * foi_ma_val)) and abs(foi_val) >= 150:
                    is_rapid_oi = True
                    if foi_val > 0:
                        if is_fut_up:
                            rapid_oi_tag = "RAPID_LONGS"
                            add_fut_marker(t_sec, "belowBar", "#00E676", "arrowUp", "⚡ +OI", "rapid_oi")
                        else:
                            rapid_oi_tag = "RAPID_SHORTS"
                            add_fut_marker(t_sec, "aboveBar", "#FF1744", "arrowDown", "⚡ +OI", "rapid_oi")
                    else:
                        if is_fut_up:
                            rapid_oi_tag = "RAPID_SQUEEZE"
                            add_fut_marker(t_sec, "belowBar", "#00E5FF", "arrowUp", "⚡ Cover", "rapid_oi")
                        else:
                            rapid_oi_tag = "RAPID_UNWIND"
                            add_fut_marker(t_sec, "aboveBar", "#FF9100", "arrowDown", "⚡ Unwind", "rapid_oi")

                    if abs(foi_val) >= 300:
                        inst_alerts.append({
                            "time": t_sec,
                            "time_str": dt.strftime("%H:%M"),
                            "type": "PE_WRITING" if (rapid_oi_tag in ["RAPID_LONGS", "RAPID_SQUEEZE"]) else "CE_WRITING",
                            "cr": round(abs(foi_val) * lot_size * float(row['close']) / 1e7, 1),
                            "lots": int(abs(foi_val)),
                            "side": regime,
                            "text": f"⚡ Futures Rapid OI {regime_lbl}: {int(abs(foi_val))} lots (Z={foi_z:.1f})"
                        })

                # --- 3. EXHAUSTION SIGNALS ---
                is_exh_bear = False
                is_exh_bull = False
                if dt in fut_rolling_h.index and pd.notna(fut_rolling_h.loc[dt]) and dt in fut_rolling_l.index and pd.notna(fut_rolling_l.loc[dt]):
                    f_tot_v = float(fut_tot_vol.loc[dt]) if dt in fut_tot_vol.index else 0.0
                    f_vma = float(fut_vol_ma.loc[dt]) if dt in fut_vol_ma.index and fut_vol_ma.loc[dt] > 0 else 1.0
                    # Bearish Buyer Exhaustion at Swing High
                    if row['high'] >= fut_rolling_h.loc[dt] and (f_tot_v < f_vma * 0.65 or (fd_val < 0 and fd_z > 0.5)):
                        is_exh_bear = True
                        add_fut_marker(t_sec, "aboveBar", "#FF6D00", "circle", "EXH", "exhaustion")
                    # Bullish Seller Exhaustion at Swing Low
                    elif row['low'] <= fut_rolling_l.loc[dt] and (f_tot_v < f_vma * 0.65 or (fd_val > 0 and fd_z > 0.5)):
                        is_exh_bull = True
                        add_fut_marker(t_sec, "belowBar", "#00E5FF", "circle", "EXH", "exhaustion")

                # --- 4. CVD DIVERGENCE SIGNALS ---
                is_div_bear = False
                is_div_bull = False
                if dt in fut_rolling_h.index and pd.notna(fut_rolling_h.loc[dt]) and dt in fut_cvd_h.index and pd.notna(fut_cvd_h.loc[dt]):
                    # Bearish Divergence: Price higher, CVD lower
                    if row['high'] >= fut_rolling_h.loc[dt] and f_cvd_val < fut_cvd_h.loc[dt] * 0.95:
                        is_div_bear = True
                        add_fut_marker(t_sec, "aboveBar", "#E040FB", "circle", "DIV", "divergence")
                    # Bullish Divergence: Price lower, CVD higher
                    elif row['low'] <= fut_rolling_l.loc[dt] and f_cvd_val > fut_cvd_l.loc[dt] * 0.95:
                        is_div_bull = True
                        add_fut_marker(t_sec, "belowBar", "#E040FB", "circle", "DIV", "divergence")

                # Determine active signal label for candle hover banner
                sig_tag = ""
                sig_col = ""
                if is_abs_bull:
                    sig_tag = "🧊 Bullish Absorption"
                    sig_col = "#00e5ff"
                elif is_abs_bear:
                    sig_tag = "🧊 Bearish Absorption"
                    sig_col = "#ff1744"
                elif rapid_oi_tag == "RAPID_LONGS":
                    sig_tag = "⚡ Rapid Longs (+OI)"
                    sig_col = "#00e676"
                elif rapid_oi_tag == "RAPID_SHORTS":
                    sig_tag = "⚡ Rapid Shorts (+OI)"
                    sig_col = "#ff1744"
                elif rapid_oi_tag == "RAPID_SQUEEZE":
                    sig_tag = "⚡ Short Squeeze"
                    sig_col = "#00e5ff"
                elif rapid_oi_tag == "RAPID_UNWIND":
                    sig_tag = "⚡ Long Liquidation"
                    sig_col = "#ff9100"
                elif is_exh_bull:
                    sig_tag = "Seller Exhaustion"
                    sig_col = "#00e5ff"
                elif is_exh_bear:
                    sig_tag = "Buyer Exhaustion"
                    sig_col = "#ff6d00"
                elif is_div_bull:
                    sig_tag = "CVD Bull Divergence"
                    sig_col = "#e040fb"
                elif is_div_bear:
                    sig_tag = "CVD Bear Divergence"
                    sig_col = "#e040fb"

                fut_candles.append({
                    "time": t_sec,
                    "open": float(row['open']),
                    "high": float(row['high']),
                    "low": float(row['low']),
                    "close": float(row['close']),
                    "signal": sig_tag,
                    "signal_col": sig_col
                })
                fv_val = float(fut_vwap_s.loc[dt]) if dt in fut_vwap_s.index else float(row['close'])
                fut_vwap_data.append({"time": t_sec, "value": round(fv_val, 2)})

                fut_delta_data.append({
                    "time": t_sec,
                    "value": fd_val,
                    "buy_lots": fb_lots,
                    "sell_lots": fs_lots,
                    "color": fd_col,
                    "is_3x": bool(is_f_3x)
                })

                fut_cvd_data.append({
                    "time": t_sec,
                    "value": f_cvd_val,
                    "buy_cvd": fb_cvd_val,
                    "sell_cvd": fs_cvd_val,
                    "delta_lots": fd_val,
                    "buy_lots": fb_lots,
                    "sell_lots": fs_lots,
                    "buy_cr": round(fb_cr, 2),
                    "sell_cr": round(fs_cr, 2),
                    "net_cr": round(fb_cr - fs_cr, 2),
                    "buy_margin_cr": round(fb_m_cr, 2),
                    "sell_margin_cr": round(fs_m_cr, 2),
                    "is_3x": bool(is_f_3x),
                    "is_abs_bull": bool(is_abs_bull),
                    "is_abs_bear": bool(is_abs_bear),
                    "is_exh_bull": bool(is_exh_bull),
                    "is_exh_bear": bool(is_exh_bear),
                    "is_div_bull": bool(is_div_bull),
                    "is_div_bear": bool(is_div_bear),
                    "regime_lbl": regime_lbl,
                    "regime_col": regime_col
                })
                fut_buy_cvd_data.append({"time": t_sec, "value": fb_cvd_val})
                fut_sell_cvd_data.append({"time": t_sec, "value": fs_cvd_val})

                # Futures OI color styling: Neon glow on rapid OI changes
                if foi_val >= 0:
                    if is_rapid_oi:
                        foi_col = "rgba(0, 255, 128, 1.0)" if is_fut_up else "rgba(255, 23, 68, 1.0)"
                    else:
                        foi_col = "rgba(0, 230, 118, 0.70)"
                else:
                    if is_rapid_oi:
                        foi_col = "rgba(0, 229, 255, 1.0)" if is_fut_up else "rgba(255, 145, 0, 1.0)"
                    else:
                        foi_col = "rgba(255, 23, 68, 0.50)"

                fut_oi_data.append({
                    "time": t_sec,
                    "value": foi_val,
                    "oi_cum": foi_cum_val,
                    "oi_total": foi_tot_val,
                    "color": foi_col,
                    "is_rapid_oi": bool(is_rapid_oi),
                    "regime": regime,
                    "regime_lbl": regime_lbl,
                    "regime_col": regime_col,
                    "foi_z": round(float(foi_z), 2)
                })
                fut_oi_cum_data.append({"time": t_sec, "value": foi_cum_val})

            # Session Futures Orderflow Totals for Today's Date in Crores
            fut_today_date = ohlc.index[-1].date() if not ohlc.empty else fut_ohlc.index[-1].date()
            fut_today_mask = (fut_ohlc.index.date == fut_today_date)
            if not fut_today_mask.any():
                fut_today_date = fut_ohlc.index[-1].date()
                fut_today_mask = (fut_ohlc.index.date == fut_today_date)

            fut_b_cr_tot = round(float(fut_buy_cr_series[fut_today_mask].sum()), 2)
            fut_s_cr_tot = round(float(fut_sell_cr_series[fut_today_mask].sum()), 2)
            fut_net_cr_tot = round(fut_b_cr_tot - fut_s_cr_tot, 2)
            fut_b_m_tot = round(float(fut_buy_margin_cr_series[fut_today_mask].sum()), 2)
            fut_s_m_tot = round(float(fut_sell_margin_cr_series[fut_today_mask].sum()), 2)

            fut_b_lots_tot = int(fut_buy_lots[fut_today_mask].sum())
            fut_s_lots_tot = int(fut_sell_lots[fut_today_mask].sum())
            fut_net_lots_tot = int(fut_b_lots_tot - fut_s_lots_tot)
            fut_oi_chg_tot = int(fut_oi_change[fut_today_mask].sum())

            fut_tot_cr = fut_b_cr_tot + fut_s_cr_tot
            fut_bull_pct = round((fut_b_cr_tot / fut_tot_cr) * 100, 1) if fut_tot_cr > 0 else 50.0
            fut_bear_pct = round(100.0 - fut_bull_pct, 1)

            if fut_bull_pct >= 55.0:
                f_bias_lbl = "BULLISH FLOW"
                f_bias_col = "#00e676"
            elif fut_bull_pct <= 45.0:
                f_bias_lbl = "BEARISH FLOW"
                f_bias_col = "#ff1744"
            else:
                f_bias_lbl = "NEUTRAL / BALANCED"
                f_bias_col = "#ffd600"

            session_fut_summary = {
                "date": fut_today_date.strftime("%Y-%m-%d"),
                "buy_cr": fut_b_cr_tot,
                "sell_cr": fut_s_cr_tot,
                "net_cr": fut_net_cr_tot,
                "buy_margin_cr": fut_b_m_tot,
                "sell_margin_cr": fut_s_m_tot,
                "buy_lots": fut_b_lots_tot,
                "sell_lots": fut_s_lots_tot,
                "net_delta_lots": fut_net_lots_tot,
                "oi_chg_lots": fut_oi_chg_tot,
                "bull_pct": fut_bull_pct,
                "bear_pct": fut_bear_pct,
                "bias_lbl": f_bias_lbl,
                "bias_col": f_bias_col
            }

    fut_markers = sorted(list(fut_markers_dict.values()), key=lambda x: x['time'])

    # Session Orderflow Totals for Today's Date in Crores
    session_of_summary = {}
    if not ohlc.empty:
        today_date = ohlc.index[-1].date()
        today_mask = (ohlc.index.date == today_date)
        
        ce_b_cr_tot = round(float(ce_buy_cr_series[today_mask].sum()), 2)
        pe_b_cr_tot = round(float(pe_buy_cr_series[today_mask].sum()), 2)
        ce_s_cr_tot = round(float(ce_sell_cr_series[today_mask].sum()), 2)
        pe_s_cr_tot = round(float(pe_sell_cr_series[today_mask].sum()), 2)
        
        ce_w_cr_tot = round(float(ce_writing_cr_series[today_mask].sum()), 2)
        pe_w_cr_tot = round(float(pe_writing_cr_series[today_mask].sum()), 2)
        
        ce_b_lots_tot = int(ce_buy_lots[today_mask].sum())
        pe_b_lots_tot = int(pe_buy_lots[today_mask].sum())
        ce_s_lots_tot = int(ce_sell_lots[today_mask].sum())
        pe_s_lots_tot = int(pe_sell_lots[today_mask].sum())

        # Bullish Directional Force = Call Buying Outlay + Put Selling (Support Margin)
        # Bearish Directional Force = Call Selling (Resistance Margin) + Put Buying Outlay
        bull_force_cr = round(ce_b_cr_tot + pe_s_cr_tot, 2)
        bear_force_cr = round(ce_s_cr_tot + pe_b_cr_tot, 2)
        net_force_cr = round(bull_force_cr - bear_force_cr, 2)
        
        tot_force = bull_force_cr + bear_force_cr
        bull_pct = round((bull_force_cr / tot_force) * 100, 1) if tot_force > 0 else 50.0
        bear_pct = round(100.0 - bull_pct, 1)
        
        if bull_pct >= 58.0:
            bias_lbl = "BULLISH FLOW"
            bias_col = "#00e676"
        elif bull_pct <= 42.0:
            bias_lbl = "BEARISH FLOW"
            bias_col = "#ff1744"
        else:
            bias_lbl = "NEUTRAL / BALANCED"
            bias_col = "#ffd600"
            
        session_of_summary = {
            "date": today_date.strftime("%Y-%m-%d"),
            "ce_buy_cr": ce_b_cr_tot,
            "ce_sell_cr": ce_s_cr_tot,
            "pe_buy_cr": pe_b_cr_tot,
            "pe_sell_cr": pe_s_cr_tot,
            "ce_margin_cr": ce_w_cr_tot,
            "pe_margin_cr": pe_w_cr_tot,
            "ce_buy_lots": ce_b_lots_tot,
            "ce_sell_lots": ce_s_lots_tot,
            "pe_buy_lots": pe_b_lots_tot,
            "pe_sell_lots": pe_s_lots_tot,
            "bull_force_cr": bull_force_cr,
            "bear_force_cr": bear_force_cr,
            "net_force_cr": net_force_cr,
            "bull_pct": bull_pct,
            "bear_pct": bear_pct,
            "bias_lbl": bias_lbl,
            "bias_col": bias_col
        }

    # Daily Session Spot VWAP (Spot Typical Price weighted by Futures traded volume, resetting daily)
    spot_vwap_data = []
    if not ohlc.empty:
        spot_tp_s = (ohlc['high'] + ohlc['low'] + ohlc['close']) / 3.0
        spot_vol_s = fut_vwap_vol_s.reindex(ohlc.index).fillna(0.0) if not fut_vwap_vol_s.empty else pd.Series(0.0, index=ohlc.index)
        opt_vol_s = (buy_lots + sell_lots).reindex(ohlc.index).fillna(0.0) * lot_size
        spot_vol_s = pd.Series(np.where(spot_vol_s.values > 0, spot_vol_s.values, opt_vol_s.values), index=ohlc.index, dtype=np.float64)
        spot_vol_s = pd.Series(np.where(spot_vol_s.values > 0, spot_vol_s.values, 1.0), index=ohlc.index, dtype=np.float64)
        s_cum_pv = (spot_tp_s * spot_vol_s).groupby(ohlc.index.date).cumsum()
        s_cum_v = spot_vol_s.groupby(ohlc.index.date).cumsum()
        spot_vwap_s = s_cum_pv / s_cum_v
        spot_vwap_data = [
            {"time": int(dt.timestamp()), "value": round(float(val), 2)}
            for dt, val in spot_vwap_s.items()
        ]

    latest_timestamp_str = str(ohlc.index[-1].strftime("%d %b %H:%M")) if not ohlc.empty else ""
    return json.dumps({
        "candles": candles,
        "spot_vwap": spot_vwap_data,
        "delta": delta_data,
        "buy_delta": buy_delta_data,
        "sell_delta": sell_delta_data,
        "cvd": cvd_data,
        "buy_cvd": buy_cvd_data,
        "sell_cvd": sell_cvd_data,
        "ce_buy_delta": ce_buy_delta_data,
        "pe_buy_delta": pe_buy_delta_data,
        "ce_buy_cvd": ce_buy_cvd_data,
        "pe_buy_cvd": pe_buy_cvd_data,
        "net_buy_cvd": net_buy_cvd_data,
        "ce_sell_delta": ce_sell_delta_data,
        "pe_sell_delta": pe_sell_delta_data,
        "ce_sell_cvd": ce_sell_cvd_data,
        "pe_sell_cvd": pe_sell_cvd_data,
        "net_sell_cvd": net_sell_cvd_data,
        "ce_oi": ce_oi_data,
        "pe_oi": pe_oi_data,
        "ce_oi_cum": ce_oi_cum_data,
        "pe_oi_cum": pe_oi_cum_data,
        "session_orderflow": session_of_summary,
        "session_futures_orderflow": session_fut_summary,
        "strike_oi_frames": strike_oi_frames,
        "smc_zones": smc_zones,
        "profile_levels": profile_levels,
        "markers": markers,
        "orderflow_markers": [],
        "oi_markers": [],
        "inst_alerts": inst_alerts,
        "smc_strategy_trades": [],
        "active_smc_trade": active_trade,
        "smc_strategy_metrics": strat_metrics,
        "is_live": LIVE_WS_CONNECTED,
        "data_mode": "LIVE" if LIVE_WS_CONNECTED else "HISTORICAL",
        "last_date": latest_timestamp_str,
        "fut_candles": fut_candles,
        "fut_vwap": fut_vwap_data,
        "fut_markers": fut_markers,
        "fut_delta": fut_delta_data,
        "fut_cvd": fut_cvd_data,
        "fut_buy_cvd": fut_buy_cvd_data,
        "fut_sell_cvd": fut_sell_cvd_data,
        "fut_oi": fut_oi_data,
        "fut_oi_cum": fut_oi_cum_data
    })

@app.route("/api/status")
def get_server_status():
    global LIVE_WS_CONNECTED, LAST_LIVE_TICK_TIME, TICK_DATA_CACHE
    latest_times = {}
    for idx, c in TICK_DATA_CACHE.items():
        df = c.get('df')
        if df is not None and not df.empty and 'timestamp' in df.columns:
            latest_times[idx] = str(df['timestamp'].max())
    return jsonify({
        "live_connected": LIVE_WS_CONNECTED,
        "last_live_tick": str(LAST_LIVE_TICK_TIME) if LAST_LIVE_TICK_TIME else None,
        "cached_indices": list(TICK_DATA_CACHE.keys()),
        "latest_data_times": latest_times
    })

TV_JSON_CACHE = {}
tv_cache_lock = threading.Lock()

@app.route("/api/tv/chart/<index_name>/<symbol>/<timeframe>")
def get_tv_chart(index_name, symbol, timeframe):
    df = load_tick_data(index_name)
    if df is None or df.empty:
        return jsonify({"error": "No data available"})
    
    # Normalize timeframes for Pandas 2.x
    tf_lower = str(timeframe).lower()
    if tf_lower in ['1m', '1min']:
        timeframe = '1Min'
    elif tf_lower in ['5m', '5min']:
        timeframe = '5Min'
    elif tf_lower in ['15m', '15min']:
        timeframe = '15Min'
    elif tf_lower in ['1h', '60min']:
        timeframe = '1h'
    elif tf_lower in ['4h', '240min']:
        timeframe = '4h'
    
    cache_key = (index_name.lower(), symbol.lower(), timeframe)
    
    with tv_cache_lock:
        entry = TV_JSON_CACHE.get(cache_key)
        if entry is not None:
            cached_time, cached_json = entry
            # Return cached JSON if generated within the last 15.0 seconds
            if time.time() - cached_time < 15.0:
                return Response(cached_json, mimetype='application/json')
            
    result_json = generate_tv_json(df, symbol, index_name, timeframe)
    
    with tv_cache_lock:
        if len(TV_JSON_CACHE) > 50:
            TV_JSON_CACHE.clear()
        TV_JSON_CACHE[cache_key] = (time.time(), result_json)
        
    return Response(result_json, mimetype='application/json')

@app.route("/api/chart/<index_name>/<symbol>/<timeframe>")
def get_chart(index_name, symbol, timeframe):
    df = load_tick_data(index_name)
    fig = generate_figure(df, symbol, index_name, timeframe)
    return json.dumps(fig, cls=plotly.utils.PlotlyJSONEncoder)

@app.route("/api/nse/participant-oi")
def get_nse_participant_oi():
    payload = get_participant_oi_summary(CACHE_DIR, days=10)
    return Response(json.dumps(payload), mimetype='application/json')

def preload_historical_caches():
    threading.Thread(
        target=lambda: get_participant_oi_summary(CACHE_DIR, days=10),
        daemon=True,
    ).start()
    time.sleep(0.5)
    print("=== [Preloader] Pre-warming NIFTY historical cache for instant display ===")
    try:
        df = load_tick_data('nifty')
        if df is not None and not df.empty:
            for tf in ['5Min', '1Min']:
                res = generate_tv_json(df, 'spot', 'nifty', tf)
                with tv_cache_lock:
                    TV_JSON_CACHE[('nifty', 'spot', tf)] = (time.time(), res)
        print("=== [Preloader] NIFTY Cache Ready! ===")
    except Exception as e:
        print(f"=== [Preloader] Error: {e} ===")

if __name__ == "__main__":
    threading.Thread(target=preload_historical_caches, daemon=True).start()
    port = getattr(user_config, "HTTP_PORT", 8050)
    host = getattr(user_config, "HTTP_HOST", "0.0.0.0")
    print(f"Starting Kite Orderflow Terminal on http://localhost:{port} ...")
    app.run(debug=False, port=port, host=host)
