# Kite Institutional Orderflow & SMC Terminal

An institutional-grade, real-time **Options & Futures Orderflow Analysis Terminal** for Indian equity derivatives (**NIFTY 50**, **BANKNIFTY**, and **SENSEX**), powered by the **Zerodha Kite Connect WebSocket API** and **TradingView Lightweight Charts (v4.1.1)**.

![Python](https://img.shields.io/badge/Python-3.10%2B-blue?logo=python)
![KiteConnect](https://img.shields.io/badge/Zerodha-KiteConnect%20v4-orange)
![LightweightCharts](https://img.shields.io/badge/TradingView-Lightweight%20Charts%204.1.1-green)
![Flask](https://img.shields.io/badge/Flask-REST%20API-lightgrey?logo=flask)
![License](https://img.shields.io/badge/License-MIT-purple)

---

## 📸 Terminal Preview

![Kite Institutional Orderflow Terminal](assets/terminal_overview.png)

*Live Terminal Overview: Auto-expanded Spot (SMC + Session VWAP + Gamma Flip, Call/Put Gamma Walls & Net GEX Strip + TPO/Volume Profiles) and Futures (Orderflow Absorptions + Futures VWAP) charts paired with restorable subchart controls and the **Strike Open Interest, Orderflow, Gamma Walls & Snapshot Comparison Board** directly below.*

---

## 🌟 Key Features

### 1. Real-Time Aggressor Inference (Lee-Ready Algorithm)
- Evaluates Level 2 market depth and tick trade prices to infer **Aggressive Buyers** (hitting the Ask) vs. **Aggressive Sellers** (dumping at the Bid).
- Computes tick-by-tick Delta Volume and aggregates into synchronized candlestick bars (1M, 5M, 15M, 1H, 4H).

### 2. Dual-Column Institutional Split Terminal & Overlays

![Dual Column Charts](assets/charts_dual_column.png)

- **Left Column (Spot, VWAP, GEX & Dynamic Options Flow)**:
  - **Spot Candlestick Chart**: Multi-timeframe SMC Order Blocks & Fair Value Gaps (5M, 15M, 1H, 4H), **Session VWAP** (`VWAP: ON`), **VWAP-style Gamma Flip Line, Gamma-Weighted Call/Put Walls & Signed Net GEX Strip** (`⚡ GEX/Walls: ON`), **TPO & Volume Profile** levels (`Profiles: ON`), and institutional iceberg markers.
  - **Combined Options CVD Chart**: CE Buy CVD (Electric Green), PE Buy CVD (Electric Magenta), CE Sell CVD / Resistance (Laser Red), PE Sell CVD / Support (Electric Cyan), and Net Options CVD (Gold).
  - **Dynamic ATM $\pm 3$ Options OI Change**: Bar-by-bar OI additions and unwinding in standardized **Lots** with 4-quadrant regime classification (`[Long Buildup]`, `[Short Buildup]`, `[Long Unwinding]`, `[Short Covering]`).
- **Right Column (Futures Orderflow & OI)**:
  - **Futures Candlestick Chart**: **Futures Session VWAP**, **TPO & Volume Profiles**, and direct orderflow patterns: `🧊 ABS` (Absorptions), `EXH` (Exhaustions), `DIV` (CVD Divergences), and `⚡ +OI` (Rapid OI surges $\ge 2.0\sigma$).
  - **Futures CVD Chart**: Net Futures CVD, Buy CVD, Sell CVD, and bar delta with 3x SMA neon glow.
  - **Futures OI Change**: Bar-by-bar Open Interest expansion/liquidation in standardized lots with cumulative OI trend.
- **Dynamic Subchart Layout (`Inline` / `Below` / `Hidden`)**:
  - Toggle subcharts (`Options CVD`, `Options OI Δ`, `Futures CVD`, `Futures OI Δ`) inline below their parent charts, docked in a full-width strip underneath, or hidden completely—automatically expanding the Spot and Futures chart heights.

### 3. Strike Open Interest, Orderflow, Gamma Walls & Snapshot Comparison Board

![Strike OI, Orderflow and Gamma Flip Board](assets/strike_oi_gex_board.png)

- **Crosshair-Synchronized Across Every Loaded Session**: Hovers seamlessly over any historical or live candle (`LIVE HH:MM`) via `strike_oi_frames` to replay exact **ATM $\pm 7$** strike positioning bar by bar.
- **Gamma Flip, Dealer Regime & Gamma Walls Banner**: Tracks live Spot relative to the zero-Gamma **Flip Level**, flagging `Pos GEX (Absorbed / Grind)` vs `Neg GEX (Moves Extend / Run)`, **Gamma-Weighted Call & Put Walls** (`🛡️PW` / `🧱CW` overlaid directly onto `#tv-spot`), **ATM Straddle Price**, **Exposure Weight (Above vs Below Spot)**, **Put/Call OI & PCR**, and **Strongest Support / Resistance Walls**.
- **Snapshot Comparison Mode (`T1 → T2`)**: Compare any live or hovered snapshot (`T2`) against `vs Session Open`, `vs -30 Min`, `vs -1 Hour`, `vs Prev Close`, or any pinned bar (`📌 Pin T1`) — displaying Spot & Straddle `% Δ`, Flip & Net GEX shift, Gamma Wall migration (`Held` vs rolled up/down), bidirectional strike-aligned OI migration bars, and hover tooltip diffs.
- **Per-Strike Anatomy**: Stacked Put OI vs Call OI bars with hatched **Intraday OI Δ**, `LB`/`SB`/`SC`/`LU` quadrant classification pills, vertical **`SPOT`** reference, dashed cyan **`⚡ FLIP`** marker, and **Top Buy / Top Sell** aggressive strikes.

### 4. Aggressive Options & Futures Flow Dashboards (in ₹ Crores)

![Aggressive Options and Futures Flow Dashboards](assets/orderflow_dashboard.png)

- Docked beneath the charts for both **Options** and **Futures** aggressive orderflow context, alongside **NSE EOD Participant-Wise Open Interest Δ (`FII`, `Pro`, `DII`, `Client`)**:
- **Options Flow & Margin Equivalent Dashboard**:
  - **Left Card (Active / Hovered Candle Flow)**: Dynamically binds to the crosshair hover timestamp across any of the 6 charts (and auto-reverts to `LIVE HH:MM` on mouse exit). Displays Call Buy vs Sell (₹ Cr), Put Buy vs Sell (₹ Cr), split ratio bars, Net Directional Flow ($[CE_{Buy} + PE_{Sell}] - [CE_{Sell} + PE_{Buy}]$ in ₹ Cr with Bullish %), and **estimated sell-side SPAN margin equivalent** (treating sell prints as fresh writes — see caveats below).
  - **Middle Card (Session Cumulative Context - Today)**: Aggregates full-day aggressive options turnover across all market participants in **₹ Crores**, estimated sell-side SPAN margin equivalent, Day Net Force, and overall flow bias badge.
  - **Right Card (NSE EOD Participant OI Δ - DoD Contracts)**: Syncs daily `fao_participant_oi_DDMMYYYY.csv` archives (`FII`, `Pro`, `DII`, `Client`), verifies exact `TOTAL` Long = Short conservation, skips market holidays cleanly, and renders proportional diverging `Idx Fut Δ`, `Idx CE Δ`, and `Idx PE Δ` bars side-by-side with `Session Cumulative Context` (plus `◀`/`▶` 10-day navigation and agreement indicator). *(Caveat: end-of-day settled positions across all index contracts combined — no intraday timing/price; contract counts ≠ ₹ premium or margin.)*
- **Futures Flow & Margin Equivalent Dashboard (Below Options)**:
  - **Left Card (Active / Hovered Candle Futures Flow)**: Displays aggressive Futures Buy (Ask) vs Sell (Bid) turnover in ₹ Cr & Lots, split ratio bar, candle Net Delta & OI Δ, 4-quadrant regime badge (`Long Buildup`, `Short Covering`, etc.), Candle Net Flow in ₹ Cr, and estimated SPAN margin equivalent.
  - **Right Card (Futures Session Cumulative Context - Today)**: Displays full-day aggressive Futures Buy vs Sell turnover in ₹ Cr & Lots, Day Net CVD & Day OI Δ, Day Net Flow (Bull % / Bear %), estimated SPAN margin equivalent, and session directional bias badge.

### 5. High-Performance Vectorized Architecture ($\le 50\text{ms}$ Latency) & Resilient Tick Streamer
- Vectorized array processing completely eliminates slow Pandas row iterations.
- Hardened `data_fetcher.py` & `backend_server.py` sanitizer: zeros the startup volume baseline, enforces strict monotonic cumulative volume across reconnections/overlapping streams, zeroes `>10s` blackout reconnect volume spikes, dynamically expands `ATM ±10` subscriptions intraday, and runs an active `10s/15s/30s` WebSocket stall watchdog.
- Dedicated asynchronous worker continuously drains WebSocket ticks and pre-computes frames in memory.
- Instant `Response` JSON serialization (`orjson` / `json.dumps`) keeps responses sub-50ms and prevents browser queuing.
- Lockstep 6-chart crosshair, VWAP/GEX overlay, and logical range drag/pan synchronization.

---

## 🏛️ Architecture Overview

```
                      ┌────────────────────────────┐
                      │    Zerodha Kite Server     │
                      │  (KiteTicker WebSocket)   │
                      └─────────────┬──────────────┘
                                    │ Real-time ticks (Spot, FUT, ATM +-10 Options)
                                    ▼
                      ┌────────────────────────────┐
                      │      data_fetcher.py       │
                      │  • Lee-Ready Aggressor     │
                      │  • Monotonic/Spike Guard   │
                      │  • Dynamic ATM Expansion   │
                      │  • 10s/15s/30s Watchdog    │
                      └──────┬──────────────┬──────┘
       Flushes to CSV files  │              │ Broadcasts on ws://localhost:8765
                             ▼              ▼
                     ┌──────────────┐┌────────────────────────────┐
                     │ data/{index} ││     backend_server.py      │
                     │  Tick Files  ││  • Vectorized Resampling   │
                     └──────┬───────┘│  • VWAP, GEX & Walls       │
                            │        │  • Strike OI / SMC Engine  │
                            └───────►│  • Flask REST API (:8050)  │
                                     └─────────────┬──────────────┘
                                                   │ Serves Web App & API
                                                   ▼
                                     ┌────────────────────────────┐
                                     │  TradingView Dual Terminal │
                                     │   (templates/index.html)   │
                                     │   (static/app.js + Compare)│
                                     └────────────────────────────┘
```

---

### Zero-Config 10-Day Sample Replay (Test Immediately Without Broker Keys)
The repository bundles **10 trading days of real NIFTY, BANKNIFTY, and SENSEX tick samples** (`SPOT`, `FUT`, and `ATM ± 4` options) under `sample_data/tick_vps/` and auto-loads them out-of-the-box:
```bash
git clone https://github.com/pradeepji09-beep/kite-orderflow.git
cd kite-orderflow
pip install -r requirements.txt
python backend_server.py
```
Open **`http://localhost:8050`** to replay all 10 sessions (Spot/Futures VWAP, Gamma Flip, Call/Put Gamma Walls & Net GEX, Strike OI & Snapshot Comparison Board, SMC Zones, and Orderflow Dashboards) with zero API setup.

---

## 🚀 Live Trading Setup (Kite Connect / Fyers v3)

### 1. Prerequisites
- Python 3.10 or higher.
- **Zerodha Kite Connect** account (API Key & Secret from [developers.kite.trade](https://developers.kite.trade/)) **OR** **Fyers API v3** app (`FYERS_CLIENT_ID` & `FYERS_SECRET_KEY` from [myapi.fyers.in](https://myapi.fyers.in/)).

### 2. Installation
Clone this repository and install dependencies:
```bash
git clone https://github.com/pradeepji09-beep/kite-orderflow.git
cd kite-orderflow
pip install -r requirements.txt
```

### 3. Configuration
Open `config.py` and select your broker (`BROKER_PROVIDER = "kite"` default, or `"fyers"`):
```python
# config.py
BROKER_PROVIDER = "kite"  # "kite" or "fyers"

# --- Option A: Zerodha Kite Connect ---
KITE_API_KEY = "your_kite_api_key_here"
KITE_API_SECRET = "your_kite_api_secret_here"

# (Optional) For automated zero-click login via TOTP:
KITE_USER_ID = "your_user_id"
KITE_PASSWORD = "your_password"
KITE_TOTP_SECRET = "your_base32_totp_secret"  # from your authenticator setup

# --- Option B: Fyers API v3 (set BROKER_PROVIDER = "fyers") ---
FYERS_CLIENT_ID = "your_fyers_client_id_here"
FYERS_SECRET_KEY = "your_fyers_secret_key_here"
```
*(Tip: You can also set these via environment variables).*

### 4. Generate Daily Access Token
Run the token updater for your chosen broker:
```bash
# For Zerodha Kite (default):
python update_token.py

# For Fyers API v3:
python update_token.py --broker fyers
```
- **Kite Automated Mode**: If `KITE_USER_ID`, `KITE_PASSWORD`, and `KITE_TOTP_SECRET` are set, it logs in headlessly and saves `access_token.txt`.
- **Fyers / Manual Web Mode**: Prints the broker OAuth login URL, exchanges `request_token` / `auth_code`, and writes `access_token.txt` or `fyers_access_token.txt`.

### 5. Launch the Terminal
#### On Windows:
Double-click `start_terminal.bat` (or run it from PowerShell/CMD).

#### On Linux / macOS / Manual Command Line:
Open two terminal tabs:
```bash
# Terminal 1: Start Real-Time Tick Streamer (--broker kite | fyers)
python data_fetcher.py

# Terminal 2: Start Flask Backend Server
python backend_server.py
```
Open your browser at **`http://localhost:8050`**.

---

## 📂 Project Structure

```
kite_orderflow/
├── config.py                 # Central configuration (Kite/Fyers credentials, ports, paths)
├── update_token.py           # Automated or interactive Kite/Fyers token updater
├── fyers_client.py           # Fyers API v3 compatibility client & live WebSocket bridge
├── nse_participant_oi.py     # NSE EOD participant-wise OI fetcher, conservation checker & DoD cache
├── data_fetcher.py           # WebSocket tick streamer & orderflow processor
├── backend_server.py         # Flask REST API & TradingView charting engine
├── smc_orderflow_indicators.py # Pure-python SMC & orderflow indicator formulas
├── sample_data/tick_vps/     # Bundled 10-day tick samples (NIFTY, BANKNIFTY, SENSEX)
├── requirements.txt          # Python package dependencies
├── .gitignore                # Excludes tokens, local data, cache, and logs (allows sample_data)
├── start_terminal.bat        # Windows one-click startup script
├── stop_terminal.bat         # One-click process shutdown script
├── README.md                 # Project documentation
├── templates/
│   └── index.html            # TradingView Dual-Column Split Terminal UI
├── static/
│   └── app.js                # Frontend client logic, VWAP/GEX & Strike Board
└── assets/                   # README screenshots & terminal UI previews
```

---

## 📊 Understanding the Orderflow Dashboard

### 1. Buying vs. Selling Asymmetry
In options trading:
- **Aggressive Option Buying Flow** is valued at premium outlay ($\text{Lots} \times \text{LotSize} \times \text{LTP}$).
- **Aggressive Option Selling Flow (Estimated Margin Equivalent)** prices sell-side volume at exchange **SPAN + Exposure Margin** (~₹1.30L/lot for NIFTY, ~₹1.40L for BANKNIFTY, ~₹1.20L for SENSEX) to represent the capital backing fresh option writing (see Measurement Limits below regarding long unwinding).

The dashboard displays both actual premium turnover (Buying) and estimated SPAN margin equivalent (Selling) strictly in **₹ Crores** ($₹1\text{ Cr} = 10,000,000$).

### 2. Net Directional Flow Formula
$$\text{Bullish Force} = CE_{\text{Buy Outlay}} + PE_{\text{Sell Outlay}}$$
$$\text{Bearish Force} = PE_{\text{Buy Outlay}} + CE_{\text{Sell Outlay}}$$
$$\mathbf{\text{Candle Net Flow}} = \mathbf{\text{Bullish Force}} - \mathbf{\text{Bearish Force}} \quad (\text{₹ Crores})$$

- **Positive (Green)**: Aggressive Call buying and Put selling dominated aggressive flow $\to$ Upward directional pressure.
- **Negative (Red)**: Aggressive Put buying and Call selling dominated aggressive flow $\to$ Downward directional pressure.

---

## ⚠️ Measurement Limits & Data Caveats

To avoid over-interpreting the live orderflow and capital panels, keep these two market-microstructure limits in mind:

1. **Snapshot-Based Lee-Ready Approximation (Not Tick-by-Tick TBT)**:
   - Zerodha Kite's `MODE_FULL` WebSocket pushes periodic **market snapshots**, not every individual exchange trade execution.
   - Because `volume_traded` between two consecutive snapshots can contain several prints across multiple prices, [`_process_single_tick`](data_fetcher.py#L156) classifies the entire `vol_diff` using the latest snapshot's `last_price` against the *previous snapshot's* top-of-book `best_ask` / `best_bid`.
   - This Lee-Ready approximation works reasonably well on **liquid ATM strikes** with tight 1-tick spreads, and becomes noticeably **noisier on thinner/wider-spread OTM strikes**.

2. **All Aggressive Flow & Sell-Side Margin Assumption (No Participant ID)**:
   - Nothing in the exchange tick feed reveals *who* traded (`Client`, `DII`, `FII`, or `Pro`). The footer flow panels measure **all aggressive market flow** across every participant combined—not isolated institutional desks.
   - Sizing every sell-side (`bid`-hit) option print at full **SPAN + Exposure margin** assumes that every sell print opened a fresh short position, when in practice a sell-side print can equally be an existing long closing out (`Long Unwinding / profit-taking`).
   - The only public breakdown by participant category (`Client`, `DII`, `FII`, `Pro`) is NSE's end-of-day **Participant-Wise Open Interest** report (`fao_participant_oi_DDMMYYYY.csv`), published after market close.

---

## 🔒 Security & Best Practices
- **Never commit `access_token.txt` or `.env` files to GitHub**. The `.gitignore` file is pre-configured to block them.
- Keep your `KITE_API_SECRET` and `KITE_PASSWORD` strictly confidential.
- The terminal runs locally on your machine on `http://localhost:8050`.

---

## ⚠️ Disclaimer
This software is developed for **educational and research purposes only**. Trading in derivative financial instruments carries substantial risk of loss. The authors assume no responsibility or liability for any trading decisions or monetary losses incurred. Always practice prudent risk management and consult a registered financial advisor before executing live trades.

