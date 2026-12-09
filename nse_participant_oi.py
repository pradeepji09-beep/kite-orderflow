"""
NSE Participant-Wise Open Interest (End-of-Day F&O) fetcher, disk cache, and DoD analyzer.

Downloads `fao_participant_oi_DDMMYYYY.csv` from NSE archives, caches daily snapshots
on disk inside `cache_dir/nse_participant_oi/`, computes net Index Futures / Call / Put
positions (`Long - Short`) per category (`Client`, `DII`, `FII`, `Pro`), and calculates
Day-over-Day (DoD) changes across the last N available trading sessions.
"""

from datetime import datetime, timedelta
import io
import os
import re
import threading
import time
import pandas as pd
import requests

PARTICIPANTS_ORDER = ("FII", "Pro", "DII", "Client")
_NSE_ARCHIVE_URL = "https://nsearchives.nseindia.com/content/nsccl/fao_participant_oi_{ddmmyyyy}.csv"
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}

_lock = threading.Lock()
_mem_cache = {}  # cache_dir -> (ts_epoch, last_fetch_epoch, summary_dict)


def _parse_participant_csv(raw_text, date_iso):
    """Parses one NSE participant OI CSV string and verifies banner date + long/short conservation."""
    if not raw_text or "Client Type" not in raw_text:
        return None
    lines = raw_text.splitlines()
    if lines:
        m = re.search(r"as on ([A-Za-z]+ \d{2}, \d{4})", lines[0])
        if m:
            try:
                banner_iso = datetime.strptime(m.group(1), "%b %d, %Y").strftime("%Y-%m-%d")
                if banner_iso != date_iso:
                    print(f"[NSE OI] Skipping {date_iso}: banner date mismatch ({banner_iso})")
                    return None
            except ValueError:
                pass
    try:
        df = pd.read_csv(io.StringIO(raw_text), skiprows=1)
    except Exception:
        return None

    df.columns = [str(c).strip() for c in df.columns]
    req_cols = {
        "Client Type",
        "Future Index Long",
        "Future Index Short",
        "Option Index Call Long",
        "Option Index Call Short",
        "Option Index Put Long",
        "Option Index Put Short",
    }
    if not req_cols.issubset(set(df.columns)):
        return None

    def _to_int(val):
        num = pd.to_numeric(val, errors="coerce")
        return 0 if pd.isna(num) else int(round(float(num)))

    df["Client Type"] = df["Client Type"].astype(str).str.strip()
    participants = {}
    for cat in PARTICIPANTS_ORDER:
        sub = df[df["Client Type"] == cat]
        if sub.empty:
            return None
        row = sub.iloc[0]

        fut_l, fut_s = _to_int(row.get("Future Index Long", 0)), _to_int(row.get("Future Index Short", 0))
        ce_l, ce_s = _to_int(row.get("Option Index Call Long", 0)), _to_int(row.get("Option Index Call Short", 0))
        pe_l, pe_s = _to_int(row.get("Option Index Put Long", 0)), _to_int(row.get("Option Index Put Short", 0))

        participants[cat] = {
            "fut_long": fut_l,
            "fut_short": fut_s,
            "fut_net": fut_l - fut_s,
            "ce_long": ce_l,
            "ce_short": ce_s,
            "ce_net": ce_l - ce_s,
            "pe_long": pe_l,
            "pe_short": pe_s,
            "pe_net": pe_l - pe_s,
        }

    # Verify Long == Short conservation across Client+DII+FII+Pro and the file's TOTAL row for ALL 7 pairs
    tot_sub = df[df["Client Type"] == "TOTAL"]
    if tot_sub.empty:
        return None
    tot_row = tot_sub.iloc[0]
    parts_rows = [df[df["Client Type"] == cat].iloc[0] for cat in PARTICIPANTS_ORDER]
    max_imbalance = 0
    for l_col, s_col in (
        ("Future Index Long", "Future Index Short"),
        ("Future Stock Long", "Future Stock Short"),
        ("Option Index Call Long", "Option Index Call Short"),
        ("Option Index Put Long", "Option Index Put Short"),
        ("Option Stock Call Long", "Option Stock Call Short"),
        ("Option Stock Put Long", "Option Stock Put Short"),
        ("Total Long Contracts", "Total Short Contracts"),
    ):
        if l_col not in df.columns or s_col not in df.columns:
            continue
        sum_l = sum(_to_int(r.get(l_col, 0)) for r in parts_rows)
        sum_s = sum(_to_int(r.get(s_col, 0)) for r in parts_rows)
        tot_l, tot_s = _to_int(tot_row.get(l_col, 0)), _to_int(tot_row.get(s_col, 0))
        if tot_l <= 0 or tot_l != tot_s:
            print(f"[NSE OI] Skipping {date_iso}: TOTAL {l_col} ({tot_l}) != {s_col} ({tot_s})")
            return None
        row_imbalance = max(abs(sum_l - sum_s), abs(sum_l - tot_l), abs(sum_s - tot_s))
        if row_imbalance > 4:
            print(f"[NSE OI] Skipping {date_iso}: sum(groups) != TOTAL on {l_col} (diff={row_imbalance})")
            return None
        max_imbalance = max(max_imbalance, row_imbalance)

    return {"date": date_iso, "balance_max_diff": max_imbalance, "participants": participants}


def _sync_csv_archive(nse_dir, lookback_calendar=24, timeout=6):
    """Fetches missing weekday CSVs from NSE archives and stores them locally."""
    os.makedirs(nse_dir, exist_ok=True)
    today = datetime.now().date()
    sess = requests.Session()
    sess.headers.update(_HEADERS)

    for back in range(0, lookback_calendar):
        d = today - timedelta(days=back)
        if d.weekday() >= 5:
            continue
        ymd = d.strftime("%Y%m%d")
        csv_path = os.path.join(nse_dir, f"fao_participant_oi_{ymd}.csv")
        holiday_path = os.path.join(nse_dir, f"fao_participant_oi_{ymd}.holiday")
        if os.path.exists(csv_path) or (d < today and os.path.exists(holiday_path)):
            continue

        url = _NSE_ARCHIVE_URL.format(ddmmyyyy=d.strftime("%d%m%Y"))
        try:
            resp = sess.get(url, timeout=timeout)
            if resp.status_code == 200 and "Client Type" in resp.text:
                with open(csv_path, "w", encoding="utf-8") as f:
                    f.write(resp.text)
                if os.path.exists(holiday_path):
                    os.remove(holiday_path)
            elif resp.status_code == 404 and d < today:
                with open(holiday_path, "w", encoding="utf-8") as f:
                    f.write("404\n")
        except Exception:
            # Never fail offline or timeout requests; rely on already cached files.
            pass


def _build_summary(nse_dir, days=10):
    """Reads cached CSVs, sorts chronologically, and computes DoD deltas for each trading day."""
    if not os.path.exists(nse_dir):
        return {"latest_date": None, "days": []}

    parsed_days = []
    for fname in sorted(os.listdir(nse_dir)):
        if not (fname.startswith("fao_participant_oi_") and fname.endswith(".csv")):
            continue
        ymd = fname[len("fao_participant_oi_"):-len(".csv")]
        if len(ymd) != 8 or not ymd.isdigit():
            continue
        date_iso = f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]}"
        fpath = os.path.join(nse_dir, fname)
        try:
            with open(fpath, "r", encoding="utf-8-sig") as f:
                parsed = _parse_participant_csv(f.read(), date_iso)
            if parsed:
                parsed_days.append(parsed)
        except Exception:
            continue

    parsed_days.sort(key=lambda x: x["date"])
    # Drop carried/non-trading duplicate files whose positions are completely identical to prior day
    unique_days = []
    for entry in parsed_days:
        if unique_days and entry["participants"] == unique_days[-1]["participants"]:
            continue
        unique_days.append(entry)
    parsed_days = unique_days

    if len(parsed_days) < 2:
        return {"latest_date": parsed_days[-1]["date"] if parsed_days else None, "days": []}

    dod_days = []
    for idx in range(1, len(parsed_days)):
        curr = parsed_days[idx]
        prev = parsed_days[idx - 1]
        entry_parts = {}
        max_fut = 1
        max_opt = 1

        for cat in PARTICIPANTS_ORDER:
            c = curr["participants"][cat]
            p = prev["participants"][cat]
            fut_dod = c["fut_net"] - p["fut_net"]
            ce_dod = c["ce_net"] - p["ce_net"]
            pe_dod = c["pe_net"] - p["pe_net"]
            max_fut = max(max_fut, abs(fut_dod))
            max_opt = max(max_opt, abs(ce_dod), abs(pe_dod))
            entry_parts[cat] = {
                **c,
                "fut_dod": fut_dod,
                "ce_dod": ce_dod,
                "pe_dod": pe_dod,
            }

        dod_days.append({
            "date": curr["date"],
            "prev_date": prev["date"],
            "max_fut_abs": max_fut,
            "max_opt_abs": max_opt,
            "fii_pro_fut_dod": entry_parts["FII"]["fut_dod"] + entry_parts["Pro"]["fut_dod"],
            "fii_pro_ce_dod": entry_parts["FII"]["ce_dod"] + entry_parts["Pro"]["ce_dod"],
            "fii_pro_pe_dod": entry_parts["FII"]["pe_dod"] + entry_parts["Pro"]["pe_dod"],
            "participants": entry_parts,
        })

    recent_days = dod_days[-days:] if days and len(dod_days) > days else dod_days
    return {
        "latest_date": recent_days[-1]["date"] if recent_days else None,
        "days": recent_days,
    }


def get_participant_oi_summary(cache_dir, days=10, force_refresh=False):
    """Returns cached (or freshly synced) last `days` of NSE Participant OI DoD data."""
    nse_dir = os.path.join(cache_dir, "nse_participant_oi")
    now_epoch = time.time()
    lookback = max(24, int(days * 2.2) + 4)

    cached = _mem_cache.get(cache_dir)
    if cached and not force_refresh:
        _, last_sync_epoch, summary = cached
        if now_epoch - last_sync_epoch < 900.0 and summary.get("days"):
            return summary

    with _lock:
        cached = _mem_cache.get(cache_dir)
        if cached and not force_refresh:
            _, last_sync_epoch, summary = cached
            if now_epoch - last_sync_epoch < 900.0 and summary.get("days"):
                return summary

        _sync_csv_archive(nse_dir, lookback_calendar=lookback)
        summary = _build_summary(nse_dir, days=days)
        _mem_cache[cache_dir] = (time.time(), time.time(), summary)
        return summary
