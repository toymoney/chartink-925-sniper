import argparse
import csv
import gzip
import io
import json
import os
import re
import subprocess
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote as url_quote

import requests

# ==============================================================================
# CONFIGURATION — S2 INSTITUTIONAL FOOTPRINT UC SCANNER (v1.0 — 3 UNIVERSAL RULES)
# Runs independently alongside S1 (separate state, CSVs, workflow & concurrency).
# ==============================================================================
IST = timezone(timedelta(hours=5, minutes=30))

UPSTOX_NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
UPSTOX_QUOTE_URL = "https://api.upstox.com/v2/market-quote/quotes"
UPSTOX_HIST_V3_URL = "https://api.upstox.com/v3/historical-candle/{ikey}/days/1/{to_date}/{from_date}"
UPSTOX_HIST_V2_URL = "https://api.upstox.com/v2/historical-candle/{ikey}/day/{to_date}/{from_date}"
UPSTOX_INTRADAY_1M_V3 = "https://api.upstox.com/v3/historical-candle/intraday/{ikey}/minutes/1"
UPSTOX_INTRADAY_1M_V2 = "https://api.upstox.com/v2/historical-candle/intraday/{ikey}/1minute"

NIFTY100_CSV_URLS = [
    "https://www.niftyindices.com/IndexConstituent/ind_nifty100list.csv",
    "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv",
]

# Completely isolated S2 state & record files (zero collision with S1)
STATE_FILE = "s2_watchlist.json"
RECORDS_DIR = "records"
ALERTS_LOG_CSV = os.path.join(RECORDS_DIR, "s2_alerts_log.csv")
AUDIT_LOG_CSV = os.path.join(RECORDS_DIR, "s2_audit.csv")
UNIVERSE_LOG_CSV = os.path.join(RECORDS_DIR, "s2_universe.csv")

# Upstox Batching (300 keys/req -> ~7 calls/min = ~210 calls/30m, safely coexists with S1 under 2,000/30m cap)
UPSTOX_BATCH_SIZE = 300
UPSTOX_BATCH_DELAY_SEC = 0.15

# Universe Filter: Midcap & Smallcap ONLY (Price > ₹50, No ETF, No Large Cap, NO ₹5 Cr cap!)
MIN_PRICE = 50.0
ETF_SYMBOL_PATTERNS = (
    "BEES", "IETF", "ETF", "GOLD", "SILVER", "LIQUID", "NIFTY", "SENSEX",
    "GILT", "BOND", "SDL", "CPSE", "BHARAT22", "MAFANG", "MON100", "NEXT50",
    "MID150", "SMALL250", "ITBEES", "BANKBEES", "PSUBNK", "PHARMABEES",
    "MOM100", "LOWVOL", "ALPHA", "NV20", "CONSUMBEES", "INFRABEES", "REIT", "INVIT", "MONQ50", "MASPTOP50", "Q50", "TOP50", "HNGSNGBEES",
)
ETF_NAME_KEYWORDS = (
    "ETF", "EXCHANGE TRADED", "MUTUAL FUND", "INDEX FUND", "LIQUID",
    "SOVEREIGN GOLD", "GOLD FUND", "SILVER FUND", "REIT", "INVIT",
    "TREASURY", "BHARAT BOND", "NIFTY ", "SENSEX ", "NASDAQ", "S&P 500",
)

NIFTY_100_FALLBACK = {
    "ABB", "ADANIENSOL", "ADANIENT", "ADANIGREEN", "ADANIPORTS", "ADANIPOWER",
    "AMBUJACEM", "APOLLOHOSP", "ASIANPAINT", "ATGL", "AXISBANK", "BAJAJ-AUTO",
    "BAJAJFINSV", "BAJAJHFL", "BAJAJHLDNG", "BAJFINANCE", "BANKBARODA", "BEL",
    "BERGEPAINT", "BHARTIARTL", "BHEL", "BOSCHLTD", "BPCL", "BRITANNIA",
    "BSE", "CANBK", "CGPOWER", "CHOLAFIN", "CIPLA", "COALINDIA", "COFORGE",
    "COLPAL", "CUMMINSIND", "DABUR", "DIVISLAB", "DLF", "DMART", "DRREDDY",
    "EICHERMOT", "ETERNAL", "GAIL", "GMRAIRPORT", "GODREJCP", "GRASIM", "HAL",
    "HAVELLS", "HCLTECH", "HDFCAMC", "HDFCBANK", "HDFCLIFE", "HEROMOTOCO",
    "HINDALCO", "HINDUNILVR", "HINDZINC", "HYUNDAI", "ICICIBANK", "ICICIGI",
    "ICICIPRULI", "IDFCFIRSTB", "INDHOTEL", "INDIGO", "INDUSINDBK", "INFY",
    "IOC", "IRCTC", "IRFC", "ITC", "JINDALSTEL", "JIOFIN", "JSWENERGY",
    "JSWSTEEL", "KOTAKBANK", "LICI", "LODHA", "LT", "LTIM", "LUPIN", "M&M",
    "MANKIND", "MARICO", "MARUTI", "MAXHEALTH", "MAZDOCK", "MOTHERSON",
    "MUTHOOTFIN", "NAUKRI", "NESTLEIND", "NHPC", "NTPC", "ONGC", "PERSISTENT",
    "PFC", "PIDILITIND", "PNB", "POLYCAB", "POWERGRID", "RECLTD", "RELIANCE",
    "RVNL", "SBICARD", "SBILIFE", "SBIN", "SHREECEM", "SHRIRAMFIN", "SIEMENS",
    "SOLARINDS", "SUNPHARMA", "SWIGGY", "TATACONSUM", "TATAMOTORS", "TATAPOWER",
    "TATASTEEL", "TCS", "TECHM", "TITAN", "TMPV", "TORNTPHARM", "TORNTPOWER",
    "TRENT", "TVSMOTOR", "ULTRACEMCO", "UNIONBANK", "UNITDSPR", "VBL", "VEDL",
    "WIPRO", "ZOMATO", "ZYDUSLIFE",
}

# ==============================================================================
# S2 — 3 UNIVERSAL INSTITUTIONAL RULES (9:16 AM – 1:30 PM IST)
# ==============================================================================
SCAN_START_HOUR = 9
SCAN_START_MINUTE = 17
SCAN_START_SECOND = 5            # Starts right after 09:16 1-min bar closes (staggered vs S1)
SCAN_END_HOUR = 13
SCAN_END_MINUTE = 30
SCAN_END_SECOND = 0
HARD_CUTOFF_HOUR = 13
HARD_CUTOFF_MINUTE = 32          # Never fire stale afternoon alerts if cron arrives late!
SCAN_POLL_INTERVAL_SEC = 60      # Full NSE mid/small-cap scan every 60 seconds

# Rule 1: Abnormal Institutional Volume Surge (no ₹5 Cr daily turnover ceiling!)
MIN_VOL_SURGE_RATIO = 3.0        # Today's cumulative volume >= 3.0x 20-day full-day avg
REQUIRE_1M_C2_GT_C1_VOL = True   # NEW v1.1: 1-min Candle 2 Vol (09:16) > Candle 1 Vol (09:15) [any color]

# Rule 2: Real Money + Clean Price Control
MIN_LIVE_TURNOVER_CR = 5.0       # >= ₹5.0 Cr live traded value (kills ₹60L retail pops)
MIN_GAIN_PCT = 5.0               # Strong institutional ignition (+5% to +12%)
MAX_GAIN_PCT = 12.0              # Still enough room before 20% UC lock
MAX_OPEN_GAP_PCT = 6.0           # Skip huge overnight gaps
MIN_CLV = 0.85                   # Pinned in top 15% of day's range
MIN_LTP_VS_ATP_PCT = 0.01        # Strictly LTP > ATP (buyers in control above VWAP)
MIN_ROOM_TO_UC_PCT = 6.0         # At least 6% room left to Upper Circuit (skips 5% bands)
MAX_5D_RETURN_PCT = 15.0         # Skip already-exhausted 5-day parabolic runs

# Rule 3: Dominant Order Book + Strictly 1 Alert Per Day
MIN_BID_ASK_RATIO = 2.0          # Total Buy Qty >= 2.0x Total Sell Qty
MIN_BID_DEPTH_VS_20D = 0.25      # Live Bid Qty >= 25% of 20D avg daily shares
MAX_ALERTS_PER_DAY = 1           # Strictly 1 [S2] buy alert per day

# Post-Alert Live Tracking
TARGET_MILESTONE_PCT = 5.0
STOP_INVALIDATION_PCT = -2.5
TRACK_POLL_INTERVAL_SEC = 120
LIVE_TRACK_END_HOUR = 14
LIVE_TRACK_END_MINUTE = 40       # Clean exit under 355m timeout

S2_ALERTS_HEADERS = [
    "date", "time_ist", "strategy", "symbol", "prev_close", "day_open",
    "open_gap_pct", "alert_price", "day_high_at_alert", "gain_pct",
    "vol_surge_x", "live_turnover_cr", "avg20d_cr", "clv", "atp",
    "ltp_vs_atp_pct", "total_buy_qty", "total_sell_qty", "bid_ask_ratio",
    "bid_depth_vs_20d", "uc_limit", "room_to_uc_pct", "ret_5d_pct",
    "c1_c2_1m", "c2_to_c1_1m_x", "s2_rank_score", "eod_high", "eod_close", "max_gain_from_alert_pct",
    "close_pnl_from_alert_pct", "status",
]

S2_AUDIT_HEADERS = [
    "date", "symbol", "prev_close", "captured_price", "gain_at_capture_pct",
    "vol_surge_x", "live_turnover_cr", "avg20d_cr", "bid_ask_ratio",
    "bid_depth_vs_20d", "room_to_uc_pct", "s2_rank_score",
    "day_high", "day_close", "gain_from_capture_to_high_pct",
    "gain_from_capture_to_close_pct", "alerted",
]

S2_UNIVERSE_HEADERS = [
    "date", "captured_time_ist", "symbol", "prev_close", "day_open",
    "open_gap_pct", "ltp", "day_high", "gain_pct", "vol_surge_x",
    "live_turnover_cr", "avg20d_cr", "clv", "atp", "ltp_vs_atp_pct",
    "total_buy_qty", "total_sell_qty", "bid_ask_ratio", "bid_depth_vs_20d",
    "uc_limit", "room_to_uc_pct", "ret_5d_pct", "c1_c2_1m", "c2_to_c1_1m_x", "s2_rank_score", "block_reason",
]


# ==============================================================================
# UTILITIES
# ==============================================================================
def now_ist() -> datetime:
    return datetime.now(IST)


def ensure_records_dir():
    os.makedirs(RECORDS_DIR, exist_ok=True)


def append_csv_rows(filepath: str, headers: list[str], rows: list[dict]):
    if not rows:
        return
    ensure_records_dir()
    file_exists = os.path.exists(filepath) and os.path.getsize(filepath) > 0
    if file_exists:
        try:
            with open(filepath, "r", newline="", encoding="utf-8") as rf:
                reader = csv.DictReader(rf)
                if (reader.fieldnames or []) != headers:
                    existing_rows = list(reader)
                    with open(filepath, "w", newline="", encoding="utf-8") as wf:
                        writer = csv.DictWriter(wf, fieldnames=headers, extrasaction="ignore")
                        writer.writeheader()
                        for r in existing_rows:
                            writer.writerow(r)
        except Exception as e:
            print(f"[S2] CSV migration warning ({filepath}): {e}", flush=True)

    file_exists = os.path.exists(filepath) and os.path.getsize(filepath) > 0
    with open(filepath, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        if not file_exists:
            writer.writeheader()
        for row in rows:
            writer.writerow(row)


def git_sync_records(msg: str):
    """Commits S2-only files safely without touching S1 state/CSVs."""
    if os.getenv("GITHUB_ACTIONS", "").lower() != "true":
        return
    try:
        subprocess.run(["git", "config", "user.name", "github-actions[bot]"], check=False)
        subprocess.run(["git", "config", "user.email", "github-actions[bot]@users.noreply.github.com"], check=False)
        s2_files = [STATE_FILE, ALERTS_LOG_CSV, AUDIT_LOG_CSV, UNIVERSE_LOG_CSV]
        existing_files = [p for p in s2_files if os.path.exists(p)]
        if not existing_files:
            return
        subprocess.run(["git", "add"] + existing_files, check=False)
        diff = subprocess.run(["git", "diff", "--staged", "--quiet"])
        if diff.returncode == 0:
            return
        subprocess.run(["git", "commit", "-m", msg], check=False)
        for attempt in range(1, 5):
            push_res = subprocess.run(["git", "push"], capture_output=True, text=True)
            if push_res.returncode == 0:
                return
            print(f"[S2] Git push attempt {attempt} retrying after pull --rebase...", flush=True)
            subprocess.run(["git", "pull", "--rebase", "--autostash"], check=False)
            time.sleep(2 * attempt)
    except Exception as e:
        print(f"[S2] Git sync skipped: {e}", flush=True)


def send_telegram(message: str):
    print("\n" + message + "\n", flush=True)
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("[S2] Note: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set.", flush=True)
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        r = requests.post(
            url,
            json={"chat_id": chat_id, "text": message, "parse_mode": "Markdown"},
            timeout=15,
        )
        if r.status_code == 400 and "parse entities" in r.text:
            r = requests.post(url, json={"chat_id": chat_id, "text": message}, timeout=15)
        if r.status_code != 200:
            print(f"[S2] Telegram API error {r.status_code}: {r.text}", flush=True)
        else:
            res = r.json().get("result", {})
            print(f"[S2] Telegram delivered OK -> msg_id={res.get('message_id')}", flush=True)
    except Exception as e:
        print(f"[S2] Telegram error: {e}", flush=True)


def load_today_state() -> dict | None:
    if not os.path.exists(STATE_FILE):
        return None
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            state = json.load(f)
        if state.get("date") == now_ist().strftime("%Y-%m-%d"):
            return state
    except Exception:
        pass
    return None


def save_state(state: dict):
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


def wait_until_time(hour: int, minute: int, second: int, reason: str):
    now = now_ist()
    target = now.replace(hour=hour, minute=minute, second=second, microsecond=0)
    if now < target:
        wait_secs = (target - now).total_seconds()
        print(
            f"[S2 {now.strftime('%H:%M:%S')}] Runner warm & ready. "
            f"Waiting {int(wait_secs)}s until {target.strftime('%H:%M:%S IST')} ({reason})...",
            flush=True,
        )
        while True:
            rem = (target - now_ist()).total_seconds()
            if rem <= 0:
                break
            time.sleep(min(15, rem))
        print(f"[S2 {now_ist().strftime('%H:%M:%S')}] Reached {target.strftime('%H:%M:%S IST')}! Starting {reason}.", flush=True)


# ==============================================================================
# UNIVERSE BUILDER (MID & SMALL CAP ONLY, > ₹50, NO ETF, NO LARGE CAP)
# ==============================================================================
def fetch_nifty100_largecaps() -> set[str]:
    largecaps = set(NIFTY_100_FALLBACK)
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
        "Accept": "text/csv,text/plain,*/*",
    }
    for url in NIFTY100_CSV_URLS:
        try:
            r = requests.get(url, headers=headers, timeout=12)
            if r.status_code == 200 and "Symbol" in r.text:
                reader = csv.DictReader(io.StringIO(r.text))
                added = 0
                for row in reader:
                    sym = str(row.get("Symbol") or row.get("SYMBOL") or "").strip().upper()
                    if sym:
                        largecaps.add(sym)
                        added += 1
                if added >= 80:
                    print(f"[S2] Loaded live Nifty 100 exclusion list ({added} symbols).", flush=True)
                    break
        except Exception:
            continue
    return largecaps


def is_etf_or_non_equity(sym: str, name: str) -> bool:
    s = sym.upper().strip()
    n = name.upper().strip()
    if not s or not re.fullmatch(r"[A-Z0-9&-]{2,20}", s):
        return True
    if any(p in s for p in ETF_SYMBOL_PATTERNS):
        return True
    if any(k in n for k in ETF_NAME_KEYWORDS):
        return True
    return False


def load_mid_smallcap_universe() -> dict[str, dict]:
    largecaps = fetch_nifty100_largecaps()
    r = requests.get(UPSTOX_NSE_INSTRUMENTS_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
    r.raise_for_status()
    raw_bytes = gzip.decompress(r.content) if r.content[:2] == b"\x1f\x8b" else r.content
    items = json.loads(raw_bytes.decode("utf-8"))

    universe: dict[str, dict] = {}
    excluded_etf = 0
    excluded_lc = 0

    for item in items:
        if item.get("segment") != "NSE_EQ":
            continue
        if str(item.get("instrument_type", "")).upper().strip() != "EQ":
            continue
        sym = str(item.get("trading_symbol", "")).strip().upper()
        name = str(item.get("name", "")).strip()
        ikey = str(item.get("instrument_key", "")).strip()
        if not sym or not ikey.startswith("NSE_EQ|"):
            continue
        if is_etf_or_non_equity(sym, name):
            excluded_etf += 1
            continue
        if sym in largecaps:
            excluded_lc += 1
            continue

        universe[sym] = {
            "symbol": sym,
            "instrument_key": ikey,
            "isin": ikey.split("|", 1)[1].strip(),
            "name": name,
        }

    print(
        f"[S2] NSE Mid/Small-Cap universe loaded: {len(universe)} EQ stocks "
        f"(excluded {excluded_lc} Large Caps, {excluded_etf} ETFs/Funds).",
        flush=True,
    )
    return universe


# ==============================================================================
# UPSTOX DIRECT DATA APIS
# ==============================================================================
def upstox_headers() -> dict[str, str]:
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Missing UPSTOX_ACCESS_TOKEN secret.")
    return {"Accept": "application/json", "Authorization": f"Bearer {token}"}


def fetch_upstox_quotes_batch(instrument_keys: list[str]) -> dict[str, dict]:
    if not instrument_keys:
        return {}
    headers = upstox_headers()
    result: dict[str, dict] = {}
    unique_keys = list(dict.fromkeys(instrument_keys))

    for i in range(0, len(unique_keys), UPSTOX_BATCH_SIZE):
        chunk = unique_keys[i : i + UPSTOX_BATCH_SIZE]
        for attempt in range(3):
            try:
                resp = requests.get(
                    UPSTOX_QUOTE_URL,
                    headers=headers,
                    params={"instrument_key": ",".join(chunk)},
                    timeout=18,
                )
                if resp.status_code == 429:
                    wait_s = 2.5 * (attempt + 1)
                    print(f"[S2] Upstox 429 throttle (batch {i//UPSTOX_BATCH_SIZE + 1}) — backing off {wait_s}s...", flush=True)
                    time.sleep(wait_s)
                    continue
                if resp.status_code == 401:
                    raise RuntimeError("[S2] Upstox HTTP 401 Unauthorized — refresh UPSTOX_ACCESS_TOKEN!")
                if resp.status_code != 200:
                    print(f"[S2] Upstox Quote HTTP {resp.status_code}: {resp.text[:160]}", flush=True)
                    break

                raw = resp.json().get("data", {}) or {}
                for _, q in raw.items():
                    sym = str(q.get("symbol", "")).strip().upper()
                    if not sym:
                        continue
                    ltp = float(q.get("last_price") or 0.0)
                    ohlc = q.get("ohlc") or {}
                    q_open = float(ohlc.get("open") or 0.0)
                    q_high = float(ohlc.get("high") or 0.0)
                    q_low = float(ohlc.get("low") or 0.0)
                    ohlc_close = float(ohlc.get("close") or 0.0)
                    net_chg = q.get("net_change")
                    if ltp > 0 and net_chg is not None:
                        prev_c = round(ltp - float(net_chg), 2)
                    elif ohlc_close > 0:
                        prev_c = round(ohlc_close, 2)
                    else:
                        prev_c = 0.0

                    result[sym] = {
                        "symbol": sym,
                        "instrument_key": str(q.get("instrument_token") or ""),
                        "price": ltp,
                        "prev_close": prev_c,
                        "open": q_open,
                        "high": max(q_high, ltp) if q_high > 0 else ltp,
                        "low": min(q_low, ltp) if (q_low > 0 and ltp > 0) else ltp,
                        "volume": int(q.get("volume") or 0),
                        "atp": float(q.get("average_price") or 0.0),
                        "buy_qty": int(q.get("total_buy_quantity") or 0),
                        "sell_qty": int(q.get("total_sell_quantity") or 0),
                        "uc_limit": float(q.get("upper_circuit_limit") or 0.0),
                    }
                break
            except RuntimeError:
                raise
            except Exception as e:
                print(f"[S2] Upstox batch warning: {e}", flush=True)
                time.sleep(1.0)
        time.sleep(UPSTOX_BATCH_DELAY_SEC)

    return result


def fetch_upstox_daily_history(instrument_key: str, today_str: str) -> list[list]:
    """Fetches last ~60 days of daily bars from Upstox V3 (v2 fallback) to compute 20D avg vol & 5D return."""
    headers = upstox_headers()
    to_dt = datetime.strptime(today_str, "%Y-%m-%d")
    from_str = (to_dt - timedelta(days=75)).strftime("%Y-%m-%d")
    encoded_key = url_quote(instrument_key, safe="")

    urls = [
        UPSTOX_HIST_V3_URL.format(ikey=encoded_key, to_date=today_str, from_date=from_str),
        UPSTOX_HIST_V2_URL.format(ikey=encoded_key, to_date=today_str, from_date=from_str),
    ]
    for url in urls:
        try:
            r = requests.get(url, headers=headers, timeout=12)
            if r.status_code == 429:
                time.sleep(1.5)
                r = requests.get(url, headers=headers, timeout=12)
            if r.status_code == 200:
                candles = (r.json().get("data") or {}).get("candles") or []
                if candles:
                    candles.sort(key=lambda c: str(c[0]))
                    return [c for c in candles if str(c[0])[:10] != today_str]
        except Exception:
            continue
    return []


def compute_history_stats(hist_candles: list[list], prev_close: float) -> dict | None:
    if len(hist_candles) < 20 or prev_close <= 0:
        return None
    last_20 = hist_candles[-20:]
    avg_vol_20d = sum(float(c[5]) for c in last_20) / 20.0
    if avg_vol_20d <= 0:
        return None
    avg20d_cr = round((avg_vol_20d * prev_close) / 1e7, 2)
    close_5d_ago = float(hist_candles[-6][4]) if len(hist_candles) >= 6 else float(hist_candles[0][4])
    ret_5d_pct = round(((prev_close - close_5d_ago) / close_5d_ago) * 100.0, 2) if close_5d_ago > 0 else 0.0
    return {
        "avg_vol_20d": avg_vol_20d,
        "avg20d_cr": avg20d_cr,
        "ret_5d_pct": ret_5d_pct,
    }




def fetch_upstox_intraday_1m(instrument_key: str, today_str: str) -> list[list]:
    """Fetches today's 1-minute bars via Upstox V3 Intraday Candle API (v2 fallback)."""
    headers = upstox_headers()
    ek = url_quote(instrument_key, safe="")
    for url in [UPSTOX_INTRADAY_1M_V3.format(ikey=ek), UPSTOX_INTRADAY_1M_V2.format(ikey=ek)]:
        try:
            r = requests.get(url, headers=headers, timeout=12)
            if r.status_code == 429:
                time.sleep(1.5)
                r = requests.get(url, headers=headers, timeout=12)
            if r.status_code == 200:
                candles = (r.json().get("data") or {}).get("candles") or []
                bars = [c for c in candles if str(c[0])[:10] == today_str]
                if bars:
                    bars.sort(key=lambda c: str(c[0]))
                    return bars
        except Exception:
            continue
    return []


def check_1m_c2_gt_c1_vol(bars_1m: list[list]) -> dict:
    """NEW v1.1 FILTER: 2nd 1-min candle volume (09:16) > 1st 1-min candle volume (09:15), any color."""
    if len(bars_1m) < 2:
        return {"ready": False, "passed": False, "c1_c2_1m": "NA", "c2_to_c1_1m_x": 0.0}
    c1, c2 = bars_1m[0], bars_1m[1]
    v1, v2 = float(c1[5]), float(c2[5])
    col1 = "G" if float(c1[4]) >= float(c1[1]) else "R"
    col2 = "G" if float(c2[4]) >= float(c2[1]) else "R"
    ratio = round(v2 / v1, 2) if v1 > 0 else 0.0
    return {"ready": True, "passed": (v1 > 0 and v2 > v1), "c1_c2_1m": f"{col1}->{col2}", "c2_to_c1_1m_x": ratio}


# ==============================================================================
# S2 — 3 UNIVERSAL RULES + 1M VOL FILTER EVALUATION ENGINE
# ==============================================================================
def evaluate_s2_snapshot(
    universe: dict[str, dict],
    quotes: dict[str, dict],
    now: datetime,
    hist_cache: dict[str, dict | None],
    vol1m_cache: dict[str, dict] | None = None,
) -> tuple[list[dict], list[dict]]:
    if vol1m_cache is None:
        vol1m_cache = {}
    """
    S2 3-Rule Institutional Footprint Engine (NO ₹5 Cr turnover cap):
      Stage 1 (In-memory live quote screen across all ~2,100 Mid/Small-Cap stocks):
        - Price > ₹50, Open Gap <= 6%, Gain +5% to +12%
        - Live Traded Value >= ₹5.0 Cr
        - LTP > Open, LTP > ATP (strictly above VWAP), CLV >= 0.85
        - Bid/Ask >= 2.0x, Room to UC >= 6.0%
      Stage 2 (Cached Upstox V3 20D history check for Stage 1 finalists only):
        - Vol Surge >= 3.0x 20-day full-day average volume
        - Bid Depth >= 0.25x 20-day average daily shares
        - 5D Prior Return <= 15.0%
    """
    today_str = now.strftime("%Y-%m-%d")
    stage1 = []

    for sym, q in quotes.items():
        if sym not in universe:
            continue
        ltp = q["price"]
        prev_c = q["prev_close"]
        op = q["open"]
        hi = q["high"]
        lo = q["low"]
        vol = q["volume"]
        atp = q["atp"]
        buy_q = q["buy_qty"]
        sell_q = q["sell_qty"]
        uc = q["uc_limit"]

        if ltp <= MIN_PRICE or prev_c <= MIN_PRICE or op <= 0 or vol <= 0 or atp <= 0 or uc <= 0:
            continue

        open_gap_pct = round(((op - prev_c) / prev_c) * 100.0, 2)
        gain_pct = round(((ltp - prev_c) / prev_c) * 100.0, 2)
        ltp_vs_atp_pct = round(((ltp - atp) / atp) * 100.0, 2)
        clv = round((ltp - lo) / (hi - lo), 2) if hi > lo else 1.0
        bid_ask_ratio = round(buy_q / sell_q, 2) if sell_q > 0 else (99.0 if buy_q > 0 else 0.0)
        room_to_uc_pct = round(((uc - ltp) / ltp) * 100.0, 2)
        live_turnover_cr = round((atp * vol) / 1e7, 2)

        # Rule 2 & Rule 3 live quote gates
        if open_gap_pct > MAX_OPEN_GAP_PCT:
            continue
        if not (MIN_GAIN_PCT <= gain_pct <= MAX_GAIN_PCT):
            continue
        if live_turnover_cr < MIN_LIVE_TURNOVER_CR:
            continue
        if ltp <= op or ltp_vs_atp_pct < MIN_LTP_VS_ATP_PCT:
            continue
        if clv < MIN_CLV:
            continue
        if bid_ask_ratio < MIN_BID_ASK_RATIO:
            continue
        if room_to_uc_pct < MIN_ROOM_TO_UC_PCT:
            continue

        stage1.append({
            "symbol": sym,
            "instrument_key": universe[sym]["instrument_key"],
            "isin": universe[sym]["isin"],
            "prev_close": prev_c,
            "day_open": op,
            "open_gap_pct": open_gap_pct,
            "ltp": round(ltp, 2),
            "day_high": round(hi, 2),
            "gain_pct": gain_pct,
            "day_vol": vol,
            "live_turnover_cr": live_turnover_cr,
            "clv": clv,
            "atp": round(atp, 2),
            "ltp_vs_atp_pct": ltp_vs_atp_pct,
            "total_buy_qty": buy_q,
            "total_sell_qty": sell_q,
            "bid_ask_ratio": bid_ask_ratio,
            "uc_limit": round(uc, 2),
            "room_to_uc_pct": room_to_uc_pct,
        })

    stage1.sort(key=lambda x: (min(x["bid_ask_ratio"], 10.0) * x["live_turnover_cr"]), reverse=True)
    finalists = stage1[:25]

    qualified = []
    evaluated = []

    for cand in finalists:
        sym = cand["symbol"]
        ikey = cand["instrument_key"]

        if sym not in hist_cache:
            hc = fetch_upstox_daily_history(ikey, today_str)
            hist_cache[sym] = compute_history_stats(hc, cand["prev_close"])
            time.sleep(0.05)

        hmeta = hist_cache.get(sym)
        if not hmeta:
            continue

        avg_vol_20d = hmeta["avg_vol_20d"]
        avg20d_cr = hmeta["avg20d_cr"]
        ret_5d_pct = hmeta["ret_5d_pct"]

        vol_surge_x = round(cand["day_vol"] / avg_vol_20d, 2)
        bid_depth_vs_20d = round(cand["total_buy_qty"] / avg_vol_20d, 2)

        # Clean transparent ranking score: Institutional Order Book × Volume Surge
        s2_rank_score = round(min(cand["bid_ask_ratio"], 8.0) * min(vol_surge_x, 15.0), 1)

        reasons = []
        if vol_surge_x < MIN_VOL_SURGE_RATIO:
            reasons.append(f"vol={vol_surge_x}x<{MIN_VOL_SURGE_RATIO}x")
        if bid_depth_vs_20d < MIN_BID_DEPTH_VS_20D:
            reasons.append(f"depth={bid_depth_vs_20d}<{MIN_BID_DEPTH_VS_20D}")
        if ret_5d_pct > MAX_5D_RETURN_PCT:
            reasons.append(f"ret5d={ret_5d_pct}%>{MAX_5D_RETURN_PCT}%")

        v1m = vol1m_cache.get(sym)
        if REQUIRE_1M_C2_GT_C1_VOL and not reasons:
            if not v1m or not v1m.get("ready"):
                v1m = check_1m_c2_gt_c1_vol(fetch_upstox_intraday_1m(ikey, today_str))
                if v1m["ready"]:
                    vol1m_cache[sym] = v1m
                time.sleep(0.04)
            if not v1m.get("passed"):
                reasons.append(f"1m_c2_vol={v1m.get('c2_to_c1_1m_x', 0)}x<=1.0x")
        if not v1m:
            v1m = {"c1_c2_1m": "NA", "c2_to_c1_1m_x": 0.0}

        enriched = {
            **cand,
            "avg_vol_20d": int(avg_vol_20d),
            "avg20d_cr": avg20d_cr,
            "vol_surge_x": vol_surge_x,
            "bid_depth_vs_20d": bid_depth_vs_20d,
            "ret_5d_pct": ret_5d_pct,
            "c1_c2_1m": v1m["c1_c2_1m"],
            "c2_to_c1_1m_x": v1m["c2_to_c1_1m_x"],
            "s2_rank_score": s2_rank_score,
            "block_reason": "; ".join(reasons),
        }
        evaluated.append(enriched)
        if not reasons:
            qualified.append(enriched)

    qualified.sort(key=lambda x: (x["s2_rank_score"], x["live_turnover_cr"]), reverse=True)
    evaluated.sort(key=lambda x: (x["s2_rank_score"], x["live_turnover_cr"]), reverse=True)
    return qualified, evaluated


# ==============================================================================
# LIVE SESSION, ALERTING & TRACKING
# ==============================================================================
def _build_universe_rows(rows: list[dict], now: datetime) -> list[dict]:
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")
    return [
        {
            "date": today_str,
            "captured_time_ist": time_str,
            "symbol": r["symbol"],
            "prev_close": r["prev_close"],
            "day_open": r["day_open"],
            "open_gap_pct": r["open_gap_pct"],
            "ltp": r["ltp"],
            "day_high": r["day_high"],
            "gain_pct": r["gain_pct"],
            "vol_surge_x": r["vol_surge_x"],
            "live_turnover_cr": r["live_turnover_cr"],
            "avg20d_cr": r["avg20d_cr"],
            "clv": r["clv"],
            "atp": r["atp"],
            "ltp_vs_atp_pct": r["ltp_vs_atp_pct"],
            "total_buy_qty": r["total_buy_qty"],
            "total_sell_qty": r["total_sell_qty"],
            "bid_ask_ratio": r["bid_ask_ratio"],
            "bid_depth_vs_20d": r["bid_depth_vs_20d"],
            "uc_limit": r["uc_limit"],
            "room_to_uc_pct": r["room_to_uc_pct"],
            "ret_5d_pct": r["ret_5d_pct"],
            "c1_c2_1m": r.get("c1_c2_1m", "NA"),
            "c2_to_c1_1m_x": r.get("c2_to_c1_1m_x", 0.0),
            "s2_rank_score": r["s2_rank_score"],
            "block_reason": r.get("block_reason", ""),
        }
        for r in rows
    ]


def _fire_s2_alert(pick: dict, now: datetime) -> dict:
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")
    apx = pick["ltp"]
    t5 = round(apx * (1 + TARGET_MILESTONE_PCT / 100.0), 2)
    sl = round(apx * (1 + STOP_INVALIDATION_PCT / 100.0), 2)

    msg = (
        f"🚀 *[S2] INSTITUTIONAL UC PICK ({now.strftime('%I:%M:%S %p IST')})*\n"
        f"*{pick['symbol']}* — Live *₹{apx}* (*+{pick['gain_pct']}%*) | S2 Score: *{pick['s2_rank_score']}*\n"
        f"• 1m Vol Filter: *{pick.get('c1_c2_1m', 'NA')} ({pick.get('c2_to_c1_1m_x', 0)}x)* | Vol Surge: *{pick['vol_surge_x']}x* 20D avg\n"
        f"• Live Money: *₹{pick['live_turnover_cr']} Cr* (Avg ₹{pick['avg20d_cr']} Cr/day)\n"
        f"• ATP: ₹{pick['atp']} ({pick['ltp_vs_atp_pct']:+.2f}%) | Bid/Ask: *{pick['bid_ask_ratio']}x* (Depth: {pick['bid_depth_vs_20d']}x 20D)\n"
        f"• UC Limit: ₹{pick['uc_limit']} (Room: *{pick['room_to_uc_pct']}%*) | CLV: {pick['clv']} | 5D Base: {pick['ret_5d_pct']:+.1f}%\n"
        f"• +5% Target: *₹{t5}* | -2.5% Stop: *₹{sl}*"
    )
    send_telegram(msg)

    append_csv_rows(ALERTS_LOG_CSV, S2_ALERTS_HEADERS, [{
        "date": today_str,
        "time_ist": time_str,
        "strategy": "S2_INSTITUTIONAL",
        "symbol": pick["symbol"],
        "prev_close": pick["prev_close"],
        "day_open": pick["day_open"],
        "open_gap_pct": pick["open_gap_pct"],
        "alert_price": apx,
        "day_high_at_alert": pick["day_high"],
        "gain_pct": pick["gain_pct"],
        "vol_surge_x": pick["vol_surge_x"],
        "live_turnover_cr": pick["live_turnover_cr"],
        "avg20d_cr": pick["avg20d_cr"],
        "clv": pick["clv"],
        "atp": pick["atp"],
        "ltp_vs_atp_pct": pick["ltp_vs_atp_pct"],
        "total_buy_qty": pick["total_buy_qty"],
        "total_sell_qty": pick["total_sell_qty"],
        "bid_ask_ratio": pick["bid_ask_ratio"],
        "bid_depth_vs_20d": pick["bid_depth_vs_20d"],
        "uc_limit": pick["uc_limit"],
        "room_to_uc_pct": pick["room_to_uc_pct"],
        "ret_5d_pct": pick["ret_5d_pct"],
        "c1_c2_1m": pick.get("c1_c2_1m", "NA"),
        "c2_to_c1_1m_x": pick.get("c2_to_c1_1m_x", 0.0),
        "s2_rank_score": pick["s2_rank_score"],
        "eod_high": "",
        "eod_close": "",
        "max_gain_from_alert_pct": "",
        "close_pnl_from_alert_pct": "",
        "status": "PENDING_EOD",
    }])

    return {
        **pick,
        "alerted_today": True,
        "alert_price": apx,
        "alert_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "post_high": apx,
        "post_low": apx,
        "hit_5pct_notified": False,
        "hit_uc_notified": False,
        "stop_notified": False,
    }


def track_s2_alert_loop(state: dict):
    alerted = [s for s in state.get("stocks", []) if s.get("alerted_today")]
    if not alerted:
        return
    keys = [s["instrument_key"] for s in alerted if s.get("instrument_key")]
    print(f"[S2] Tracking {[s['symbol'] for s in alerted]} until {LIVE_TRACK_END_HOUR:02d}:{LIVE_TRACK_END_MINUTE:02d} IST...", flush=True)

    while True:
        now = now_ist()
        if (now.hour > LIVE_TRACK_END_HOUR) or (now.hour == LIVE_TRACK_END_HOUR and now.minute >= LIVE_TRACK_END_MINUTE):
            print(f"[S2 {now.strftime('%H:%M:%S')}] Reached {LIVE_TRACK_END_HOUR:02d}:{LIVE_TRACK_END_MINUTE:02d} IST. Ending tracker cleanly.", flush=True)
            break

        try:
            quotes = fetch_upstox_quotes_batch(keys)
            changed = False
            for s in alerted:
                sym = s["symbol"]
                q = quotes.get(sym)
                if not q or q["price"] <= 0:
                    continue
                ltp = q["price"]
                entry_px = float(s["alert_price"])
                s["post_high"] = round(max(float(s.get("post_high") or entry_px), ltp), 2)
                s["post_low"] = round(min(float(s.get("post_low") or entry_px), ltp), 2)
                live_pct = round(((ltp - entry_px) / entry_px) * 100.0, 2)
                uc_lim = float(q.get("uc_limit") or s.get("uc_limit") or 0.0)

                if not s.get("hit_uc_notified") and uc_lim > 0 and ltp >= uc_lim * 0.998:
                    s["hit_uc_notified"] = True
                    s["hit_5pct_notified"] = True
                    changed = True
                    send_telegram(
                        f"🚀 *[S2] UPPER CIRCUIT HIT ({now.strftime('%I:%M %p IST')})*\n"
                        f"• *{sym}* locked at ₹{ltp} (Entry ₹{entry_px}) | Gain *+{live_pct}%*"
                    )
                elif not s.get("hit_5pct_notified") and live_pct >= TARGET_MILESTONE_PCT:
                    s["hit_5pct_notified"] = True
                    changed = True
                    send_telegram(
                        f"🎯 *[S2] TARGET HIT (+5%) ({now.strftime('%I:%M %p IST')})*\n"
                        f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | Gain *+{live_pct}%*"
                    )
                elif not s.get("stop_notified") and live_pct <= STOP_INVALIDATION_PCT:
                    s["stop_notified"] = True
                    changed = True
                    send_telegram(
                        f"⚠️ *[S2] STOP LOSS HIT (-2.5%) ({now.strftime('%I:%M %p IST')})*\n"
                        f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | Move *{live_pct}%*"
                    )
                else:
                    print(f"[S2 {now.strftime('%H:%M:%S')}] Track {sym}: ₹{ltp} ({live_pct:+.2f}% vs ₹{entry_px})", flush=True)

            if changed:
                save_state(state)
                git_sync_records(f"S2 tracker update {now.strftime('%H:%M IST')}")
        except Exception as e:
            print(f"[S2] Tracker warning: {e}", flush=True)

        time.sleep(TRACK_POLL_INTERVAL_SEC)


def run_s2_live_session():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    print(f"[S2 {now.strftime('%H:%M:%S')}] Starting S2 INSTITUTIONAL UC SCANNER (v1.1 + 1m Vol)...", flush=True)

    # Resume tracking if today's S2 alert already fired
    existing = load_today_state()
    if existing and existing.get("alerts_sent", 0) >= MAX_ALERTS_PER_DAY:
        print(f"[S2 {now.strftime('%H:%M:%S')}] Today's S2 alert already fired. Resuming tracker...", flush=True)
        track_s2_alert_loop(existing)
        return

    # HARD CUTOFF BEFORE SCANNING: prevents late-cron 2:04 PM false alerts!
    hard_cutoff = now.replace(hour=HARD_CUTOFF_HOUR, minute=HARD_CUTOFF_MINUTE, second=0, microsecond=0)
    if now >= hard_cutoff:
        print(
            f"[S2 {now.strftime('%H:%M:%S')}] Past {HARD_CUTOFF_HOUR:02d}:{HARD_CUTOFF_MINUTE:02d} IST hard cutoff "
            "with 0 S2 alerts fired. Skipping scan cleanly to avoid stale afternoon entries.",
            flush=True,
        )
        return

    universe = load_mid_smallcap_universe()
    all_keys = [v["instrument_key"] for v in universe.values()]
    if not all_keys:
        raise RuntimeError("[S2] Empty Mid/Small-Cap universe.")

    wait_until_time(SCAN_START_HOUR, SCAN_START_MINUTE, SCAN_START_SECOND, "S2 9:16–1:30 institutional scan")

    scan_deadline = now_ist().replace(hour=SCAN_END_HOUR, minute=SCAN_END_MINUTE, second=SCAN_END_SECOND, microsecond=0)
    hist_cache: dict[str, dict | None] = {}
    vol1m_cache: dict[str, dict] = {}
    latest_evaluated: list[dict] = []
    scan_num = 0

    while True:
        loop_now = now_ist()
        if loop_now > scan_deadline and scan_num > 0:
            break
        scan_num += 1
        t0 = time.time()
        quotes = fetch_upstox_quotes_batch(all_keys)
        hits, evaluated = evaluate_s2_snapshot(universe, quotes, loop_now, hist_cache, vol1m_cache)
        elapsed = round(time.time() - t0, 1)

        if evaluated:
            latest_evaluated = evaluated

        print(
            f"[S2 {loop_now.strftime('%H:%M:%S')}] Scan #{scan_num} ({elapsed}s): "
            f"quotes={len(quotes)} | finalists={len(evaluated)} | QUALIFIED={len(hits)}",
            flush=True,
        )

        if hits:
            top_pick = hits[0]
            alerted_stock = _fire_s2_alert(top_pick, loop_now)

            save_rows = [top_pick] + [r for r in evaluated[:19] if r["symbol"] != top_pick["symbol"]]
            append_csv_rows(UNIVERSE_LOG_CSV, S2_UNIVERSE_HEADERS, _build_universe_rows(save_rows, loop_now))

            state = {
                "date": today_str,
                "captured_at": loop_now.strftime("%H:%M:%S"),
                "alerts_sent": 1,
                "stocks": [alerted_stock] + [
                    {**r, "alerted_today": False, "alert_price": 0.0}
                    for r in evaluated[:19]
                    if r["symbol"] != top_pick["symbol"]
                ],
            }
            save_state(state)
            git_sync_records(f"S2 UC Pick {top_pick['symbol']} ({today_str})")
            track_s2_alert_loop(state)
            return

        if now_ist() >= scan_deadline:
            break

        sleep_for = max(5.0, SCAN_POLL_INTERVAL_SEC - (time.time() - t0))
        remaining = (scan_deadline - now_ist()).total_seconds()
        if remaining <= 0:
            break
        time.sleep(min(sleep_for, remaining))

    # Window closed at 1:30 PM IST with 0 strict institutional picks
    end_now = now_ist()
    if latest_evaluated:
        append_csv_rows(UNIVERSE_LOG_CSV, S2_UNIVERSE_HEADERS, _build_universe_rows(latest_evaluated[:20], end_now))

    state = {
        "date": today_str,
        "captured_at": end_now.strftime("%H:%M:%S"),
        "alerts_sent": 0,
        "stocks": [
            {**r, "alerted_today": False, "alert_price": 0.0}
            for r in latest_evaluated[:20]
        ],
    }
    save_state(state)

    if latest_evaluated:
        top3 = "\n".join(
            f"• *{r['symbol']}* ₹{r['ltp']} (+{r['gain_pct']}%) | Vol {r['vol_surge_x']}x | ₹{r['live_turnover_cr']} Cr | B/A {r['bid_ask_ratio']}x | _{r['block_reason']}_"
            for r in latest_evaluated[:3]
        )
        send_telegram(
            f"ℹ️ *[S2] 9:16–1:30 SCAN COMPLETE ({today_str})*\n"
            f"0 stocks passed all 3 institutional UC rules today.\n\n*Closest Finalists:*\n{top3}"
        )
    else:
        send_telegram(
            f"ℹ️ *[S2] 9:16–1:30 SCAN COMPLETE ({today_str})*\n"
            f"0 mid/small-cap stocks (>₹50) cleared ₹5 Cr + 2.0x Bid/Ask + 5–12% gain today."
        )

    git_sync_records(f"S2 scan complete ({today_str}, 0 alerts)")


# ==============================================================================
# S2 EOD AUDIT (3:51 PM IST)
# ==============================================================================
def run_s2_audit():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    state = load_today_state()
    if not state or not state.get("stocks"):
        print("[S2] No S2 stocks recorded today for EOD audit.", flush=True)
        return

    stocks = state["stocks"]
    keys = [s["instrument_key"] for s in stocks if s.get("instrument_key")]
    quotes = fetch_upstox_quotes_batch(keys)

    eod_prices = {}
    audit_rows = []
    winners = []

    for meta in stocks:
        sym = meta["symbol"]
        q = quotes.get(sym)
        if not q or q["price"] <= 0:
            continue
        day_high = round(float(q["high"]), 2)
        day_close = round(float(q["price"]), 2)
        eod_prices[sym] = (day_high, day_close)

        cpx = float(meta.get("alert_price") or meta.get("ltp") or 0.0)
        gh = round(((day_high - cpx) / cpx) * 100.0, 2) if cpx > 0 else 0.0
        gc = round(((day_close - cpx) / cpx) * 100.0, 2) if cpx > 0 else 0.0

        audit_rows.append({
            "date": today_str,
            "symbol": sym,
            "prev_close": meta["prev_close"],
            "captured_price": cpx,
            "gain_at_capture_pct": meta["gain_pct"],
            "vol_surge_x": meta["vol_surge_x"],
            "live_turnover_cr": meta["live_turnover_cr"],
            "avg20d_cr": meta["avg20d_cr"],
            "bid_ask_ratio": meta["bid_ask_ratio"],
            "bid_depth_vs_20d": meta["bid_depth_vs_20d"],
            "room_to_uc_pct": meta["room_to_uc_pct"],
            "s2_rank_score": meta["s2_rank_score"],
            "day_high": day_high,
            "day_close": day_close,
            "gain_from_capture_to_high_pct": gh,
            "gain_from_capture_to_close_pct": gc,
            "alerted": bool(meta.get("alerted_today")),
        })
        if gh >= 5.0:
            winners.append((sym, gh, gc, bool(meta.get("alerted_today"))))

    append_csv_rows(AUDIT_LOG_CSV, S2_AUDIT_HEADERS, audit_rows)

    alert_outcomes = []
    if os.path.exists(ALERTS_LOG_CSV):
        with open(ALERTS_LOG_CSV, "r", encoding="utf-8") as f:
            all_rows = list(csv.DictReader(f))
        updated = False
        for row in all_rows:
            if row.get("date") == today_str and row.get("status") == "PENDING_EOD":
                sym = row["symbol"]
                if sym in eod_prices:
                    h, c = eod_prices[sym]
                    apx = float(row["alert_price"])
                    max_g = round(((h - apx) / apx) * 100.0, 2)
                    close_pnl = round(((c - apx) / apx) * 100.0, 2)
                    status = "HIT_5PCT_TARGET" if max_g >= 5.0 else ("GREEN_CLOSE" if close_pnl > 0 else "LOSS")
                    row["eod_high"] = h
                    row["eod_close"] = c
                    row["max_gain_from_alert_pct"] = max_g
                    row["close_pnl_from_alert_pct"] = close_pnl
                    row["status"] = status
                    alert_outcomes.append((sym, apx, max_g, close_pnl, status))
                    updated = True
        if updated:
            with open(ALERTS_LOG_CSV, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=S2_ALERTS_HEADERS)
                writer.writeheader()
                writer.writerows(all_rows)

    lines = [f"📊 *[S2] INSTITUTIONAL SCANNER — EOD AUDIT ({today_str})*\n"]
    if alert_outcomes:
        lines.append("*Live [S2] Alert Verified:*")
        for sym, apx, mg, cpnl, st in alert_outcomes:
            lines.append(f"• *{sym}* @ ₹{apx}: Max +{mg}% | Close {cpnl:+.2f}% ({st.replace('_', ' ')})")
        lines.append("")
    else:
        lines.append("_No [S2] buy alert fired today._\n")

    winners.sort(key=lambda x: x[1], reverse=True)
    if winners:
        lines.append("*[S2] Finalists Moving >= +5%:*")
        for sym, gh, gc, is_al in winners:
            tag = "✅ Alerted" if is_al else "⚪ Filtered"
            lines.append(f"• *{sym}*: High +{gh}% | Close {gc:+.2f}% ({tag})")
    else:
        lines.append(f"_0 of {len(audit_rows)} S2 finalists gained >= 5% after capture._")

    send_telegram("\n".join(lines))
    git_sync_records(f"S2 EOD Audit {today_str}")


# ==============================================================================
# HEALTH CHECK
# ==============================================================================
def run_s2_health_check():
    now = now_ist()
    has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip())
    has_upstox = bool(os.getenv("UPSTOX_ACCESS_TOKEN", "").strip())

    print(f"[{now.isoformat()}] S2 INSTITUTIONAL UC SCANNER (v1.1 — 3 Universal Rules + 1m C2>C1 Vol) — Health Check:", flush=True)
    print(f"  - Rules                      : Vol >= {MIN_VOL_SURGE_RATIO}x | Money >= ₹{MIN_LIVE_TURNOVER_CR}Cr | B/A >= {MIN_BID_ASK_RATIO}x | Gain {MIN_GAIN_PCT}-{MAX_GAIN_PCT}% | 9:16-1:30 IST", flush=True)
    print(f"  - Isolation from S1          : State={STATE_FILE} | CSVs=records/s2_*.csv (S1 untouched)", flush=True)
    print(f"  - Telegram Secrets Present   : {has_tg}", flush=True)
    print(f"  - Upstox Token Present       : {has_upstox}", flush=True)

    universe = load_mid_smallcap_universe()
    print(f"  - Mid/Small-Cap Universe OK  : {len(universe)} NSE_EQ stocks (>₹50 checked live)", flush=True)

    if has_upstox and universe:
        sample_keys = [universe[s]["instrument_key"] for s in list(universe.keys())[:300]]
        t0 = time.time()
        quotes = fetch_upstox_quotes_batch(sample_keys)
        dt = round(time.time() - t0, 2)
        print(f"  - Upstox 300-Key Quote Test  : {len(quotes)}/300 fetched in {dt}s", flush=True)
        if quotes:
            first_sym = next(iter(quotes))
            q = quotes[first_sym]
            print(f"  - Sample Live Quote OK       : {first_sym} LTP=₹{q['price']} prev_close=₹{q['prev_close']} UC=₹{q['uc_limit']}", flush=True)
            hist = fetch_upstox_daily_history(universe[first_sym]["instrument_key"], now.strftime("%Y-%m-%d"))
            print(f"  - Upstox V3 Daily Candle Test: {len(hist)} historical bars for {first_sym}", flush=True)
        else:
            print("  - Upstox Quote Test WARNING  : 0 quotes returned (refresh UPSTOX_ACCESS_TOKEN!)", flush=True)


def run_auto_by_ist():
    now = now_ist()
    mins = now.hour * 60 + now.minute
    if mins >= 15 * 60 + 30:
        run_s2_audit()
    else:
        run_s2_live_session()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["auto", "live", "audit", "check"], default="auto")
    args = parser.parse_args()

    if args.mode == "auto":
        run_auto_by_ist()
    elif args.mode == "live":
        run_s2_live_session()
    elif args.mode == "audit":
        run_s2_audit()
    else:
        run_s2_health_check()
