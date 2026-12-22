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
# CONFIGURATION — S3 DAILY DNA + CAPITAL-PROTECTION SCANNER (v1.0)
# Built from 6-month (449 UC events) Pre-UC DNA + Early Entry + Stepped Trail.
# 100% isolated from S1 & S2 (own state, CSVs, workflow, concurrency, & titles).
# ==============================================================================
IST = timezone(timedelta(hours=5, minutes=30))

UPSTOX_NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
UPSTOX_QUOTE_URL = "https://api.upstox.com/v2/market-quote/quotes"
UPSTOX_HIST_V3_URL = "https://api.upstox.com/v3/historical-candle/{ikey}/days/1/{to_date}/{from_date}"
UPSTOX_HIST_V2_URL = "https://api.upstox.com/v2/historical-candle/{ikey}/day/{to_date}/{from_date}"

NIFTY50_INDEX_KEY = "NSE_INDEX|Nifty 50"

NIFTY100_CSV_URLS = [
    "https://www.niftyindices.com/IndexConstituent/ind_nifty100list.csv",
    "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv",
]

# Completely isolated S3 state & record files (zero overlap with S1 or S2)
STATE_FILE = "s3_watchlist.json"
RECORDS_DIR = "records"
ALERTS_LOG_CSV = os.path.join(RECORDS_DIR, "s3_alerts_log.csv")
AUDIT_LOG_CSV = os.path.join(RECORDS_DIR, "s3_audit.csv")
UNIVERSE_LOG_CSV = os.path.join(RECORDS_DIR, "s3_universe.csv")

# Upstox Batching (300 keys/req -> ~7 calls/min, safely coexists with S1 & S2)
UPSTOX_BATCH_SIZE = 300
UPSTOX_BATCH_DELAY_SEC = 0.15

# Universe Filter: Midcap & Smallcap ONLY (Price > ₹50, NO ETF incl. MONQ50/MASPTOP50, NO Large Cap)
MIN_PRICE = 50.0
ETF_SYMBOL_PATTERNS = (
    "BEES", "IETF", "ETF", "GOLD", "SILVER", "LIQUID", "NIFTY", "SENSEX",
    "GILT", "BOND", "SDL", "CPSE", "BHARAT22", "MAFANG", "MON100", "MONQ50",
    "MASPTOP50", "Q50", "TOP50", "NEXT50", "MID150", "SMALL250", "ITBEES",
    "BANKBEES", "PSUBNK", "PHARMABEES", "MOM100", "LOWVOL", "ALPHA", "NV20",
    "CONSUMBEES", "INFRABEES", "REIT", "INVIT", "HNGSNGBEES",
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
# S3 STRATEGY PARAMETERS — EARLY INSTITUTIONAL DNA + CAPITAL PROTECTION
# ==============================================================================
SCAN_START_HOUR = 9
SCAN_START_MINUTE = 20
SCAN_START_SECOND = 0            # Starts 9:20 AM IST after opening 5-min noise settles
SCAN_END_HOUR = 13
SCAN_END_MINUTE = 30
SCAN_END_SECOND = 0
HARD_CUTOFF_HOUR = 13
HARD_CUTOFF_MINUTE = 32          # Never fire stale afternoon alerts if cron lags
SCAN_POLL_INTERVAL_SEC = 60      # Full Mid/Small-Cap scan every 60 seconds

# Pillar 1: Early Institutional Entry (catches moves BEFORE +10% climax exhaustion)
MIN_GAIN_PCT = 3.0               # Early ignition (+3.0% to +7.5%)
MAX_GAIN_PCT = 7.5               # Never chase extended +10% spikes
MAX_OPEN_GAP_PCT = 4.0           # Calm open (69% of all 449 UCs opened <= +4%)
MIN_VOL_SURGE_RATIO = 2.0        # Today's cumulative vol >= 2.0x 20D avg
MIN_LIVE_TURNOVER_CR = 3.0       # >= ₹3.0 Cr live traded value (real institutional money)
MIN_AVG20D_CR = 0.50             # Skip ultra-illiquid ₹2L-₹15L/day traps
MAX_AVG20D_CR = 50.0             # Thin-to-mid float (covers small-caps & PSU mid-caps like SJVN)

# Pillar 2: Buyer Dominance, Broad Market Guard & 449-UC Pre-UC DNA
MIN_LTP_VS_ATP_PCT = 0.01        # Strictly LTP > ATP (above VWAP)
MIN_CLV = 0.85                   # Pinned near intraday high (top 15% of range)
MIN_BID_ASK_RATIO = 2.0          # Strong buyer dominance (Buy Qty >= 2.0x Sell Qty)
MIN_BID_DEPTH_VS_20D = 0.25      # Live Buy Qty >= 25% of 20D avg daily shares
MIN_ROOM_TO_UC_PCT = 6.0         # At least 6% room to Upper Circuit
MAX_5D_RETURN_PCT = 12.0         # Quiet 5D base (86.6% of all 449 UCs <= +12%)
MAX_DIST_FROM_SMA20_PCT = 15.0   # Sitting near 20D base (not parabolic far above SMA20)
MIN_NIFTY50_PCT = -0.75          # Market safety guard: skip buying if Nifty 50 is crashing < -0.75%
REQUIRE_PRE_UC_DNA = True        # Must show >= 1 of the 3 proven 94%-prevalence Pre-UC footprints

# Pillar 3: Strictly 1 Pick/Day + Stepped Breakeven & Trailing Profit Lock
MAX_ALERTS_PER_DAY = 1
INITIAL_STOP_PCT = -1.5          # Tight -1.5% initial SL cuts dead breakouts fast
BREAKEVEN_TRIGGER_PCT = 2.0      # At +2.0% gain -> SL moves to 0.0% (Cost — Zero Loss!)
PROFIT_LOCK_TRIGGER_PCT = 3.5    # At +3.5% gain -> SL moves to +1.5% (Profit Locked!)
TRAIL_TRIGGER_PCT = 5.0          # At +5.0% gain -> Dynamic Trail active (1.5% below peak, min +3.5%)
TRAIL_GAP_PCT = 1.5
TRACK_POLL_INTERVAL_SEC = 60     # Tighter 60s tracking so stepped SL / profit locks fire promptly
LIVE_TRACK_END_HOUR = 14
LIVE_TRACK_END_MINUTE = 40       # Clean exit under GitHub 355m cap

S3_ALERTS_HEADERS = [
    "date", "time_ist", "strategy", "symbol", "prev_close", "day_open",
    "open_gap_pct", "alert_price", "day_high_at_alert", "gain_pct",
    "vol_surge_x", "live_turnover_cr", "avg20d_cr", "clv", "atp",
    "ltp_vs_atp_pct", "total_buy_qty", "total_sell_qty", "bid_ask_ratio",
    "bid_depth_vs_20d", "uc_limit", "room_to_uc_pct", "ret_5d_pct",
    "dist_52w_high_pct", "dna_tags", "s3_dna_score", "nifty50_pct",
    "eod_high", "eod_close", "max_gain_from_alert_pct",
    "close_pnl_from_alert_pct", "exit_stage", "exit_price", "exit_pnl_pct", "status",
]

S3_AUDIT_HEADERS = [
    "date", "symbol", "prev_close", "captured_price", "gain_at_capture_pct",
    "vol_surge_x", "live_turnover_cr", "avg20d_cr", "bid_ask_ratio",
    "dna_tags", "s3_dna_score", "day_high", "day_close",
    "gain_from_capture_to_high_pct", "gain_from_capture_to_close_pct",
    "alerted", "exit_stage", "exit_pnl_pct",
]

S3_UNIVERSE_HEADERS = [
    "date", "captured_time_ist", "symbol", "prev_close", "day_open",
    "open_gap_pct", "ltp", "day_high", "gain_pct", "vol_surge_x",
    "live_turnover_cr", "avg20d_cr", "clv", "atp", "ltp_vs_atp_pct",
    "bid_ask_ratio", "bid_depth_vs_20d", "uc_limit", "room_to_uc_pct",
    "ret_5d_pct", "dist_52w_high_pct", "dna_tags", "s3_dna_score", "block_reason",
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
            print(f"[S3] CSV migration warning ({filepath}): {e}", flush=True)

    file_exists = os.path.exists(filepath) and os.path.getsize(filepath) > 0
    with open(filepath, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        if not file_exists:
            writer.writeheader()
        for row in rows:
            writer.writerow(row)


def git_sync_records(msg: str):
    """Commits S3-only files safely without touching S1 or S2 files."""
    if os.getenv("GITHUB_ACTIONS", "").lower() != "true":
        return
    try:
        subprocess.run(["git", "config", "user.name", "github-actions[bot]"], check=False)
        subprocess.run(["git", "config", "user.email", "github-actions[bot]@users.noreply.github.com"], check=False)
        s3_files = [STATE_FILE, ALERTS_LOG_CSV, AUDIT_LOG_CSV, UNIVERSE_LOG_CSV]
        existing_files = [p for p in s3_files if os.path.exists(p)]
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
            print(f"[S3] Git push attempt {attempt} retrying after pull --rebase...", flush=True)
            subprocess.run(["git", "pull", "--rebase", "--autostash"], check=False)
            time.sleep(2 * attempt)
    except Exception as e:
        print(f"[S3] Git sync skipped: {e}", flush=True)


def send_telegram(message: str):
    print("\n" + message + "\n", flush=True)
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("[S3] Note: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set.", flush=True)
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
            print(f"[S3] Telegram API error {r.status_code}: {r.text}", flush=True)
        else:
            res = r.json().get("result", {})
            print(f"[S3] Telegram delivered OK -> msg_id={res.get('message_id')}", flush=True)
    except Exception as e:
        print(f"[S3] Telegram error: {e}", flush=True)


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
            f"[S3 {now.strftime('%H:%M:%S')}] Runner warm & ready. "
            f"Waiting {int(wait_secs)}s until {target.strftime('%H:%M:%S IST')} ({reason})...",
            flush=True,
        )
        while True:
            rem = (target - now_ist()).total_seconds()
            if rem <= 0:
                break
            time.sleep(min(15, rem))
        print(f"[S3 {now_ist().strftime('%H:%M:%S')}] Reached {target.strftime('%H:%M:%S IST')}! Starting {reason}.", flush=True)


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
                    print(f"[S3] Loaded live Nifty 100 exclusion list ({added} symbols).", flush=True)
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
        f"[S3] NSE Mid/Small-Cap universe loaded: {len(universe)} EQ stocks "
        f"(excluded {excluded_lc} Large Caps, {excluded_etf} ETFs/Funds).",
        flush=True,
    )
    return universe


# ==============================================================================
# UPSTOX DIRECT DATA APIS (QUOTES + NIFTY 50 MARKET GUARD + V3 DAILY HISTORY)
# ==============================================================================
def upstox_headers() -> dict[str, str]:
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Missing UPSTOX_ACCESS_TOKEN secret.")
    return {"Accept": "application/json", "Authorization": f"Bearer {token}"}


def fetch_nifty50_change_pct() -> float | None:
    """Checks Nifty 50 intraday % change via Upstox Quotes API for the market safety guard."""
    try:
        r = requests.get(
            UPSTOX_QUOTE_URL,
            headers=upstox_headers(),
            params={"instrument_key": NIFTY50_INDEX_KEY},
            timeout=10,
        )
        if r.status_code != 200:
            return None
        data = r.json().get("data") or {}
        for _, q in data.items():
            ltp = float(q.get("last_price") or 0.0)
            net_chg = q.get("net_change")
            ohlc = q.get("ohlc") or {}
            prev_c = (ltp - float(net_chg)) if (ltp > 0 and net_chg is not None) else float(ohlc.get("close") or 0.0)
            if ltp > 0 and prev_c > 0:
                return round(((ltp - prev_c) / prev_c) * 100.0, 2)
    except Exception:
        pass
    return None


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
                    print(f"[S3] Upstox 429 throttle (batch {i//UPSTOX_BATCH_SIZE + 1}) — backing off {wait_s}s...", flush=True)
                    time.sleep(wait_s)
                    continue
                if resp.status_code == 401:
                    raise RuntimeError("[S3] Upstox HTTP 401 Unauthorized — refresh UPSTOX_ACCESS_TOKEN!")
                if resp.status_code != 200:
                    print(f"[S3] Upstox Quote HTTP {resp.status_code}: {resp.text[:160]}", flush=True)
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
                print(f"[S3] Upstox batch warning: {e}", flush=True)
                time.sleep(1.0)
        time.sleep(UPSTOX_BATCH_DELAY_SEC)

    return result


def fetch_upstox_daily_history(instrument_key: str, today_str: str) -> list[list]:
    """Fetches ~1 year of daily bars via Upstox V3 (v2 fallback) for 20D DNA + 52W High."""
    headers = upstox_headers()
    to_dt = datetime.strptime(today_str, "%Y-%m-%d")
    from_str = (to_dt - timedelta(days=365)).strftime("%Y-%m-%d")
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


# ==============================================================================
# 449-UC PRE-UC DNA EXTRACTOR (FROM 20 PRIOR DAILY CANDLES)
# ==============================================================================
def compute_pre_uc_dna(hist_candles: list[list], prev_close: float) -> dict | None:
    """
    Computes the exact Pre-UC DNA verified across 449 UC stocks:
      1) Big Volume Candle (>= 2.0x 20D avg) 2-15 days back (72.6%),
         and whether volume dried up (< 0.85x) afterward (43.2%).
      2) T-1 Early Wake-Up (T-1 vol >= 1.5x 20D avg OR >= 2.0x prior 5D avg) (41.0%).
      3) Volume Drain / Dry Base (>= 3 of last 5 days < 0.60x OR T-5..T-2 avg < 0.70x) (42.5%).
      Combined: 94.0% of all 449 UC stocks display >= 1 of these 3 footprints!
    """
    if len(hist_candles) < 20 or prev_close <= 0:
        return None

    last_20 = hist_candles[-20:]
    vols = [float(c[5]) for c in last_20]
    closes = [float(c[4]) for c in last_20]
    avg_vol_20d = sum(vols) / 20.0
    if avg_vol_20d <= 0:
        return None

    rel_v = [v / avg_vol_20d for v in vols]  # index 0 = T-20, index 19 = T-1
    avg20d_cr = round((avg_vol_20d * prev_close) / 1e7, 2)

    close_5d_ago = closes[-6] if len(closes) >= 6 else closes[0]
    ret_5d_pct = round(((prev_close - close_5d_ago) / close_5d_ago) * 100.0, 2) if close_5d_ago > 0 else 0.0

    sma20 = sum(closes) / 20.0
    pct_vs_sma20 = round(((prev_close - sma20) / sma20) * 100.0, 2) if sma20 > 0 else 0.0

    high_52w = max(float(c[2]) for c in hist_candles[-252:])
    dist_52w_high_pct = round(((high_52w - prev_close) / high_52w) * 100.0, 2) if high_52w > 0 else 0.0

    # Footprint 1: Big volume candle (>= 2.0x) in T-15..T-2 (indices 5..18)
    spike_indices = [i for i in range(5, 19) if rel_v[i] >= 2.0]
    has_big_candle = len(spike_indices) > 0
    spike_then_dry = False
    if spike_indices:
        last_sp = spike_indices[-1]
        after = rel_v[last_sp + 1 : 19]
        if after and (sum(after) / len(after)) < 0.85:
            spike_then_dry = True

    # Footprint 2: T-1 Early Wake-Up (index 19)
    v_t1 = rel_v[19]
    prev5_avg = sum(vols[14:19]) / 5.0
    v_t1_vs_prev5 = (vols[19] / prev5_avg) if prev5_avg > 0 else 1.0
    has_t1_wakeup = (v_t1 >= 1.50) or (v_t1_vs_prev5 >= 2.0)

    # Footprint 3: Volume Drain / Dry Base
    dry_days_last5 = sum(1 for x in rel_v[15:20] if x < 0.60)
    v_t5_t2 = sum(rel_v[15:19]) / 4.0
    has_vol_drain = (dry_days_last5 >= 3) or (v_t5_t2 < 0.70)

    dna_tags = []
    if spike_then_dry:
        dna_tags.append("BIG_CANDLE+DRY")
    elif has_big_candle:
        dna_tags.append("BIG_CANDLE_2-15D")
    if has_t1_wakeup:
        dna_tags.append(f"T1_WAKEUP({v_t1:.1f}x)")
    if has_vol_drain:
        dna_tags.append("VOL_DRAIN")

    return {
        "avg_vol_20d": avg_vol_20d,
        "avg20d_cr": avg20d_cr,
        "ret_5d_pct": ret_5d_pct,
        "pct_vs_sma20": pct_vs_sma20,
        "high_52w": round(high_52w, 2),
        "dist_52w_high_pct": dist_52w_high_pct,
        "has_big_candle": has_big_candle,
        "spike_then_dry": spike_then_dry,
        "has_t1_wakeup": has_t1_wakeup,
        "has_vol_drain": has_vol_drain,
        "has_any_dna": bool(dna_tags),
        "dna_tags": "+".join(dna_tags) if dna_tags else "NONE",
    }


def compute_s3_dna_score(cand: dict, hmeta: dict, vol_surge_x: float, bid_depth_vs_20d: float) -> float:
    """Scores qualifying early-momentum stocks using both live book strength and proven Pre-UC DNA."""
    score = 0.0
    # Live momentum & order-book dominance
    score += min(cand["bid_ask_ratio"], 6.0) * 6.0          # up to 36 pts
    score += min(vol_surge_x, 8.0) * 3.5                    # up to 28 pts
    score += min(bid_depth_vs_20d, 2.0) * 6.0               # up to 12 pts
    score += min(cand["ltp_vs_atp_pct"], 3.0) * 4.0         # up to 12 pts

    # Proven 449-UC Pre-UC DNA bonuses
    if hmeta["spike_then_dry"]:
        score += 12.0
    elif hmeta["has_big_candle"]:
        score += 6.0
    if hmeta["has_t1_wakeup"]:
        score += 10.0
    if hmeta["has_vol_drain"]:
        score += 5.0
    if hmeta["dist_52w_high_pct"] >= 10.0:
        score += 6.0
    if hmeta["avg20d_cr"] <= 25.0:
        score += 5.0
    if hmeta["ret_5d_pct"] <= 6.0:
        score += 5.0

    return round(score, 1)


def evaluate_s3_snapshot(
    universe: dict[str, dict],
    quotes: dict[str, dict],
    now: datetime,
    hist_cache: dict[str, dict | None],
) -> tuple[list[dict], list[dict]]:
    """
    S3 Early-Momentum + 449-UC DNA Evaluation:
      Stage 1 (In-memory across all ~2,100 Mid/Small-Cap quotes):
        Price > ₹50, Open Gap <= 4%, Gain +3.0% to +7.5%, Live Turnover >= ₹3.0 Cr,
        LTP > Open, LTP > ATP, CLV >= 0.85, Bid/Ask >= 2.0x, Room to UC >= 6.0%.
      Stage 2 (Cached Upstox V3 20D DNA check for Stage 1 finalists):
        Vol Surge >= 2.0x, Avg20D in [0.5, 50] Cr, Bid Depth >= 0.25x,
        5D Return <= 12%, within ±15% of 20D SMA, and >= 1 Pre-UC DNA footprint.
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

    stage1.sort(key=lambda x: (min(x["bid_ask_ratio"], 8.0) * x["live_turnover_cr"]), reverse=True)
    finalists = stage1[:25]

    qualified = []
    evaluated = []

    for cand in finalists:
        sym = cand["symbol"]
        ikey = cand["instrument_key"]

        if sym not in hist_cache:
            hc = fetch_upstox_daily_history(ikey, today_str)
            hist_cache[sym] = compute_pre_uc_dna(hc, cand["prev_close"])
            time.sleep(0.05)

        hmeta = hist_cache.get(sym)
        if not hmeta:
            continue

        avg_vol_20d = hmeta["avg_vol_20d"]
        avg20d_cr = hmeta["avg20d_cr"]
        vol_surge_x = round(cand["day_vol"] / avg_vol_20d, 2)
        bid_depth_vs_20d = round(cand["total_buy_qty"] / avg_vol_20d, 2)
        s3_score = compute_s3_dna_score(cand, hmeta, vol_surge_x, bid_depth_vs_20d)

        reasons = []
        if avg20d_cr < MIN_AVG20D_CR:
            reasons.append(f"avg20d={avg20d_cr}Cr<{MIN_AVG20D_CR}Cr")
        if avg20d_cr > MAX_AVG20D_CR:
            reasons.append(f"avg20d={avg20d_cr}Cr>{MAX_AVG20D_CR}Cr")
        if vol_surge_x < MIN_VOL_SURGE_RATIO:
            reasons.append(f"vol={vol_surge_x}x<{MIN_VOL_SURGE_RATIO}x")
        if bid_depth_vs_20d < MIN_BID_DEPTH_VS_20D:
            reasons.append(f"depth={bid_depth_vs_20d}<{MIN_BID_DEPTH_VS_20D}")
        if hmeta["ret_5d_pct"] > MAX_5D_RETURN_PCT:
            reasons.append(f"ret5d={hmeta['ret_5d_pct']}%>{MAX_5D_RETURN_PCT}%")
        if abs(hmeta["pct_vs_sma20"]) > MAX_DIST_FROM_SMA20_PCT:
            reasons.append(f"sma20_dist={hmeta['pct_vs_sma20']}%")
        if REQUIRE_PRE_UC_DNA and not hmeta["has_any_dna"]:
            reasons.append("no_pre_uc_dna")

        enriched = {
            **cand,
            "avg_vol_20d": int(avg_vol_20d),
            "avg20d_cr": avg20d_cr,
            "vol_surge_x": vol_surge_x,
            "bid_depth_vs_20d": bid_depth_vs_20d,
            "ret_5d_pct": hmeta["ret_5d_pct"],
            "pct_vs_sma20": hmeta["pct_vs_sma20"],
            "dist_52w_high_pct": hmeta["dist_52w_high_pct"],
            "dna_tags": hmeta["dna_tags"],
            "s3_dna_score": s3_score,
            "block_reason": "; ".join(reasons),
        }
        evaluated.append(enriched)
        if not reasons:
            qualified.append(enriched)

    qualified.sort(key=lambda x: (x["s3_dna_score"], x["vol_surge_x"]), reverse=True)
    evaluated.sort(key=lambda x: (x["s3_dna_score"], x["vol_surge_x"]), reverse=True)
    return qualified, evaluated


# ==============================================================================
# LIVE SESSION, CLEAR [S3] ALERTS & STEPPED CAPITAL-PROTECTION TRACKER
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
            "bid_ask_ratio": r["bid_ask_ratio"],
            "bid_depth_vs_20d": r["bid_depth_vs_20d"],
            "uc_limit": r["uc_limit"],
            "room_to_uc_pct": r["room_to_uc_pct"],
            "ret_5d_pct": r["ret_5d_pct"],
            "dist_52w_high_pct": r["dist_52w_high_pct"],
            "dna_tags": r["dna_tags"],
            "s3_dna_score": r["s3_dna_score"],
            "block_reason": r.get("block_reason", ""),
        }
        for r in rows
    ]


def _fire_s3_alert(pick: dict, now: datetime, nifty_pct: float | None) -> dict:
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")
    apx = pick["ltp"]
    sl_init = round(apx * (1.0 + INITIAL_STOP_PCT / 100.0), 2)
    be_px = round(apx * (1.0 + BREAKEVEN_TRIGGER_PCT / 100.0), 2)
    t35_px = round(apx * (1.0 + PROFIT_LOCK_TRIGGER_PCT / 100.0), 2)
    t5_px = round(apx * (1.0 + TRAIL_TRIGGER_PCT / 100.0), 2)
    nifty_str = f"{nifty_pct:+.2f}%" if nifty_pct is not None else "N/A"

    msg = (
        f"🛡️ *[S3 — DAILY DNA PICK] ({now.strftime('%I:%M:%S %p IST')})*\n"
        f"*{pick['symbol']}* — Entry *₹{apx}* (*+{pick['gain_pct']}%*) | S3 Score: *{pick['s3_dna_score']}*\n"
        f"• Pre-UC DNA: `{pick['dna_tags']}` | 5D Base: {pick['ret_5d_pct']:+.1f}% | Nifty50: {nifty_str}\n"
        f"• Vol Surge: *{pick['vol_surge_x']}x* 20D avg | Live Money: *₹{pick['live_turnover_cr']} Cr* (Avg ₹{pick['avg20d_cr']} Cr/day)\n"
        f"• ATP: ₹{pick['atp']} ({pick['ltp_vs_atp_pct']:+.2f}%) | Bid/Ask: *{pick['bid_ask_ratio']}x* (Depth: {pick['bid_depth_vs_20d']}x 20D) | CLV: {pick['clv']}\n"
        f"• UC Limit: ₹{pick['uc_limit']} (Room: *{pick['room_to_uc_pct']}%*)\n"
        f"• *Capital Protection Plan:*\n"
        f"  – Hard Initial SL (-1.5%): *₹{sl_init}*\n"
        f"  – At +2.0% (*₹{be_px}*): Move SL → Cost (*₹{apx}*)\n"
        f"  – At +3.5% (*₹{t35_px}*): Lock SL → *+1.5%*\n"
        f"  – At +5.0% (*₹{t5_px}*): Dynamic -1.5% Trail to UC"
    )
    send_telegram(msg)

    append_csv_rows(ALERTS_LOG_CSV, S3_ALERTS_HEADERS, [{
        "date": today_str,
        "time_ist": time_str,
        "strategy": "S3_DAILY_DNA",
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
        "dist_52w_high_pct": pick["dist_52w_high_pct"],
        "dna_tags": pick["dna_tags"],
        "s3_dna_score": pick["s3_dna_score"],
        "nifty50_pct": nifty_pct if nifty_pct is not None else "",
        "eod_high": "",
        "eod_close": "",
        "max_gain_from_alert_pct": "",
        "close_pnl_from_alert_pct": "",
        "exit_stage": "OPEN",
        "exit_price": "",
        "exit_pnl_pct": "",
        "status": "PENDING_EOD",
    }])

    return {
        **pick,
        "alerted_today": True,
        "alert_price": apx,
        "alert_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "post_high": apx,
        "post_low": apx,
        "active_sl_price": sl_init,
        "sl_stage": "INITIAL_-1.5%",
        "be_notified": False,
        "profit_lock_notified": False,
        "trail_notified": False,
        "uc_notified": False,
        "exited": False,
        "exit_stage": "OPEN",
        "exit_price": 0.0,
        "exit_pnl_pct": 0.0,
    }


def apply_stepped_trail_step(stock: dict, ltp: float, uc_limit: float, now_label: str) -> list[str]:
    """
    Updates stepped breakeven / profit-lock / trailing SL state for one live tick.
    Returns list of Telegram messages to send (empty if no stage transition).
    """
    if stock.get("exited"):
        return []

    msgs = []
    sym = stock["symbol"]
    entry_px = float(stock["alert_price"])
    stock["post_high"] = round(max(float(stock.get("post_high") or entry_px), ltp), 2)
    stock["post_low"] = round(min(float(stock.get("post_low") or entry_px), ltp), 2)

    peak_pct = round(((stock["post_high"] - entry_px) / entry_px) * 100.0, 2)
    live_pct = round(((ltp - entry_px) / entry_px) * 100.0, 2)

    # 1. Check Upper Circuit Lock first
    if not stock.get("uc_notified") and uc_limit > 0 and ltp >= uc_limit * 0.998:
        stock["uc_notified"] = True
        stock["trail_notified"] = True
        stock["profit_lock_notified"] = True
        stock["be_notified"] = True
        trail_sl = round(max(entry_px * 1.035, stock["post_high"] * (1.0 - TRAIL_GAP_PCT / 100.0)), 2)
        stock["active_sl_price"] = max(float(stock["active_sl_price"]), trail_sl)
        stock["sl_stage"] = "UC_TRAIL"
        msgs.append(
            f"🚀 *[S3] UPPER CIRCUIT HIT ({now_label})*\n"
            f"• *{sym}* locked at ₹{ltp} (Entry ₹{entry_px}) | Gain *+{live_pct}%*\n"
            f"• Trailing SL raised to *₹{stock['active_sl_price']}*"
        )
        return msgs

    # 2. Check upside profit-lock milestones (ratchet SL upward only — never lower it!)
    if peak_pct >= TRAIL_TRIGGER_PCT:
        new_sl = round(max(entry_px * 1.035, stock["post_high"] * (1.0 - TRAIL_GAP_PCT / 100.0)), 2)
        if new_sl > float(stock["active_sl_price"]):
            stock["active_sl_price"] = new_sl
        stock["sl_stage"] = "DYNAMIC_TRAIL"
        if not stock.get("trail_notified"):
            stock["trail_notified"] = True
            stock["profit_lock_notified"] = True
            stock["be_notified"] = True
            msgs.append(
                f"🎯 *[S3] TARGET HIT (+5%) — TRAIL ACTIVE ({now_label})*\n"
                f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | Peak *+{peak_pct}%*\n"
                f"• Trailing SL locked at *₹{stock['active_sl_price']}* (-1.5% from peak)"
            )
    elif peak_pct >= PROFIT_LOCK_TRIGGER_PCT and not stock.get("profit_lock_notified"):
        stock["profit_lock_notified"] = True
        stock["be_notified"] = True
        new_sl = round(entry_px * 1.015, 2)
        stock["active_sl_price"] = max(float(stock["active_sl_price"]), new_sl)
        stock["sl_stage"] = "PROFIT_LOCK_+1.5%"
        msgs.append(
            f"💰 *[S3] PROFIT LOCKED (+1.5%) ({now_label})*\n"
            f"• *{sym}* hit ₹{stock['post_high']} (*+{peak_pct}%* vs Entry ₹{entry_px})\n"
            f"• Move Stop-Loss to *₹{stock['active_sl_price']}* (+1.5% guaranteed)"
        )
    elif peak_pct >= BREAKEVEN_TRIGGER_PCT and not stock.get("be_notified"):
        stock["be_notified"] = True
        stock["active_sl_price"] = max(float(stock["active_sl_price"]), round(entry_px, 2))
        stock["sl_stage"] = "BREAKEVEN_0%"
        msgs.append(
            f"🔒 *[S3] BREAKEVEN LOCKED (0.0%) ({now_label})*\n"
            f"• *{sym}* hit ₹{stock['post_high']} (*+{peak_pct}%* vs Entry ₹{entry_px})\n"
            f"• Move Stop-Loss to Cost *₹{stock['active_sl_price']}* (No-Loss Zone)"
        )

    # 3. Check if live price hit the active stop-loss / trailed exit level
    active_sl = float(stock["active_sl_price"])
    if ltp <= active_sl:
        stock["exited"] = True
        stock["exit_price"] = round(ltp, 2)
        stock["exit_pnl_pct"] = live_pct
        stage = stock["sl_stage"]
        if stage == "INITIAL_-1.5%":
            stock["exit_stage"] = "INITIAL_SL_HIT"
            msgs.append(
                f"⚠️ *[S3] STOP LOSS HIT (-1.5%) ({now_label})*\n"
                f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | Move *{live_pct:+.2f}%*"
            )
        elif stage == "BREAKEVEN_0%":
            stock["exit_stage"] = "BREAKEVEN_EXIT"
            msgs.append(
                f"🛡️ *[S3] BREAKEVEN EXIT — CAPITAL PROTECTED ({now_label})*\n"
                f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | P&L *{live_pct:+.2f}%* (Peak +{peak_pct}%)"
            )
        else:
            stock["exit_stage"] = "PROFIT_TRAIL_EXIT"
            msgs.append(
                f"✅ *[S3] TRAILING PROFIT EXIT ({now_label})*\n"
                f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | Locked P&L *{live_pct:+.2f}%* (Peak +{peak_pct}%)"
            )

    return msgs


def track_s3_alert_loop(state: dict):
    alerted = [s for s in state.get("stocks", []) if s.get("alerted_today")]
    if not alerted:
        return
    stock = alerted[0]
    if stock.get("exited"):
        print(f"[S3] {stock['symbol']} already exited ({stock.get('exit_stage')}). Ending tracker.", flush=True)
        return

    keys = [stock["instrument_key"]]
    print(
        f"[S3] Tracking {stock['symbol']} with stepped capital-protection SL "
        f"(current SL ₹{stock.get('active_sl_price')}) until {LIVE_TRACK_END_HOUR:02d}:{LIVE_TRACK_END_MINUTE:02d} IST...",
        flush=True,
    )

    while True:
        now = now_ist()
        if (now.hour > LIVE_TRACK_END_HOUR) or (now.hour == LIVE_TRACK_END_HOUR and now.minute >= LIVE_TRACK_END_MINUTE):
            print(f"[S3 {now.strftime('%H:%M:%S')}] Reached {LIVE_TRACK_END_HOUR:02d}:{LIVE_TRACK_END_MINUTE:02d} IST. Ending tracker cleanly.", flush=True)
            break

        try:
            quotes = fetch_upstox_quotes_batch(keys)
            q = quotes.get(stock["symbol"])
            if q and q["price"] > 0:
                ltp = q["price"]
                uc_lim = float(q.get("uc_limit") or stock.get("uc_limit") or 0.0)
                msgs = apply_stepped_trail_step(stock, ltp, uc_lim, now.strftime("%I:%M %p IST"))
                if msgs:
                    for m in msgs:
                        send_telegram(m)
                    save_state(state)
                    git_sync_records(f"S3 trail update {stock['symbol']} {now.strftime('%H:%M IST')}")
                    if stock.get("exited"):
                        print(f"[S3] Trade closed via {stock['exit_stage']} at ₹{ltp}. Exiting cleanly.", flush=True)
                        break
                else:
                    entry_px = float(stock["alert_price"])
                    live_pct = round(((ltp - entry_px) / entry_px) * 100.0, 2)
                    print(
                        f"[S3 {now.strftime('%H:%M:%S')}] Track {stock['symbol']}: ₹{ltp} ({live_pct:+.2f}%) "
                        f"| Active SL ₹{stock['active_sl_price']} ({stock['sl_stage']})",
                        flush=True,
                    )
        except Exception as e:
            print(f"[S3] Tracker warning: {e}", flush=True)

        time.sleep(TRACK_POLL_INTERVAL_SEC)


def run_s3_live_session():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    print(f"[S3 {now.strftime('%H:%M:%S')}] Starting S3 DAILY DNA + CAPITAL-PROTECTION SCANNER (v1.0)...", flush=True)

    existing = load_today_state()
    if existing and existing.get("alerts_sent", 0) >= MAX_ALERTS_PER_DAY:
        print(f"[S3 {now.strftime('%H:%M:%S')}] Today's S3 pick already fired. Resuming stepped-SL tracker...", flush=True)
        track_s3_alert_loop(existing)
        return

    # Hard cutoff: never fire stale afternoon alerts if GitHub delays a morning cron
    hard_cutoff = now.replace(hour=HARD_CUTOFF_HOUR, minute=HARD_CUTOFF_MINUTE, second=0, microsecond=0)
    if now >= hard_cutoff:
        print(
            f"[S3 {now.strftime('%H:%M:%S')}] Past {HARD_CUTOFF_HOUR:02d}:{HARD_CUTOFF_MINUTE:02d} IST hard cutoff "
            "with 0 S3 alerts fired. Exiting cleanly.",
            flush=True,
        )
        return

    universe = load_mid_smallcap_universe()
    all_keys = [v["instrument_key"] for v in universe.values()]
    if not all_keys:
        raise RuntimeError("[S3] Empty Mid/Small-Cap universe.")

    wait_until_time(SCAN_START_HOUR, SCAN_START_MINUTE, SCAN_START_SECOND, "S3 9:20–1:30 Daily DNA scan")

    scan_deadline = now_ist().replace(hour=SCAN_END_HOUR, minute=SCAN_END_MINUTE, second=SCAN_END_SECOND, microsecond=0)
    hist_cache: dict[str, dict | None] = {}
    latest_evaluated: list[dict] = []
    scan_num = 0

    while True:
        loop_now = now_ist()
        if loop_now > scan_deadline and scan_num > 0:
            break
        scan_num += 1
        t0 = time.time()

        # Broad Market Safety Guard
        nifty_pct = fetch_nifty50_change_pct()
        if nifty_pct is not None and nifty_pct < MIN_NIFTY50_PCT:
            print(
                f"[S3 {loop_now.strftime('%H:%M:%S')}] Scan #{scan_num}: Market Guard PAUSED "
                f"(Nifty 50 {nifty_pct:+.2f}% < {MIN_NIFTY50_PCT:+.2f}%).",
                flush=True,
            )
        else:
            quotes = fetch_upstox_quotes_batch(all_keys)
            hits, evaluated = evaluate_s3_snapshot(universe, quotes, loop_now, hist_cache)
            elapsed = round(time.time() - t0, 1)

            if evaluated:
                latest_evaluated = evaluated

            n_str = f"{nifty_pct:+.2f}%" if nifty_pct is not None else "N/A"
            print(
                f"[S3 {loop_now.strftime('%H:%M:%S')}] Scan #{scan_num} ({elapsed}s, Nifty={n_str}): "
                f"quotes={len(quotes)} | finalists={len(evaluated)} | QUALIFIED={len(hits)}",
                flush=True,
            )

            if hits:
                top_pick = hits[0]
                alerted_stock = _fire_s3_alert(top_pick, loop_now, nifty_pct)

                save_rows = [top_pick] + [r for r in evaluated[:19] if r["symbol"] != top_pick["symbol"]]
                append_csv_rows(UNIVERSE_LOG_CSV, S3_UNIVERSE_HEADERS, _build_universe_rows(save_rows, loop_now))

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
                git_sync_records(f"S3 Daily DNA Pick {top_pick['symbol']} ({today_str})")
                track_s3_alert_loop(state)
                return

        if now_ist() >= scan_deadline:
            break

        sleep_for = max(5.0, SCAN_POLL_INTERVAL_SEC - (time.time() - t0))
        remaining = (scan_deadline - now_ist()).total_seconds()
        if remaining <= 0:
            break
        time.sleep(min(sleep_for, remaining))

    # Window closed at 1:30 PM IST with 0 alerts
    end_now = now_ist()
    if latest_evaluated:
        append_csv_rows(UNIVERSE_LOG_CSV, S3_UNIVERSE_HEADERS, _build_universe_rows(latest_evaluated[:20], end_now))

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
            f"• *{r['symbol']}* ₹{r['ltp']} (+{r['gain_pct']}%) | Vol {r['vol_surge_x']}x | ₹{r['live_turnover_cr']} Cr | DNA `{r['dna_tags']}` | _{r['block_reason']}_"
            for r in latest_evaluated[:3]
        )
        send_telegram(
            f"ℹ️ *[S3] 9:20–1:30 SCAN COMPLETE ({today_str})*\n"
            f"0 stocks cleared all S3 DNA + order-book + market safety rules today.\n\n*Closest Finalists:*\n{top3}"
        )
    else:
        send_telegram(
            f"ℹ️ *[S3] 9:20–1:30 SCAN COMPLETE ({today_str})*\n"
            f"0 mid/small-cap stocks (>₹50) cleared ₹3 Cr + 2.0x Bid/Ask + 3–7.5% early entry today."
        )

    git_sync_records(f"S3 scan complete ({today_str}, 0 alerts)")


# ==============================================================================
# S3 EOD AUDIT (3:54 PM IST)
# ==============================================================================
def run_s3_audit():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    state = load_today_state()
    if not state or not state.get("stocks"):
        print("[S3] No S3 stocks recorded today for EOD audit.", flush=True)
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
        eod_prices[sym] = (day_high, day_close, meta.get("exit_stage", "OPEN"), meta.get("exit_price", 0.0), meta.get("exit_pnl_pct", 0.0))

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
            "dna_tags": meta.get("dna_tags", ""),
            "s3_dna_score": meta["s3_dna_score"],
            "day_high": day_high,
            "day_close": day_close,
            "gain_from_capture_to_high_pct": gh,
            "gain_from_capture_to_close_pct": gc,
            "alerted": bool(meta.get("alerted_today")),
            "exit_stage": meta.get("exit_stage", ""),
            "exit_pnl_pct": meta.get("exit_pnl_pct", ""),
        })
        if gh >= 3.0:
            winners.append((sym, gh, gc, bool(meta.get("alerted_today"))))

    append_csv_rows(AUDIT_LOG_CSV, S3_AUDIT_HEADERS, audit_rows)

    alert_outcomes = []
    if os.path.exists(ALERTS_LOG_CSV):
        with open(ALERTS_LOG_CSV, "r", encoding="utf-8") as f:
            all_rows = list(csv.DictReader(f))
        updated = False
        for row in all_rows:
            if row.get("date") == today_str and row.get("status") == "PENDING_EOD":
                sym = row["symbol"]
                if sym in eod_prices:
                    h, c, ex_stage, ex_px, ex_pnl = eod_prices[sym]
                    apx = float(row["alert_price"])
                    max_g = round(((h - apx) / apx) * 100.0, 2)
                    close_pnl = round(((c - apx) / apx) * 100.0, 2)
                    effective_pnl = float(ex_pnl) if ex_stage != "OPEN" else close_pnl
                    status = (
                        "PROFIT_TRAILED" if ex_stage == "PROFIT_TRAIL_EXIT"
                        else ("BREAKEVEN_SAVED" if ex_stage == "BREAKEVEN_EXIT"
                        else ("INITIAL_SL_LOSS" if ex_stage == "INITIAL_SL_HIT"
                        else ("GREEN_CLOSE" if close_pnl > 0 else "LOSS")))
                    )
                    row["eod_high"] = h
                    row["eod_close"] = c
                    row["max_gain_from_alert_pct"] = max_g
                    row["close_pnl_from_alert_pct"] = close_pnl
                    row["exit_stage"] = ex_stage
                    row["exit_price"] = ex_px if ex_stage != "OPEN" else c
                    row["exit_pnl_pct"] = effective_pnl
                    row["status"] = status
                    alert_outcomes.append((sym, apx, max_g, close_pnl, ex_stage, effective_pnl, status))
                    updated = True
        if updated:
            with open(ALERTS_LOG_CSV, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=S3_ALERTS_HEADERS)
                writer.writeheader()
                writer.writerows(all_rows)

    lines = [f"📊 *[S3] DAILY DNA SCANNER — EOD AUDIT ({today_str})*\n"]
    if alert_outcomes:
        lines.append("*Live [S3] Trade Verified:*")
        for sym, apx, mg, cpnl, ex_st, eff, st in alert_outcomes:
            lines.append(
                f"• *{sym}* @ ₹{apx}: Peak +{mg}% | Close {cpnl:+.2f}% | "
                f"Trail Result: *{eff:+.2f}%* ({st.replace('_', ' ')})"
            )
        lines.append("")
    else:
        lines.append("_No [S3] alert fired today._\n")

    winners.sort(key=lambda x: x[1], reverse=True)
    if winners:
        lines.append("*[S3] Finalists Moving >= +3%:*")
        for sym, gh, gc, is_al in winners[:5]:
            tag = "✅ Alerted" if is_al else "⚪ Filtered"
            lines.append(f"• *{sym}*: High +{gh}% | Close {gc:+.2f}% ({tag})")
    else:
        lines.append(f"_0 of {len(audit_rows)} S3 finalists moved >= +3% after capture._")

    send_telegram("\n".join(lines))
    git_sync_records(f"S3 EOD Audit {today_str}")


# ==============================================================================
# HEALTH CHECK
# ==============================================================================
def run_s3_health_check():
    now = now_ist()
    has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip())
    has_upstox = bool(os.getenv("UPSTOX_ACCESS_TOKEN", "").strip())

    print(f"[{now.isoformat()}] S3 DAILY DNA + CAPITAL-PROTECTION SCANNER (v1.0) — Health Check:", flush=True)
    print(
        f"  - Entry Rules                : Gain {MIN_GAIN_PCT}-{MAX_GAIN_PCT}% | Gap <= {MAX_OPEN_GAP_PCT}% | "
        f"Vol >= {MIN_VOL_SURGE_RATIO}x | Money >= ₹{MIN_LIVE_TURNOVER_CR}Cr | B/A >= {MIN_BID_ASK_RATIO}x | 9:20-1:30 IST",
        flush=True,
    )
    print(
        f"  - Protection & DNA           : Hard SL {INITIAL_STOP_PCT}% -> BE @{BREAKEVEN_TRIGGER_PCT}% -> "
        f"+1.5% @{PROFIT_LOCK_TRIGGER_PCT}% -> Trail @{TRAIL_TRIGGER_PCT}% | Nifty50 >= {MIN_NIFTY50_PCT}% | Pre-UC DNA={REQUIRE_PRE_UC_DNA}",
        flush=True,
    )
    print(f"  - Isolation from S1 & S2     : State={STATE_FILE} | CSVs=records/s3_*.csv (S1 & S2 untouched)", flush=True)
    print(f"  - Telegram Secrets Present   : {has_tg}", flush=True)
    print(f"  - Upstox Token Present       : {has_upstox}", flush=True)

    universe = load_mid_smallcap_universe()
    print(f"  - Mid/Small-Cap Universe OK  : {len(universe)} NSE_EQ stocks (>₹50, no ETFs/MONQ50, no Large Caps)", flush=True)

    if has_upstox and universe:
        n50 = fetch_nifty50_change_pct()
        print(f"  - Nifty 50 Market Guard Test : {n50 if n50 is not None else 'N/A'}%", flush=True)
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
            dna = compute_pre_uc_dna(hist, q["prev_close"]) if hist else None
            print(f"  - Upstox V3 DNA Candle Test  : {len(hist)} bars | DNA={dna['dna_tags'] if dna else 'N/A'}", flush=True)
        else:
            print("  - Upstox Quote Test WARNING  : 0 quotes returned (refresh UPSTOX_ACCESS_TOKEN!)", flush=True)


def run_auto_by_ist():
    now = now_ist()
    mins = now.hour * 60 + now.minute
    if mins >= 15 * 60 + 30:
        run_s3_audit()
    else:
        run_s3_live_session()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["auto", "live", "audit", "check"], default="auto")
    args = parser.parse_args()

    if args.mode == "auto":
        run_auto_by_ist()
    elif args.mode == "live":
        run_s3_live_session()
    elif args.mode == "audit":
        run_s3_audit()
    else:
        run_s3_health_check()
