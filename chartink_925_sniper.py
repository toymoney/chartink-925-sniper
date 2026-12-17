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
# CONFIGURATION — UPSTOX 915-930 DIRECT UC SCANNER (v8.0 — ZERO CHARTINK DELAY)
# ==============================================================================
IST = timezone(timedelta(hours=5, minutes=30))

UPSTOX_NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
UPSTOX_QUOTE_URL = "https://api.upstox.com/v2/market-quote/quotes"
UPSTOX_HIST_V3_URL = "https://api.upstox.com/v3/historical-candle/{ikey}/days/1/{to_date}/{from_date}"
UPSTOX_HIST_V2_URL = "https://api.upstox.com/v2/historical-candle/{ikey}/day/{to_date}/{from_date}"
UPSTOX_INTRADAY_V3_URL = "https://api.upstox.com/v3/historical-candle/intraday/{ikey}/minutes/1"
UPSTOX_INTRADAY_V2_URL = "https://api.upstox.com/v2/historical-candle/intraday/{ikey}/1minute"

NIFTY100_CSV_URLS = [
    "https://www.niftyindices.com/IndexConstituent/ind_nifty100list.csv",
    "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv",
]

STATE_FILE = "morning_925_watchlist.json"
RECORDS_DIR = "records"
ALERTS_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_alerts_log.csv")
AUDIT_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_audit.csv")
UNIVERSE_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_universe.csv")

# Upstox Batching (250 keys/request keeps GET URL <6 KB; scans ~2,200 NSE stocks in ~9 calls / ~2.5s)
UPSTOX_BATCH_SIZE = 250
UPSTOX_BATCH_DELAY_SEC = 0.12

# Universe Filter: Midcap & Smallcap ONLY (Price > ₹50, No ETF, No Large Cap)
MIN_PRICE = 50.0                 # Strictly > ₹50 as requested
ETF_SYMBOL_PATTERNS = (
    "BEES", "IETF", "ETF", "GOLD", "SILVER", "LIQUID", "NIFTY", "SENSEX",
    "GILT", "BOND", "SDL", "CPSE", "BHARAT22", "MAFANG", "MON100", "NEXT50",
    "MID150", "SMALL250", "ITBEES", "BANKBEES", "PSUBNK", "PHARMABEES",
    "MOM100", "LOWVOL", "ALPHA", "NV20", "CONSUMBEES", "INFRABEES", "REIT", "INVIT",
)
ETF_NAME_KEYWORDS = (
    "ETF", "EXCHANGE TRADED", "MUTUAL FUND", "INDEX FUND", "LIQUID",
    "SOVEREIGN GOLD", "GOLD FUND", "SILVER FUND", "REIT", "INVIT",
    "TREASURY", "BHARAT BOND", "NIFTY ", "SENSEX ",
)

# Built-in Nifty 100 Large-Cap Exclusion Fallback (merged with live Nifty 100 CSV)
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
# EXISTING UC SCANNER FILTERS (9:15 AM – 9:30 AM IST DIRECT ENGINE)
# ==============================================================================
SCAN_START_HOUR = 9
SCAN_START_MINUTE = 15
SCAN_START_SECOND = 30           # Wait 30s after 9:15 open so Open/ATP/Book settle cleanly
SCAN_END_HOUR = 9
SCAN_END_MINUTE = 30
SCAN_END_SECOND = 0
SCAN_POLL_INTERVAL_SEC = 25      # Scan all ~2,100 Mid/Small-cap stocks every 25 seconds

# Price, Gap & Supply Guardrails
MAX_OPEN_GAP_PCT = 6.0           # Skip huge gap-ups (>6%)
MIN_GAIN_PCT = 2.0               # Up at least +2.0% from official NSE prev_close
MAX_GAIN_PCT = 11.0              # Catch early before UC lock
MIN_CLV = 0.85                   # Pinned in top 15% of day's range (no fading)
MAX_AVG_TURNOVER_20D_CR = 5.0    # Thin-float UC supply cap (keeps HPL/HLEGLAS/TNPETRO, kills heavy fades)
MIN_TODAY_TURNOVER_CR = 0.50     # Minimum ₹50L live traded value so dead ticks never trigger
MAX_5D_RETURN_PCT = 15.0         # Block exhausted 5-day chases (KOLTEPATIL +17%, SUYOG +17%)

# Opening Volume Velocity (time-paced early so 9:17 AM rockets fire BEFORE locking at UC)
MIN_VOL_RATIO_BEFORE_920 = 0.50  # 9:15–9:20 AM: >= 0.50x full-day avg in first 5 mins!
MIN_VOL_RATIO_920_TO_925 = 0.75  # 9:20–9:25 AM: >= 0.75x full-day avg
MIN_VOL_RATIO_FROM_925 = 1.00    # 9:25–9:30 AM: >= 1.00x full-day avg (exact existing rule)

# Gap-Exhaustion Guard (Order-book-aware: bypasses >10x vol cap if Bid/Ask >= 2.0x and LTP > ATP)
GAP_EXHAUSTION_MIN_GAP = 3.0
GAP_EXHAUSTION_MAX_GAIN = 8.5
GAP_EXHAUSTION_MAX_VOL = 10.0

# Live Upstox Order-Book Microstructure Guardrails
MIN_LTP_VS_ATP_PCT = 0.0         # LTP >= ATP (VWAP) — buyers paying above average cost
MIN_BID_ASK_RATIO = 1.50         # Total buy qty >= 1.50x total sell qty
MIN_BID_DEPTH_VS_20D = 0.25      # Live total_buy_qty >= 25% of 20D avg daily shares
MIN_ROOM_TO_UC_PCT = 5.0         # At least 5% room left to Upper Circuit (skips 5% band & locked stocks)

# Strictly 1 Alert Per Day + Post-Alert Target/SL Tracking
MAX_ALERTS_PER_DAY = 1           # Once ANY 1 stock meets all criteria, alert immediately & stop scanning
TARGET_MILESTONE_PCT = 5.0       # +5.0% target from live alert_price
STOP_INVALIDATION_PCT = -2.5     # -2.5% stop-loss from live alert_price
TRACK_POLL_INTERVAL_SEC = 120    # Track alerted stock every 2 minutes
LIVE_TRACK_END_HOUR = 14
LIVE_TRACK_END_MINUTE = 40       # Clean exit by 2:40 PM IST (safely under 360m limit even from 8:55 AM)

ALERTS_HEADERS = [
    "date", "time_ist", "stage", "rank_tag", "symbol", "prev_close", "day_open",
    "open_gap_pct", "high_925", "alert_price", "gain_pct", "vol10m_ratio",
    "buy_sell_ratio_20d", "candle_15m_vel", "day_vol_mult", "intraday_clv", "avg20d_cr",
    "atp", "ltp_vs_atp_pct", "total_buy_qty", "total_sell_qty", "bid_ask_ratio",
    "bid_depth_vs_20d", "ask_delta_pct", "uc_limit", "room_to_uc_pct", "float_shares",
    "float_traded_pct", "ret_5d_pct", "dist_52w_high_pct", "uc_score",
    "eod_high", "eod_close", "max_gain_from_alert_pct",
    "close_pnl_from_alert_pct", "status",
]

AUDIT_HEADERS = [
    "date", "symbol", "prev_close", "price_925", "high_925",
    "vol10m_ratio", "buy_sell_ratio_20d", "avg20d_cr", "atp", "ltp_vs_atp_pct",
    "bid_ask_ratio", "bid_depth_vs_20d", "float_traded_pct", "ret_5d_pct",
    "dist_52w_high_pct", "room_to_uc_pct", "uc_score", "day_high", "day_close",
    "gain_from_925_to_high_pct", "gain_from_925_to_close_pct",
    "alerted_stage",
]

UNIVERSE_HEADERS = [
    "date", "captured_time_ist", "symbol", "prev_close", "day_open",
    "open_gap_pct", "price_925", "high_925", "vol10m_ratio", "buy_sell_ratio_20d",
    "avg20d_cr", "atp", "ltp_vs_atp_pct", "total_buy_qty", "total_sell_qty",
    "bid_ask_ratio", "bid_depth_vs_20d", "uc_limit", "room_to_uc_pct",
    "float_shares", "float_traded_pct", "ret_5d_pct", "dist_52w_high_pct",
    "uc_score", "passed_step1",
]


# ==============================================================================
# UTILITY HELPERS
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
                existing_fields = reader.fieldnames or []
                if existing_fields != headers:
                    existing_rows = list(reader)
                    with open(filepath, "w", newline="", encoding="utf-8") as wf:
                        writer = csv.DictWriter(wf, fieldnames=headers, extrasaction="ignore")
                        writer.writeheader()
                        for r in existing_rows:
                            writer.writerow(r)
        except Exception as e:
            print(f"CSV schema migration warning for {filepath}: {e}", flush=True)

    file_exists = os.path.exists(filepath) and os.path.getsize(filepath) > 0
    with open(filepath, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        if not file_exists:
            writer.writeheader()
        for row in rows:
            writer.writerow(row)


def git_sync_records(msg: str):
    """Commits watchlist & CSV records when running in GitHub Actions (with safe rebase retry)."""
    if os.getenv("GITHUB_ACTIONS", "").lower() != "true":
        return
    try:
        subprocess.run(["git", "config", "user.name", "github-actions[bot]"], check=False)
        subprocess.run(["git", "config", "user.email", "github-actions[bot]@users.noreply.github.com"], check=False)
        subprocess.run(["git", "add", STATE_FILE, RECORDS_DIR], check=False)
        diff = subprocess.run(["git", "diff", "--staged", "--quiet"])
        if diff.returncode == 0:
            return
        subprocess.run(["git", "commit", "-m", msg], check=False)
        for attempt in range(1, 4):
            push_res = subprocess.run(["git", "push"], capture_output=True, text=True)
            if push_res.returncode == 0:
                return
            print(f"Git push attempt {attempt} retrying after pull --rebase...", flush=True)
            subprocess.run(["git", "pull", "--rebase", "--autostash"], check=False)
            time.sleep(2)
    except Exception as e:
        print(f"Git sync skipped: {e}", flush=True)


def send_telegram(message: str):
    """Sends Telegram alert if secrets are configured; always prints to console."""
    print("\n" + message + "\n", flush=True)
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("Note: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set.", flush=True)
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
            print(f"Telegram API error {r.status_code}: {r.text}", flush=True)
        else:
            res = r.json().get("result", {})
            chat_info = res.get("chat", {})
            print(
                f"Telegram delivered OK -> msg_id={res.get('message_id')} "
                f"chat={chat_info.get('username') or chat_info.get('title') or chat_info.get('id')}",
                flush=True,
            )
    except Exception as e:
        print(f"Telegram error: {e}", flush=True)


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
            f"[{now.strftime('%H:%M:%S')}] Runner ready early. "
            f"Waiting {int(wait_secs)}s until {target.strftime('%H:%M:%S IST')} ({reason})...",
            flush=True,
        )
        while True:
            rem = (target - now_ist()).total_seconds()
            if rem <= 0:
                break
            time.sleep(min(15, rem))
        print(f"[{now_ist().strftime('%H:%M:%S')}] Reached {target.strftime('%H:%M:%S IST')}! Starting {reason}.", flush=True)


# ==============================================================================
# UNIVERSE BUILDER: ALL NSE MID & SMALL CAPS (NO ETF, NO LARGE CAP)
# ==============================================================================
def fetch_nifty100_largecaps() -> set[str]:
    """Loads Nifty 100 Large-Cap symbols (live CSV merged with built-in fallback)."""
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
                    print(f"Loaded live Nifty 100 Large-Cap exclusion list ({added} symbols).", flush=True)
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
    """
    Loads all NSE_EQ (EQ series) Mid & Small Cap stocks directly from Upstox's
    official CloudFront master (NSE.json.gz), excluding ETFs and Nifty 100 Large Caps.
    Returns {symbol: {"symbol": sym, "instrument_key": "NSE_EQ|...", "isin": ..., "name": ...}}.
    """
    largecaps = fetch_nifty100_largecaps()
    r = requests.get(
        UPSTOX_NSE_INSTRUMENTS_URL,
        headers={"User-Agent": "Mozilla/5.0"},
        timeout=30,
    )
    r.raise_for_status()
    raw_bytes = gzip.decompress(r.content) if r.content[:2] == b"\x1f\x8b" else r.content
    items = json.loads(raw_bytes.decode("utf-8"))

    universe: dict[str, dict] = {}
    excluded_etf = 0
    excluded_lc = 0

    for item in items:
        if item.get("segment") != "NSE_EQ":
            continue
        itype = str(item.get("instrument_type", "")).upper().strip()
        # Keep regular EQ series only (skips BE/BZ surveillance, SME SM/ST, debt/bonds)
        if itype != "EQ":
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

        isin = ikey.split("|", 1)[1].strip()
        universe[sym] = {
            "symbol": sym,
            "instrument_key": ikey,
            "isin": isin,
            "name": name,
        }

    print(
        f"Upstox NSE Mid/Small-Cap universe ready: {len(universe)} EQ stocks "
        f"(excluded {excluded_lc} Large Caps, {excluded_etf} ETFs/Funds).",
        flush=True,
    )
    return universe


# ==============================================================================
# UPSTOX DIRECT MARKET DATA & CANDLE APIS (100% UPSTOX, ZERO YFINANCE)
# ==============================================================================
def upstox_headers() -> dict[str, str]:
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Missing UPSTOX_ACCESS_TOKEN secret.")
    return {
        "Accept": "application/json",
        "Authorization": f"Bearer {token}",
    }


def fetch_upstox_quotes_batch(instrument_keys: list[str]) -> dict[str, dict]:
    """
    Fetches live Full Market Quotes (LTP, official prev_close, OHLC, Volume, ATP,
    total_buy_quantity, total_sell_quantity, upper_circuit_limit) in batches of 250.
    Retries gracefully on HTTP 429.
    """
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
                    wait_s = 2.0 * (attempt + 1)
                    print(f"Upstox 429 throttle on batch {i//UPSTOX_BATCH_SIZE + 1} — backing off {wait_s}s...", flush=True)
                    time.sleep(wait_s)
                    continue
                if resp.status_code == 401:
                    raise RuntimeError("Upstox API HTTP 401 Unauthorized — refresh UPSTOX_ACCESS_TOKEN secret!")
                if resp.status_code != 200:
                    print(f"Upstox Quote HTTP {resp.status_code}: {resp.text[:160]}", flush=True)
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
                        "lc_limit": float(q.get("lower_circuit_limit") or 0.0),
                    }
                break
            except RuntimeError:
                raise
            except Exception as e:
                print(f"Upstox batch error: {e}", flush=True)
                time.sleep(1.0)
        time.sleep(UPSTOX_BATCH_DELAY_SEC)

    return result


def fetch_upstox_daily_history(instrument_key: str, today_str: str) -> list[list]:
    """
    Fetches ~1 year of daily candles via Upstox V3 Historical Candle API (v2 fallback).
    Returns candles sorted oldest -> newest: [timestamp, open, high, low, close, volume, oi],
    excluding today's partial bar so only completed historical days are used.
    """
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
                    hist = [c for c in candles if str(c[0])[:10] != today_str]
                    return hist
        except Exception:
            continue
    return []


def fetch_upstox_intraday_1m(instrument_key: str) -> list[list]:
    """
    Fetches today's 1-minute intraday candles via Upstox V3 Intraday API (v2 fallback).
    Returns candles sorted oldest -> newest: [timestamp, open, high, low, close, volume, oi].
    """
    headers = upstox_headers()
    encoded_key = url_quote(instrument_key, safe="")
    urls = [
        UPSTOX_INTRADAY_V3_URL.format(ikey=encoded_key),
        UPSTOX_INTRADAY_V2_URL.format(ikey=encoded_key),
    ]
    for url in urls:
        try:
            r = requests.get(url, headers=headers, timeout=10)
            if r.status_code == 429:
                time.sleep(1.5)
                r = requests.get(url, headers=headers, timeout=10)
            if r.status_code == 200:
                candles = (r.json().get("data") or {}).get("candles") or []
                if candles:
                    candles.sort(key=lambda c: str(c[0]))
                    return candles
        except Exception:
            continue
    return []


# ==============================================================================
# CHARTINK "INTRADAY BUYING" LOGIC + EXISTING MICROSTRUCTURE FILTERS IN PYTHON
# ==============================================================================
def aggregate_1m_to_5m(candles_1m: list[list]) -> list[dict]:
    """Aggregates sorted 1-minute Upstox candles into 5-minute OHLCV bars."""
    buckets: dict[str, dict] = {}
    for c in candles_1m:
        ts = str(c[0])
        m = re.search(r"T(\d{2}):(\d{2})", ts)
        if not m:
            continue
        hh, mm = int(m.group(1)), int(m.group(2))
        b_min = (mm // 5) * 5
        b_key = f"{hh:02d}:{b_min:02d}"
        o, h, l, cl, v = float(c[1]), float(c[2]), float(c[3]), float(c[4]), float(c[5])
        if b_key not in buckets:
            buckets[b_key] = {"bucket": b_key, "open": o, "high": h, "low": l, "close": cl, "volume": v}
        else:
            b = buckets[b_key]
            b["high"] = max(b["high"], h)
            b["low"] = min(b["low"], l)
            b["close"] = cl
            b["volume"] += v
    return [buckets[k] for k in sorted(buckets.keys())]


def check_chartink_intraday_buying(
    candles_1m: list[list],
    live_ltp: float,
    day_open: float,
    snap_history: list[tuple[float, int]],
) -> tuple[bool, str]:
    """
    Replicates Chartink's 'Intraday Buying seen in the past 15 minutes' directly on Upstox data:
      - If >= 3 five-minute bars exist (9:25–9:30 AM):
          Exact Chartink 15m buying momentum: rising 5m closes (C[0] > C[-1] > C[-2] or live_ltp > C[-1] > C[-2])
          with active buying volume (latest/prev bar volume expanding or sustained).
      - During 9:15–9:24 AM (before 3 five-minute bars close):
          1-minute buying momentum: >= 2 rising green 1m bars, live_ltp > day_open,
          and price stepping up with active volume.
      - Fallback in the opening 1-2 minutes: live 25-second snapshot progression.
    """
    if live_ltp <= day_open:
        return False, "LTP<=Open"

    bars_5m = aggregate_1m_to_5m(candles_1m)
    if len(bars_5m) >= 3:
        b2, b1, b0 = bars_5m[-3], bars_5m[-2], bars_5m[-1]
        c0 = max(b0["close"], live_ltp)
        rising_5m = (c0 > b1["close"]) and (b1["close"] > b2["close"])
        green_5m = (c0 >= b0["open"]) and (b1["close"] >= b1["open"])
        vol_ok = (b1["volume"] > b2["volume"]) or (b0["volume"] >= 0.5 * b1["volume"])
        if (rising_5m or green_5m) and vol_ok:
            return True, f"5m_buying({b2['close']:.1f}->{b1['close']:.1f}->{c0:.1f})"
        return False, f"5m_not_rising({b2['close']:.1f},{b1['close']:.1f},{c0:.1f})"

    if len(candles_1m) >= 3:
        c2, c1, c0 = candles_1m[-3], candles_1m[-2], candles_1m[-1]
        cl2, cl1, cl0 = float(c2[4]), float(c1[4]), max(float(c0[4]), live_ltp)
        green_cnt = sum(1 for bar in (c2, c1, c0) if float(bar[4]) >= float(bar[1]))
        rising_1m = (cl0 > cl2) and (cl0 >= cl1 * 0.997)
        vol_active = (float(c0[5]) + float(c1[5])) > 0
        if rising_1m and green_cnt >= 2 and vol_active:
            return True, f"1m_buying({cl2:.1f}->{cl1:.1f}->{cl0:.1f})"
        return False, f"1m_not_rising({cl2:.1f},{cl1:.1f},{cl0:.1f})"

    if len(snap_history) >= 2:
        prev_px, prev_vol = snap_history[-2]
        curr_px, curr_vol = snap_history[-1]
        if curr_px >= prev_px and curr_vol > prev_vol:
            return True, f"tick_buying({prev_px:.1f}->{curr_px:.1f})"
        return False, "tick_flat_or_fading"

    return True, "opening_ignition"


def compute_history_metrics(hist_candles: list[list], prev_close: float) -> dict | None:
    """Computes 20D avg vol, 20D turnover (Cr), 20D buy/sell ratio, 5D return, and 52W high from Upstox daily candles."""
    if len(hist_candles) < 20 or prev_close <= 0:
        return None

    last_20 = hist_candles[-20:]
    vols_20 = [float(c[5]) for c in last_20 if float(c[5]) > 0]
    if not vols_20:
        return None
    avg_vol_20d = sum(float(c[5]) for c in last_20) / 20.0
    if avg_vol_20d <= 0:
        return None

    avg20d_cr = round((avg_vol_20d * prev_close) / 1e7, 2)

    buy_v, sell_v = 0.0, 0.0
    for c in last_20:
        op, hi, lo, cl, vol = float(c[1]), float(c[2]), float(c[3]), float(c[4]), float(c[5])
        if vol <= 0:
            continue
        clv = ((cl - lo) / (hi - lo)) if hi > lo else 0.5
        if cl >= op and clv >= 0.50:
            buy_v += vol
        else:
            sell_v += vol
    buy_sell_ratio_20d = round(buy_v / sell_v, 2) if sell_v > 0 else (99.0 if buy_v > 0 else 1.0)

    close_5d_ago = float(hist_candles[-6][4]) if len(hist_candles) >= 6 else float(hist_candles[0][4])
    ret_5d_pct = round(((prev_close - close_5d_ago) / close_5d_ago) * 100.0, 2) if close_5d_ago > 0 else 0.0
    high_52w = max(float(c[2]) for c in hist_candles[-252:])

    return {
        "avg_vol_20d": avg_vol_20d,
        "avg20d_cr": avg20d_cr,
        "buy_sell_ratio_20d": buy_sell_ratio_20d,
        "ret_5d_pct": ret_5d_pct,
        "high_52w": high_52w,
    }


def required_min_vol_ratio(now: datetime) -> float:
    """Time-paced volume threshold between 9:15 and 9:30 AM IST."""
    mins = now.hour * 60 + now.minute
    if mins < 9 * 60 + 20:
        return MIN_VOL_RATIO_BEFORE_920
    if mins < 9 * 60 + 25:
        return MIN_VOL_RATIO_920_TO_925
    return MIN_VOL_RATIO_FROM_925


def compute_uc_conviction_score(
    vol_ratio: float,
    clv_now: float,
    ret_5d_pct: float,
    dist_52w_high_pct: float,
    ltp_vs_atp_pct: float,
    bid_ask_ratio: float,
    bid_depth_vs_20d: float,
    room_to_uc_pct: float,
    buy_sell_ratio_20d: float,
) -> float:
    """Ranks qualifying UC setups so the strongest order-book + supply-vacuum candidate wins #1."""
    score = 0.0
    if ltp_vs_atp_pct >= 0.0:
        score += min(ltp_vs_atp_pct, 5.0) * 4.0
        if clv_now >= 0.75:
            score += min(bid_ask_ratio, 5.0) * 6.0
            score += min(bid_depth_vs_20d, 2.0) * 5.0
    else:
        score -= 15.0

    score += min(vol_ratio, 4.0) * 5.0
    score += max(0.0, (clv_now - 0.65)) * 20.0
    score += min(max(buy_sell_ratio_20d - 1.0, 0.0), 2.0) * 4.0

    if ret_5d_pct <= 8.0:
        score += 10.0
    elif ret_5d_pct > 15.0:
        score -= 12.0

    if dist_52w_high_pct >= 15.0:
        score += 8.0
    elif dist_52w_high_pct < 6.0:
        score -= 8.0

    if room_to_uc_pct >= 8.0:
        score += 6.0

    return round(score, 1)


def evaluate_live_snapshot(
    universe: dict[str, dict],
    quotes: dict[str, dict],
    now: datetime,
    hist_cache: dict[str, dict | None],
    snap_history_map: dict[str, list[tuple[float, int]]],
) -> tuple[list[dict], list[dict]]:
    """
    Two-stage Upstox Direct Scanner:
      Stage 1 (Fast Pass across all ~2,100 Mid/Small-Cap quotes in memory):
        Price > ₹50, Open Gap <= 6%, Gain 2%–11%, LTP > Open, LTP >= ATP,
        CLV >= 0.85, Bid/Ask >= 1.50x, Room to UC >= 5%, Today Turnover >= ₹0.5 Cr.
      Stage 2 (Deep Check via Upstox V3 Historical + Intraday Candles for Stage 1 finalists only):
        Avg 20D Turnover <= ₹5 Cr, Opening Vol Ratio >= paced threshold,
        Bid Depth >= 0.25x 20D avg vol, 5D Return <= 15%, Order-book-aware Gap-Exhaustion,
        and Chartink Intraday Buying candle confirmation.
    Returns (qualified_hits, stage1_diagnostics).
    """
    today_str = now.strftime("%Y-%m-%d")
    min_vol_req = required_min_vol_ratio(now)

    stage1_candidates = []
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

        if ltp <= MIN_PRICE or prev_c <= MIN_PRICE or op <= 0 or vol <= 0 or atp <= 0:
            continue

        hist_snaps = snap_history_map.setdefault(sym, [])
        hist_snaps.append((ltp, vol))
        if len(hist_snaps) > 12:
            del hist_snaps[:-12]

        open_gap_pct = round(((op - prev_c) / prev_c) * 100.0, 2)
        gain_pct = round(((ltp - prev_c) / prev_c) * 100.0, 2)
        ltp_vs_atp_pct = round(((ltp - atp) / atp) * 100.0, 2)
        clv_now = round((ltp - lo) / (hi - lo), 2) if hi > lo else 1.0
        bid_ask_ratio = round(buy_q / sell_q, 2) if sell_q > 0 else (99.0 if buy_q > 0 else 0.0)
        room_to_uc_pct = round(((uc - ltp) / ltp) * 100.0, 2) if uc > 0 else 0.0
        today_turnover_cr = (ltp * vol) / 1e7

        if open_gap_pct > MAX_OPEN_GAP_PCT:
            continue
        if not (MIN_GAIN_PCT <= gain_pct <= MAX_GAIN_PCT):
            continue
        if ltp <= op:
            continue
        if ltp_vs_atp_pct < MIN_LTP_VS_ATP_PCT:
            continue
        if clv_now < MIN_CLV:
            continue
        if bid_ask_ratio < MIN_BID_ASK_RATIO:
            continue
        if uc <= 0 or room_to_uc_pct < MIN_ROOM_TO_UC_PCT:
            continue
        if today_turnover_cr < MIN_TODAY_TURNOVER_CR:
            continue

        stage1_candidates.append({
            "symbol": sym,
            "instrument_key": universe[sym]["instrument_key"],
            "isin": universe[sym]["isin"],
            "prev_close": prev_c,
            "day_open": op,
            "open_gap_pct": open_gap_pct,
            "price_925": round(ltp, 2),
            "high_925": round(hi, 2),
            "low_925": round(lo, 2),
            "gain_pct": gain_pct,
            "intraday_clv": clv_now,
            "day_vol": vol,
            "atp": round(atp, 2),
            "ltp_vs_atp_pct": ltp_vs_atp_pct,
            "total_buy_qty": buy_q,
            "total_sell_qty": sell_q,
            "bid_ask_ratio": bid_ask_ratio,
            "uc_limit": round(uc, 2),
            "room_to_uc_pct": room_to_uc_pct,
            "today_turnover_cr": round(today_turnover_cr, 2),
        })

    stage1_candidates.sort(key=lambda x: (min(x["bid_ask_ratio"], 10.0) * x["gain_pct"]), reverse=True)
    finalists = stage1_candidates[:25]

    qualified_hits = []
    evaluated_rows = []

    for cand in finalists:
        sym = cand["symbol"]
        ikey = cand["instrument_key"]

        if sym not in hist_cache:
            hcandles = fetch_upstox_daily_history(ikey, today_str)
            hist_cache[sym] = compute_history_metrics(hcandles, cand["prev_close"])
            time.sleep(0.05)

        hmeta = hist_cache.get(sym)
        if not hmeta:
            continue

        avg_vol_20d = hmeta["avg_vol_20d"]
        avg20d_cr = hmeta["avg20d_cr"]
        buy_sell_20d = hmeta["buy_sell_ratio_20d"]
        ret_5d_pct = hmeta["ret_5d_pct"]
        high_52w = hmeta["high_52w"]

        vol_ratio = round(cand["day_vol"] / avg_vol_20d, 2)
        bid_depth_vs_20d = round(cand["total_buy_qty"] / avg_vol_20d, 2)
        dist_52w_high_pct = round(((high_52w - cand["price_925"]) / high_52w) * 100.0, 2) if high_52w > 0 else 0.0

        uc_score = compute_uc_conviction_score(
            vol_ratio=vol_ratio,
            clv_now=cand["intraday_clv"],
            ret_5d_pct=ret_5d_pct,
            dist_52w_high_pct=dist_52w_high_pct,
            ltp_vs_atp_pct=cand["ltp_vs_atp_pct"],
            bid_ask_ratio=cand["bid_ask_ratio"],
            bid_depth_vs_20d=bid_depth_vs_20d,
            room_to_uc_pct=cand["room_to_uc_pct"],
            buy_sell_ratio_20d=buy_sell_20d,
        )

        enriched = {
            **cand,
            "avg_vol_20d": int(avg_vol_20d),
            "avg20d_cr": avg20d_cr,
            "vol10m_ratio": vol_ratio,
            "day_vol_mult": vol_ratio,
            "buy_sell_ratio_20d": buy_sell_20d,
            "bid_depth_vs_20d": bid_depth_vs_20d,
            "ret_5d_pct": ret_5d_pct,
            "dist_52w_high_pct": dist_52w_high_pct,
            "uc_score": uc_score,
            "float_shares": 0,
            "float_traded_pct": 0.0,
        }

        reasons = []
        if avg20d_cr > MAX_AVG_TURNOVER_20D_CR:
            reasons.append(f"avg20d_cr={avg20d_cr}>{MAX_AVG_TURNOVER_20D_CR}")
        if vol_ratio < min_vol_req:
            reasons.append(f"vol={vol_ratio}x<{min_vol_req}x")
        if bid_depth_vs_20d < MIN_BID_DEPTH_VS_20D:
            reasons.append(f"depth={bid_depth_vs_20d}<{MIN_BID_DEPTH_VS_20D}")
        if ret_5d_pct > MAX_5D_RETURN_PCT:
            reasons.append(f"ret5d={ret_5d_pct}%>{MAX_5D_RETURN_PCT}%")

        strong_book_override = (cand["bid_ask_ratio"] >= 2.0 and cand["ltp_vs_atp_pct"] > 0.0)
        is_gap_exhausted = (
            cand["open_gap_pct"] >= GAP_EXHAUSTION_MIN_GAP
            and (
                cand["gain_pct"] > GAP_EXHAUSTION_MAX_GAIN
                or (vol_ratio > GAP_EXHAUSTION_MAX_VOL and not strong_book_override)
            )
        )
        if is_gap_exhausted:
            reasons.append("gap_exhausted")

        buying_note = ""
        if not reasons:
            c1m = fetch_upstox_intraday_1m(ikey)
            buying_ok, buying_note = check_chartink_intraday_buying(
                c1m, cand["price_925"], cand["day_open"], snap_history_map.get(sym, [])
            )
            if not buying_ok:
                reasons.append(buying_note)

        enriched["buying_note"] = buying_note
        enriched["block_reason"] = "; ".join(reasons)
        enriched["passed_step1"] = (avg20d_cr <= 120.0 and cand["open_gap_pct"] <= MAX_OPEN_GAP_PCT)
        evaluated_rows.append(enriched)

        if not reasons:
            qualified_hits.append(enriched)

    qualified_hits.sort(key=lambda x: (x["uc_score"], x["vol10m_ratio"]), reverse=True)
    evaluated_rows.sort(key=lambda x: x["uc_score"], reverse=True)
    return qualified_hits, evaluated_rows


# ==============================================================================
# MAIN LIVE SESSION: 9:15 AM – 9:30 AM DIRECT UPSTOX SCAN -> TOP 1 ALERT & TRACK
# ==============================================================================
def _build_universe_csv_rows(rows: list[dict], now: datetime) -> list[dict]:
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")
    out = []
    for r in rows:
        out.append({
            "date": today_str,
            "captured_time_ist": time_str,
            "symbol": r["symbol"],
            "prev_close": r["prev_close"],
            "day_open": r["day_open"],
            "open_gap_pct": r["open_gap_pct"],
            "price_925": r["price_925"],
            "high_925": r["high_925"],
            "vol10m_ratio": r["vol10m_ratio"],
            "buy_sell_ratio_20d": r["buy_sell_ratio_20d"],
            "avg20d_cr": r["avg20d_cr"],
            "atp": r["atp"],
            "ltp_vs_atp_pct": r["ltp_vs_atp_pct"],
            "total_buy_qty": r["total_buy_qty"],
            "total_sell_qty": r["total_sell_qty"],
            "bid_ask_ratio": r["bid_ask_ratio"],
            "bid_depth_vs_20d": r["bid_depth_vs_20d"],
            "uc_limit": r["uc_limit"],
            "room_to_uc_pct": r["room_to_uc_pct"],
            "float_shares": r.get("float_shares", 0),
            "float_traded_pct": r.get("float_traded_pct", 0.0),
            "ret_5d_pct": r["ret_5d_pct"],
            "dist_52w_high_pct": r["dist_52w_high_pct"],
            "uc_score": r["uc_score"],
            "passed_step1": r.get("passed_step1", True),
        })
    return out


def _fire_top1_alert(pick: dict, now: datetime) -> dict:
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")
    apx = pick["price_925"]
    t5 = round(apx * (1 + TARGET_MILESTONE_PCT / 100.0), 2)
    sl = round(apx * (1 + STOP_INVALIDATION_PCT / 100.0), 2)

    msg = (
        f"🏆 *UPSTOX DIRECT UC PICK ({now.strftime('%I:%M:%S %p IST')})*\n"
        f"*{pick['symbol']}* — Live *₹{apx}* (*+{pick['gain_pct']}%*) | Score: *{pick['uc_score']}*\n"
        f"• Vol Surge: *{pick['vol10m_ratio']}x* 20D avg | Avg Turnover: ₹{pick['avg20d_cr']} Cr | CLV: {pick['intraday_clv']}\n"
        f"• ATP: ₹{pick['atp']} ({pick['ltp_vs_atp_pct']:+.2f}%) | Bid/Ask: *{pick['bid_ask_ratio']}x* (Depth: {pick['bid_depth_vs_20d']}x 20D)\n"
        f"• UC Limit: ₹{pick['uc_limit']} (Room: *{pick['room_to_uc_pct']}%*) | 5D Base: {pick['ret_5d_pct']:+.1f}%\n"
        f"• Momentum: `{pick.get('buying_note', 'buying')}`\n"
        f"• +5% Target: *₹{t5}* | -2.5% Stop: *₹{sl}*"
    )
    send_telegram(msg)

    alert_row = {
        "date": today_str,
        "time_ist": time_str,
        "stage": "UPSTOX_915_930",
        "rank_tag": "TOP_1_UC_PICK",
        "symbol": pick["symbol"],
        "prev_close": pick["prev_close"],
        "day_open": pick["day_open"],
        "open_gap_pct": pick["open_gap_pct"],
        "high_925": pick["high_925"],
        "alert_price": apx,
        "gain_pct": pick["gain_pct"],
        "vol10m_ratio": pick["vol10m_ratio"],
        "buy_sell_ratio_20d": pick["buy_sell_ratio_20d"],
        "candle_15m_vel": "",
        "day_vol_mult": pick["day_vol_mult"],
        "intraday_clv": pick["intraday_clv"],
        "avg20d_cr": pick["avg20d_cr"],
        "atp": pick["atp"],
        "ltp_vs_atp_pct": pick["ltp_vs_atp_pct"],
        "total_buy_qty": pick["total_buy_qty"],
        "total_sell_qty": pick["total_sell_qty"],
        "bid_ask_ratio": pick["bid_ask_ratio"],
        "bid_depth_vs_20d": pick["bid_depth_vs_20d"],
        "ask_delta_pct": 0.0,
        "uc_limit": pick["uc_limit"],
        "room_to_uc_pct": pick["room_to_uc_pct"],
        "float_shares": 0,
        "float_traded_pct": 0.0,
        "ret_5d_pct": pick["ret_5d_pct"],
        "dist_52w_high_pct": pick["dist_52w_high_pct"],
        "uc_score": pick["uc_score"],
        "eod_high": "",
        "eod_close": "",
        "max_gain_from_alert_pct": "",
        "close_pnl_from_alert_pct": "",
        "status": "PENDING_EOD",
    }
    append_csv_rows(ALERTS_LOG_CSV, ALERTS_HEADERS, [alert_row])

    return {
        **pick,
        "alerted_today": True,
        "alerted_stage": "UPSTOX_915_930",
        "alert_price": apx,
        "alert_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "post_high": apx,
        "post_low": apx,
        "hit_5pct_notified": False,
        "hit_uc_notified": False,
        "stop_notified": False,
    }


def track_alerted_stock_loop(state: dict):
    """Lightweight live tracker for the single alerted stock (1 Upstox API call every 2 min)."""
    alerted = [s for s in state.get("stocks", []) if s.get("alerted_today")]
    if not alerted:
        print(f"[{now_ist().strftime('%H:%M:%S')}] No alerted stock to track. Exiting cleanly.", flush=True)
        return

    keys = [s["instrument_key"] for s in alerted if s.get("instrument_key")]
    print(
        f"[{now_ist().strftime('%H:%M:%S')}] Tracking alerted pick(s): {[s['symbol'] for s in alerted]} "
        f"until {LIVE_TRACK_END_HOUR:02d}:{LIVE_TRACK_END_MINUTE:02d} IST...",
        flush=True,
    )

    while True:
        now = now_ist()
        if (now.hour > LIVE_TRACK_END_HOUR) or (
            now.hour == LIVE_TRACK_END_HOUR and now.minute >= LIVE_TRACK_END_MINUTE
        ):
            print(f"[{now.strftime('%H:%M:%S')}] Reached {LIVE_TRACK_END_HOUR:02d}:{LIVE_TRACK_END_MINUTE:02d} IST. Ending tracker cleanly.", flush=True)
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
                        f"🚀 *UPPER CIRCUIT HIT ({now.strftime('%I:%M %p IST')})*\n"
                        f"• *{sym}* locked at ₹{ltp} (Entry ₹{entry_px}) | Gain *+{live_pct}%*"
                    )
                elif not s.get("hit_5pct_notified") and live_pct >= TARGET_MILESTONE_PCT:
                    s["hit_5pct_notified"] = True
                    changed = True
                    send_telegram(
                        f"🎯 *TARGET HIT (+5%) ({now.strftime('%I:%M %p IST')})*\n"
                        f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | Gain *+{live_pct}%*"
                    )
                elif not s.get("stop_notified") and live_pct <= STOP_INVALIDATION_PCT:
                    s["stop_notified"] = True
                    changed = True
                    send_telegram(
                        f"⚠️ *STOP LOSS HIT (-2.5%) ({now.strftime('%I:%M %p IST')})*\n"
                        f"• *{sym}* — Live ₹{ltp} (Entry ₹{entry_px}) | Move *{live_pct}%*"
                    )
                else:
                    print(f"[{now.strftime('%H:%M:%S')}] Track {sym}: LTP ₹{ltp} ({live_pct:+.2f}% vs ₹{entry_px})", flush=True)

            if changed:
                save_state(state)
                git_sync_records(f"Live tracker update {now.strftime('%H:%M IST')}")
        except Exception as e:
            print(f"[{now.strftime('%H:%M:%S')}] Tracker warning: {e}", flush=True)

        time.sleep(TRACK_POLL_INTERVAL_SEC)


def run_live_session():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    print(f"[{now.strftime('%H:%M:%S')}] Starting UPSTOX 915-930 DIRECT UC SCANNER (v8.0)...", flush=True)

    existing = load_today_state()
    if existing and existing.get("alerts_sent", 0) >= MAX_ALERTS_PER_DAY:
        print(f"[{now.strftime('%H:%M:%S')}] Today's alert already fired. Resuming live tracker...", flush=True)
        track_alerted_stock_loop(existing)
        return

    universe = load_mid_smallcap_universe()
    all_keys = [v["instrument_key"] for v in universe.values()]
    if not all_keys:
        raise RuntimeError("Empty NSE Mid/Small-Cap universe from Upstox NSE.json.gz.")

    wait_until_time(SCAN_START_HOUR, SCAN_START_MINUTE, SCAN_START_SECOND, "9:15–9:30 AM Upstox direct scan")

    scan_deadline = now_ist().replace(
        hour=SCAN_END_HOUR, minute=SCAN_END_MINUTE, second=SCAN_END_SECOND, microsecond=0
    )

    hist_cache: dict[str, dict | None] = {}
    snap_history_map: dict[str, list[tuple[float, int]]] = {}
    latest_evaluated: list[dict] = []
    scan_num = 0

    while True:
        loop_now = now_ist()
        scan_num += 1
        t0 = time.time()
        quotes = fetch_upstox_quotes_batch(all_keys)
        hits, evaluated = evaluate_live_snapshot(universe, quotes, loop_now, hist_cache, snap_history_map)
        elapsed = round(time.time() - t0, 1)

        if evaluated:
            latest_evaluated = evaluated

        print(
            f"[{loop_now.strftime('%H:%M:%S')}] Scan #{scan_num} ({elapsed}s): "
            f"quotes={len(quotes)} | finalists={len(evaluated)} | QUALIFIED={len(hits)}",
            flush=True,
        )

        if hits:
            top_pick = hits[0]
            alerted_stock = _fire_top1_alert(top_pick, loop_now)

            save_rows = [top_pick] + [r for r in evaluated[:19] if r["symbol"] != top_pick["symbol"]]
            append_csv_rows(UNIVERSE_LOG_CSV, UNIVERSE_HEADERS, _build_universe_csv_rows(save_rows, loop_now))

            state_stocks = [alerted_stock] + [
                {**r, "alerted_today": False, "alerted_stage": "", "alert_price": 0.0}
                for r in evaluated[:19]
                if r["symbol"] != top_pick["symbol"]
            ]
            state = {
                "date": today_str,
                "captured_at": loop_now.strftime("%H:%M:%S"),
                "alerts_sent": 1,
                "stocks": state_stocks,
            }
            save_state(state)
            git_sync_records(f"UC Pick Alert {top_pick['symbol']} ({today_str})")
            track_alerted_stock_loop(state)
            return

        if now_ist() >= scan_deadline:
            break

        sleep_for = max(2.0, SCAN_POLL_INTERVAL_SEC - (time.time() - t0))
        remaining = (scan_deadline - now_ist()).total_seconds()
        if remaining <= 0:
            break
        time.sleep(min(sleep_for, remaining))

    end_now = now_ist()
    if latest_evaluated:
        append_csv_rows(UNIVERSE_LOG_CSV, UNIVERSE_HEADERS, _build_universe_csv_rows(latest_evaluated[:25], end_now))

    state = {
        "date": today_str,
        "captured_at": end_now.strftime("%H:%M:%S"),
        "alerts_sent": 0,
        "stocks": [
            {**r, "alerted_today": False, "alerted_stage": "", "alert_price": 0.0}
            for r in latest_evaluated[:25]
        ],
    }
    save_state(state)

    if latest_evaluated:
        top3 = "\n".join(
            f"• *{r['symbol']}* ₹{r['price_925']} (+{r['gain_pct']}%) | Vol {r['vol10m_ratio']}x | B/A {r['bid_ask_ratio']}x | _{r['block_reason']}_"
            for r in latest_evaluated[:3]
        )
        send_telegram(
            f"ℹ️ *UPSTOX 9:15–9:30 SCAN COMPLETE ({today_str})*\n"
            f"0 stocks passed all strict UC filters today.\n\n*Closest Finalists:*\n{top3}"
        )
    else:
        send_telegram(
            f"ℹ️ *UPSTOX 9:15–9:30 SCAN COMPLETE ({today_str})*\n"
            f"0 mid/small-cap stocks (>₹50) passed live Stage-1 order-book criteria today."
        )

    git_sync_records(f"Recorded 9:15-9:30 Upstox scan ({today_str}, 0 alerts)")


# ==============================================================================
# STEP 3: EOD AUDIT (100% UPSTOX QUOTES, ZERO YFINANCE)
# ==============================================================================
def run_step3_audit():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    state = load_today_state()
    if not state or not state.get("stocks"):
        print("No stocks recorded today for EOD audit.", flush=True)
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

        p925 = float(meta["price_925"])
        gain_high = round(((day_high - p925) / p925) * 100.0, 2) if p925 > 0 else 0.0
        gain_close = round(((day_close - p925) / p925) * 100.0, 2) if p925 > 0 else 0.0

        audit_rows.append({
            "date": today_str,
            "symbol": sym,
            "prev_close": meta["prev_close"],
            "price_925": p925,
            "high_925": meta["high_925"],
            "vol10m_ratio": meta["vol10m_ratio"],
            "buy_sell_ratio_20d": meta.get("buy_sell_ratio_20d", 1.0),
            "avg20d_cr": meta["avg20d_cr"],
            "atp": meta.get("atp", 0.0),
            "ltp_vs_atp_pct": meta.get("ltp_vs_atp_pct", 0.0),
            "bid_ask_ratio": meta.get("bid_ask_ratio", 0.0),
            "bid_depth_vs_20d": meta.get("bid_depth_vs_20d", 0.0),
            "float_traded_pct": 0.0,
            "ret_5d_pct": meta.get("ret_5d_pct", 0.0),
            "dist_52w_high_pct": meta.get("dist_52w_high_pct", 0.0),
            "room_to_uc_pct": meta.get("room_to_uc_pct", 0.0),
            "uc_score": meta.get("uc_score", 0.0),
            "day_high": day_high,
            "day_close": day_close,
            "gain_from_925_to_high_pct": gain_high,
            "gain_from_925_to_close_pct": gain_close,
            "alerted_stage": meta.get("alerted_stage", ""),
        })
        if gain_high >= 5.0:
            winners.append((sym, gain_high, gain_close, meta.get("alerted_stage", "")))

    append_csv_rows(AUDIT_LOG_CSV, AUDIT_HEADERS, audit_rows)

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
                writer = csv.DictWriter(f, fieldnames=ALERTS_HEADERS)
                writer.writeheader()
                writer.writerows(all_rows)

    lines = [f"📊 *UPSTOX DIRECT SCANNER — EOD AUDIT ({today_str})*\n"]
    if alert_outcomes:
        lines.append("*Live Alert Verified:*")
        for sym, apx, mg, cpnl, st in alert_outcomes:
            lines.append(f"• *{sym}* @ ₹{apx}: Max +{mg}% | Close {cpnl:+.2f}% ({st.replace('_', ' ')})")
        lines.append("")
    else:
        lines.append("_No buy alert fired today._\n")

    winners.sort(key=lambda x: x[1], reverse=True)
    if winners:
        lines.append("*Recorded Finalists Moving >= +5%:*")
        for sym, gh, gc, stg in winners:
            tag = "✅ Alerted" if stg else "⚪ Filtered"
            lines.append(f"• *{sym}*: High +{gh}% | Close {gc:+.2f}% ({tag})")
    else:
        lines.append(f"_0 of {len(audit_rows)} recorded finalists gained >= 5% today._")

    send_telegram("\n".join(lines))
    git_sync_records(f"EOD Audit {today_str}")


# ==============================================================================
# HEALTH CHECK (TESTS UPSTOX UNIVERSE + BATCH QUOTE + V3 HISTORICAL CANDLE)
# ==============================================================================
def run_health_check():
    now = now_ist()
    has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip())
    has_upstox = bool(os.getenv("UPSTOX_ACCESS_TOKEN", "").strip())

    print(f"[{now.isoformat()}] UPSTOX 915-930 DIRECT UC SCANNER (v8.0) — Health Check:", flush=True)
    print("  - Mode                       : 100% Upstox Direct (NO Chartink, NO Playwright, NO yfinance)", flush=True)
    print(f"  - Telegram Secrets Present   : {has_tg}", flush=True)
    print(f"  - Upstox Token Present       : {has_upstox}", flush=True)

    universe = load_mid_smallcap_universe()
    print(f"  - Mid/Small-Cap Universe OK  : {len(universe)} NSE_EQ stocks (>₹50 checked live)", flush=True)

    if has_upstox and universe:
        sample_syms = list(universe.keys())[:250]
        sample_keys = [universe[s]["instrument_key"] for s in sample_syms]
        t0 = time.time()
        quotes = fetch_upstox_quotes_batch(sample_keys)
        dt = round(time.time() - t0, 2)
        print(f"  - Upstox 250-Key Quote Test  : {len(quotes)}/250 fetched in {dt}s", flush=True)
        if quotes:
            first_sym = next(iter(quotes))
            q = quotes[first_sym]
            print(
                f"  - Sample Live Quote OK       : {first_sym} LTP=₹{q['price']} prev_close=₹{q['prev_close']} "
                f"ATP=₹{q['atp']} UC=₹{q['uc_limit']}",
                flush=True,
            )
            hist = fetch_upstox_daily_history(universe[first_sym]["instrument_key"], now.strftime("%Y-%m-%d"))
            print(f"  - Upstox V3 Daily Candle Test: {len(hist)} historical daily bars for {first_sym}", flush=True)
        else:
            print("  - Upstox Quote Test WARNING  : 0 quotes returned (refresh UPSTOX_ACCESS_TOKEN!)", flush=True)


def run_auto_by_ist():
    now = now_ist()
    mins = now.hour * 60 + now.minute
    if mins >= 15 * 60 + 30:
        run_step3_audit()
    else:
        run_live_session()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["auto", "live", "audit", "check"], default="auto")
    args = parser.parse_args()

    if args.mode == "auto":
        run_auto_by_ist()
    elif args.mode == "live":
        run_live_session()
    elif args.mode == "audit":
        run_step3_audit()
    else:
        run_health_check()
