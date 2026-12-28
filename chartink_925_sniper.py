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
# CONFIGURATION — S1 DIRECT UPSTOX 9:17-9:30 UC SNIPER (v8.1 + 1M VOL FILTER)
# New in v8.1:
#   - Mandatory 1-min Volume Filter: Vol[09:16] > Vol[09:15] (any candle color)
#   - Starts at 09:17:02 IST so both 09:15 & 09:16 1-min bars are closed
#   - Blocks MONQ50 / MASPTOP50 / Q50 / TOP50 ETF leaks
#   - Hard 09:32 IST late-cron cutoff so delayed GitHub crons never fire stale alerts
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

STATE_FILE = "morning_925_watchlist.json"
RECORDS_DIR = "records"
ALERTS_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_alerts_log.csv")
AUDIT_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_audit.csv")
UNIVERSE_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_universe.csv")
SCANS_LOG_CSV = os.path.join(RECORDS_DIR, "s1_scans.csv")          # every stock that reached S1's checks, every scan
OUTCOMES_CSV = os.path.join(RECORDS_DIR, "s1_eod_outcomes.csv")    # EOD result of every stock seen in s1_scans
S1_STRATEGIES = {"S1": "S1_DIRECT_V81", "S1NB": "S1_NO_BIDASK"}     # S1 = with bid/ask >= 1.5, S1NB = same rules without it
S1_LABEL = {"S1": "S1", "S1NB": "S1 no-BA"}

UPSTOX_BATCH_SIZE = 300
UPSTOX_BATCH_DELAY_SEC = 0.15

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

SCAN_START_HOUR = 9
SCAN_START_MINUTE = 17
SCAN_START_SECOND = 2
SCAN_END_HOUR = 9
SCAN_END_MINUTE = 30
SCAN_END_SECOND = 0
HARD_CUTOFF_HOUR = 9
HARD_CUTOFF_MINUTE = 32
SCAN_POLL_INTERVAL_SEC = 25

MAX_OPEN_GAP_PCT = 6.0
MIN_GAIN_PCT = 2.0
MAX_GAIN_PCT = 11.0
MIN_CLV = 0.85
MAX_AVG_TURNOVER_20D_CR = 5.0
MIN_TODAY_TURNOVER_CR = 0.50
MIN_VOL_RATIO_BEFORE_920 = 0.50
MIN_VOL_RATIO_920_TO_925 = 0.75
MIN_VOL_RATIO_FROM_925 = 1.00
MIN_BID_ASK_RATIO = 1.50
MIN_BID_DEPTH_VS_20D = 0.25
MIN_ROOM_TO_UC_PCT = 5.0
MAX_5D_RETURN_PCT = 15.0
REQUIRE_1M_C2_GT_C1_VOL = True   # NEW v8.1: 1-min Vol[09:16] > Vol[09:15] (any color)
MAX_ALERTS_PER_DAY = 1

TARGET_MILESTONE_PCT = 5.0
STOP_INVALIDATION_PCT = -2.5
TRACK_POLL_INTERVAL_SEC = 120
LIVE_TRACK_END_HOUR = 14
LIVE_TRACK_END_MINUTE = 40

S1_ALERTS_HEADERS = [
    "date", "time_ist", "strategy", "symbol", "prev_close", "day_open",
    "open_gap_pct", "alert_price", "day_high_at_alert", "gain_pct",
    "vol_ratio", "live_turnover_cr", "avg20d_cr", "clv", "atp",
    "ltp_vs_atp_pct", "bid_ask_ratio", "bid_depth_vs_20d", "uc_limit",
    "room_to_uc_pct", "ret_5d_pct", "c1_c2_1m", "c2_to_c1_1m_x",
    "s1_score", "eod_high", "eod_close", "max_gain_from_alert_pct",
    "close_pnl_from_alert_pct", "status",
]

S1_AUDIT_HEADERS = [
    "date", "symbol", "prev_close", "captured_price", "gain_at_capture_pct",
    "vol_ratio", "live_turnover_cr", "avg20d_cr", "bid_ask_ratio",
    "c1_c2_1m", "c2_to_c1_1m_x", "day_high", "day_close",
    "gain_from_capture_to_high_pct", "gain_from_capture_to_close_pct", "alerted",
]

S1_SCANS_HEADERS = [
    "date", "scan_time_ist", "scan_num", "symbol", "prev_close", "day_open", "open_gap_pct", "ltp", "day_high",
    "gain_pct", "day_vol", "vol_ratio", "req_vol_ratio", "live_turnover_cr", "avg20d_cr", "clv", "atp", "ltp_vs_atp_pct",
    "total_buy_qty", "total_sell_qty", "bid_ask_ratio", "ba_ok", "bid_depth_vs_20d", "uc_limit", "room_to_uc_pct",
    "ret_5d_pct", "c1_c2_1m", "c2_to_c1_1m_x", "s1_score", "block_reason", "pass_s1", "pass_s1_no_bidask",
]

S1_OUTCOME_HEADERS = [
    "date", "symbol", "first_seen_time", "first_seen_price", "first_seen_gain_pct", "times_seen", "ever_pass_s1",
    "ever_pass_s1_no_bidask", "alerted_by", "last_block_reason", "prev_close", "uc_limit", "day_high", "day_low",
    "day_close", "hit_uc", "max_gain_from_first_seen_pct", "close_vs_first_seen_pct", "day_high_vs_prev_close_pct",
]

S1_UNIVERSE_HEADERS = [
    "date", "captured_time_ist", "symbol", "prev_close", "day_open",
    "open_gap_pct", "ltp", "day_high", "gain_pct", "vol_ratio",
    "live_turnover_cr", "avg20d_cr", "clv", "atp", "ltp_vs_atp_pct",
    "bid_ask_ratio", "bid_depth_vs_20d", "uc_limit", "room_to_uc_pct",
    "ret_5d_pct", "c1_c2_1m", "c2_to_c1_1m_x", "s1_score", "block_reason",
]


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
            print(f"[S1] CSV migration warning ({filepath}): {e}", flush=True)

    file_exists = os.path.exists(filepath) and os.path.getsize(filepath) > 0
    with open(filepath, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        if not file_exists:
            writer.writeheader()
        for row in rows:
            writer.writerow(row)


def git_sync_records(msg: str):
    if os.getenv("GITHUB_ACTIONS", "").lower() != "true":
        return
    try:
        subprocess.run(["git", "config", "user.name", "github-actions[bot]"], check=False)
        subprocess.run(["git", "config", "user.email", "github-actions[bot]@users.noreply.github.com"], check=False)
        s1_files = [STATE_FILE, ALERTS_LOG_CSV, AUDIT_LOG_CSV, UNIVERSE_LOG_CSV, SCANS_LOG_CSV, OUTCOMES_CSV]
        existing_files = [p for p in s1_files if os.path.exists(p)]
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
            subprocess.run(["git", "pull", "--rebase", "--autostash"], check=False)
            time.sleep(2 * attempt)
    except Exception as e:
        print(f"[S1] Git sync skipped: {e}", flush=True)


def send_telegram(message: str):
    print("\n" + message + "\n", flush=True)
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("[S1] Note: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set.", flush=True)
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        r = requests.post(url, json={"chat_id": chat_id, "text": message, "parse_mode": "Markdown"}, timeout=15)
        if r.status_code == 400 and "parse entities" in r.text:
            r = requests.post(url, json={"chat_id": chat_id, "text": message}, timeout=15)
        if r.status_code != 200:
            print(f"[S1] Telegram API error {r.status_code}: {r.text}", flush=True)
    except Exception as e:
        print(f"[S1] Telegram error: {e}", flush=True)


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
        print(f"[S1 {now.strftime('%H:%M:%S')}] Waiting {int(wait_secs)}s until {target.strftime('%H:%M:%S IST')} ({reason})...", flush=True)
        while True:
            rem = (target - now_ist()).total_seconds()
            if rem <= 0:
                break
            time.sleep(min(15, rem))


def fetch_nifty100_largecaps() -> set[str]:
    largecaps = set(NIFTY_100_FALLBACK)
    headers = {"User-Agent": "Mozilla/5.0"}
    for url in NIFTY100_CSV_URLS:
        try:
            r = requests.get(url, headers=headers, timeout=12)
            if r.status_code == 200 and "Symbol" in r.text:
                added = 0
                for row in csv.DictReader(io.StringIO(r.text)):
                    sym = str(row.get("Symbol") or row.get("SYMBOL") or "").strip().upper()
                    if sym:
                        largecaps.add(sym)
                        added += 1
                if added >= 80:
                    break
        except Exception:
            continue
    return largecaps


def is_etf_or_non_equity(sym: str, name: str) -> bool:
    s, n = sym.upper().strip(), name.upper().strip()
    if not s or not re.fullmatch(r"[A-Z0-9&-]{2,20}", s):
        return True
    return any(p in s for p in ETF_SYMBOL_PATTERNS) or any(k in n for k in ETF_NAME_KEYWORDS)


def load_mid_smallcap_universe() -> dict[str, dict]:
    largecaps = fetch_nifty100_largecaps()
    r = requests.get(UPSTOX_NSE_INSTRUMENTS_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
    r.raise_for_status()
    raw_bytes = gzip.decompress(r.content) if r.content[:2] == b"\x1f\x8b" else r.content
    items = json.loads(raw_bytes.decode("utf-8"))

    universe: dict[str, dict] = {}
    for item in items:
        if item.get("segment") != "NSE_EQ" or str(item.get("instrument_type", "")).upper().strip() != "EQ":
            continue
        sym = str(item.get("trading_symbol", "")).strip().upper()
        name = str(item.get("name", "")).strip()
        ikey = str(item.get("instrument_key", "")).strip()
        if not sym or not ikey.startswith("NSE_EQ|"):
            continue
        if is_etf_or_non_equity(sym, name) or sym in largecaps:
            continue
        universe[sym] = {"symbol": sym, "instrument_key": ikey, "isin": ikey.split("|", 1)[1].strip(), "name": name}

    print(f"[S1] NSE Mid/Small-Cap universe loaded: {len(universe)} EQ stocks.", flush=True)
    return universe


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
                resp = requests.get(UPSTOX_QUOTE_URL, headers=headers, params={"instrument_key": ",".join(chunk)}, timeout=18)
                if resp.status_code == 429:
                    time.sleep(2.5 * (attempt + 1))
                    continue
                if resp.status_code == 401:
                    raise RuntimeError("[S1] Upstox HTTP 401 Unauthorized — refresh UPSTOX_ACCESS_TOKEN!")
                if resp.status_code != 200:
                    break
                for _, q in (resp.json().get("data") or {}).items():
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
                    prev_c = round(ltp - float(net_chg), 2) if (ltp > 0 and net_chg is not None) else round(ohlc_close, 2)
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
            except Exception:
                time.sleep(1.0)
        time.sleep(UPSTOX_BATCH_DELAY_SEC)
    return result


def fetch_upstox_daily_history(instrument_key: str, today_str: str) -> list[list]:
    headers = upstox_headers()
    to_dt = datetime.strptime(today_str, "%Y-%m-%d")
    from_str = (to_dt - timedelta(days=75)).strftime("%Y-%m-%d")
    ek = url_quote(instrument_key, safe="")
    for url in [
        UPSTOX_HIST_V3_URL.format(ikey=ek, to_date=today_str, from_date=from_str),
        UPSTOX_HIST_V2_URL.format(ikey=ek, to_date=today_str, from_date=from_str),
    ]:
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
    c5 = float(hist_candles[-6][4]) if len(hist_candles) >= 6 else float(hist_candles[0][4])
    ret_5d_pct = round(((prev_close - c5) / c5) * 100.0, 2) if c5 > 0 else 0.0
    return {"avg_vol_20d": avg_vol_20d, "avg20d_cr": avg20d_cr, "ret_5d_pct": ret_5d_pct}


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
    """NEW v8.1 FILTER: 2nd 1-min candle volume (09:16) > 1st 1-min candle volume (09:15), any color."""
    if len(bars_1m) < 2:
        return {"ready": False, "passed": False, "c1_c2_1m": "NA", "c2_to_c1_1m_x": 0.0}
    c1, c2 = bars_1m[0], bars_1m[1]
    v1, v2 = float(c1[5]), float(c2[5])
    col1 = "G" if float(c1[4]) >= float(c1[1]) else "R"
    col2 = "G" if float(c2[4]) >= float(c2[1]) else "R"
    ratio = round(v2 / v1, 2) if v1 > 0 else 0.0
    return {
        "ready": True,
        "passed": (v1 > 0 and v2 > v1),
        "c1_c2_1m": f"{col1}->{col2}",
        "c2_to_c1_1m_x": ratio,
    }


def required_s1_vol_ratio(now: datetime) -> float:
    mins = now.hour * 60 + now.minute
    if mins < 9 * 60 + 20:
        return MIN_VOL_RATIO_BEFORE_920
    if mins < 9 * 60 + 25:
        return MIN_VOL_RATIO_920_TO_925
    return MIN_VOL_RATIO_FROM_925


def evaluate_s1_snapshot(
    universe: dict[str, dict],
    quotes: dict[str, dict],
    now: datetime,
    hist_cache: dict[str, dict | None],
    vol1m_cache: dict[str, dict],
) -> tuple[list[dict], list[dict]]:
    today_str = now.strftime("%Y-%m-%d")
    req_vol = required_s1_vol_ratio(now)
    stage1 = []

    for sym, q in quotes.items():
        if sym not in universe:
            continue
        ltp, prev_c, op, hi, lo = q["price"], q["prev_close"], q["open"], q["high"], q["low"]
        vol, atp, buy_q, sell_q, uc = q["volume"], q["atp"], q["buy_qty"], q["sell_qty"], q["uc_limit"]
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
        if open_gap_pct >= 3.0 and gain_pct > 8.5:
            continue
        if live_turnover_cr < MIN_TODAY_TURNOVER_CR:
            continue
        if ltp <= op or ltp_vs_atp_pct < 0.0 or clv < MIN_CLV:
            continue
        if room_to_uc_pct < MIN_ROOM_TO_UC_PCT:
            continue
        ba_ok = bid_ask_ratio >= MIN_BID_ASK_RATIO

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
            "ba_ok": ba_ok,
        })

    # S1's own finalists are unchanged (top 25 of the stocks that pass bid/ask); the no-bid/ask variant adds the top 25 that fail it
    rank = lambda x: (min(x["bid_ask_ratio"], 10.0) * x["live_turnover_cr"])
    finalists = (sorted([x for x in stage1 if x["ba_ok"]], key=rank, reverse=True)[:25]
                 + sorted([x for x in stage1 if not x["ba_ok"]], key=rank, reverse=True)[:25])

    qualified, qualified_nb, evaluated = [], [], []
    for cand in finalists:
        sym, ikey = cand["symbol"], cand["instrument_key"]
        if sym not in hist_cache:
            hist_cache[sym] = compute_history_stats(fetch_upstox_daily_history(ikey, today_str), cand["prev_close"])
            time.sleep(0.04)
        hmeta = hist_cache.get(sym)
        if not hmeta:
            continue

        avg_vol_20d = hmeta["avg_vol_20d"]
        avg20d_cr = hmeta["avg20d_cr"]
        ret_5d_pct = hmeta["ret_5d_pct"]
        vol_ratio = round(cand["day_vol"] / avg_vol_20d, 2)
        bid_depth_vs_20d = round(cand["total_buy_qty"] / avg_vol_20d, 2)

        reasons = []
        if avg20d_cr > MAX_AVG_TURNOVER_20D_CR:
            reasons.append(f"avg20d={avg20d_cr}Cr>{MAX_AVG_TURNOVER_20D_CR}Cr")
        if vol_ratio < req_vol:
            reasons.append(f"vol={vol_ratio}x<{req_vol}x")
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

        s1_score = round(min(cand["bid_ask_ratio"], 8.0) * min(vol_ratio, 10.0) * max(1.0, min(v1m["c2_to_c1_1m_x"], 3.0)), 1)
        enriched = {
            **cand,
            "avg_vol_20d": int(avg_vol_20d),
            "avg20d_cr": avg20d_cr,
            "vol_ratio": vol_ratio,
            "bid_depth_vs_20d": bid_depth_vs_20d,
            "ret_5d_pct": ret_5d_pct,
            "c1_c2_1m": v1m["c1_c2_1m"],
            "c2_to_c1_1m_x": v1m["c2_to_c1_1m_x"],
            "s1_score": s1_score,
            "req_vol_ratio": req_vol,
            "block_reason": "; ".join(reasons + ([] if cand["ba_ok"] else [f"bid/ask={cand['bid_ask_ratio']}<{MIN_BID_ASK_RATIO}"])),
            "pass_s1": (not reasons) and cand["ba_ok"],
            "pass_s1_no_bidask": not reasons,
        }
        evaluated.append(enriched)
        if not reasons:
            qualified_nb.append(enriched)
            if cand["ba_ok"]:
                qualified.append(enriched)

    order = lambda x: (x["s1_score"], x["live_turnover_cr"])
    qualified.sort(key=order, reverse=True)
    qualified_nb.sort(key=order, reverse=True)
    evaluated.sort(key=order, reverse=True)
    return qualified, evaluated, qualified_nb


def _fire_s1_alert(pick: dict, now: datetime, variant: str = "S1", send: bool = True) -> dict:
    """Telegram gets only 'BUY <SYMBOL> for UC — S1' (or 'S1 no-BA'). Every detail goes to the alerts log."""
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")
    apx = pick["ltp"]
    if send:
        send_telegram(f"BUY {pick['symbol']} for UC — {S1_LABEL[variant]}")

    append_csv_rows(ALERTS_LOG_CSV, S1_ALERTS_HEADERS, [{
        "date": today_str, "time_ist": time_str, "strategy": S1_STRATEGIES[variant],
        "symbol": pick["symbol"], "prev_close": pick["prev_close"], "day_open": pick["day_open"],
        "open_gap_pct": pick["open_gap_pct"], "alert_price": apx, "day_high_at_alert": pick["day_high"],
        "gain_pct": pick["gain_pct"], "vol_ratio": pick["vol_ratio"], "live_turnover_cr": pick["live_turnover_cr"],
        "avg20d_cr": pick["avg20d_cr"], "clv": pick["clv"], "atp": pick["atp"],
        "ltp_vs_atp_pct": pick["ltp_vs_atp_pct"], "bid_ask_ratio": pick["bid_ask_ratio"],
        "bid_depth_vs_20d": pick["bid_depth_vs_20d"], "uc_limit": pick["uc_limit"],
        "room_to_uc_pct": pick["room_to_uc_pct"], "ret_5d_pct": pick["ret_5d_pct"],
        "c1_c2_1m": pick["c1_c2_1m"], "c2_to_c1_1m_x": pick["c2_to_c1_1m_x"],
        "s1_score": pick["s1_score"], "eod_high": "", "eod_close": "",
        "max_gain_from_alert_pct": "", "close_pnl_from_alert_pct": "",
        "status": "PENDING_EOD",
    }])

    return {
        **pick, "alerted_today": True, "alert_price": apx, "variant": variant,
        "alert_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "post_high": apx, "post_low": apx,
        "hit_5pct_notified": False, "hit_uc_notified": False, "stop_notified": False,
    }


def track_s1_alert_loop(state: dict):
    """Silent tracker (no Telegram): records the highest/lowest price after each alert and when +5%, UC or -2.5% happened."""
    alerted = [s for s in state.get("stocks", []) if s.get("alerted_today")]
    if not alerted:
        return
    keys = [s["instrument_key"] for s in alerted if s.get("instrument_key")]
    while True:
        now = now_ist()
        if (now.hour > LIVE_TRACK_END_HOUR) or (now.hour == LIVE_TRACK_END_HOUR and now.minute >= LIVE_TRACK_END_MINUTE):
            break
        try:
            quotes = fetch_upstox_quotes_batch(keys)
            changed = False
            for s in alerted:
                q = quotes.get(s["symbol"])
                if not q or q["price"] <= 0:
                    continue
                ltp = q["price"]
                entry_px = float(s["alert_price"])
                live_pct = round(((ltp - entry_px) / entry_px) * 100.0, 2)
                s["post_high"] = max(float(s.get("post_high") or ltp), ltp)
                s["post_low"] = min(float(s.get("post_low") or ltp), ltp)
                uc_lim = float(q.get("uc_limit") or s.get("uc_limit") or 0.0)
                stamp = now.strftime("%H:%M:%S")
                if not s.get("hit_uc_notified") and uc_lim > 0 and ltp >= uc_lim * 0.998:
                    s["hit_uc_notified"] = changed = True
                    s["hit_uc_time"] = stamp
                if not s.get("hit_5pct_notified") and live_pct >= TARGET_MILESTONE_PCT:
                    s["hit_5pct_notified"] = changed = True
                    s["hit_5pct_time"] = stamp
                if not s.get("stop_notified") and live_pct <= STOP_INVALIDATION_PCT:
                    s["stop_notified"] = changed = True
                    s["stop_time"] = stamp
            if changed:
                save_state(state)
                git_sync_records(f"S1 tracker update {now.strftime('%H:%M IST')}")
        except Exception as e:
            print(f"[S1] Tracker warning: {e}", flush=True)
        time.sleep(TRACK_POLL_INTERVAL_SEC)
    save_state(state)
    git_sync_records(f"S1 tracker end {now_ist().strftime('%H:%M IST')}")


def run_s1_live_session():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    existing = load_today_state()
    if existing and existing.get("scan_done"):
        print(f"[S1 {now.strftime('%H:%M:%S')}] Today's 9:17-9:30 scan is already done; not scanning again.", flush=True)
        track_s1_alert_loop(existing)
        return

    hard_cutoff = now.replace(hour=HARD_CUTOFF_HOUR, minute=HARD_CUTOFF_MINUTE, second=0, microsecond=0)
    if now >= hard_cutoff:
        print(f"[S1 {now.strftime('%H:%M:%S')}] Past 09:32 IST cutoff. Skipping stale scan.", flush=True)
        if existing:
            track_s1_alert_loop(existing)
        return

    universe = load_mid_smallcap_universe()
    all_keys = [v["instrument_key"] for v in universe.values()]
    wait_until_time(SCAN_START_HOUR, SCAN_START_MINUTE, SCAN_START_SECOND, "S1 v8.1 9:17-9:30 scan (1m C2>C1 Vol)")

    scan_deadline = now_ist().replace(hour=SCAN_END_HOUR, minute=SCAN_END_MINUTE, second=SCAN_END_SECOND, microsecond=0)
    hist_cache: dict[str, dict | None] = {}
    vol1m_cache: dict[str, dict] = {}
    latest_evaluated: list[dict] = []
    state = existing or {"date": today_str, "alerts_sent": 0, "nb_alerts_sent": 0, "stocks": []}
    state.setdefault("nb_alerts_sent", 0)
    alerted = {(s.get("variant", "S1"), s["symbol"]): s for s in state.get("stocks", []) if s.get("alerted_today")}
    scan_num = 0

    while True:
        loop_now = now_ist()
        if loop_now > scan_deadline and scan_num > 0:
            break
        scan_num += 1
        t0 = time.time()
        quotes = fetch_upstox_quotes_batch(all_keys)
        hits, evaluated, hits_nb = evaluate_s1_snapshot(universe, quotes, loop_now, hist_cache, vol1m_cache)
        if evaluated:
            latest_evaluated = evaluated
            append_csv_rows(SCANS_LOG_CSV, S1_SCANS_HEADERS, [
                {**r, "date": today_str, "scan_time_ist": loop_now.strftime("%H:%M:%S"), "scan_num": scan_num} for r in evaluated])
        print(f"[S1 {loop_now.strftime('%H:%M:%S')}] Scan #{scan_num}: finalists={len(evaluated)} | S1={len(hits)} | S1 no-BA={len(hits_nb)}", flush=True)

        fired = False
        if state["alerts_sent"] < MAX_ALERTS_PER_DAY and hits:
            st = _fire_s1_alert(hits[0], loop_now, "S1")
            alerted[("S1", st["symbol"])] = st
            state["alerts_sent"] += 1
            fired = True
        # no-BA alert = best stock that passes every S1 rule except bid/ask, and that S1 itself has not sent
        s1_syms = {k[1] for k in alerted if k[0] == "S1"}
        nb_pool = [x for x in hits_nb if x["symbol"] not in s1_syms]
        if state["nb_alerts_sent"] < MAX_ALERTS_PER_DAY and nb_pool:
            st = _fire_s1_alert(nb_pool[0], loop_now, "S1NB")
            alerted[("S1NB", st["symbol"])] = st
            state["nb_alerts_sent"] += 1
            fired = True
        if fired:
            state["stocks"] = list(alerted.values())
            save_state(state)
            git_sync_records(f"S1 alert ({today_str}): " + ", ".join(f"{k[0]} {k[1]}" for k in alerted))
        if state["alerts_sent"] >= MAX_ALERTS_PER_DAY and state["nb_alerts_sent"] >= MAX_ALERTS_PER_DAY:
            break
        if now_ist() >= scan_deadline:
            break
        time.sleep(max(4.0, SCAN_POLL_INTERVAL_SEC - (time.time() - t0)))

    end_now = now_ist()
    alerted_syms = {k[1] for k in alerted}
    state.update({
        "date": today_str, "captured_at": end_now.strftime("%H:%M:%S"), "scan_done": True, "scans": scan_num,
        "stocks": list(alerted.values()) + [{**r, "alerted_today": False, "alert_price": 0.0}
                                            for r in latest_evaluated if r["symbol"] not in alerted_syms][:20],
    })
    save_state(state)
    git_sync_records(f"S1 scan complete ({today_str}, S1 {state['alerts_sent']} / no-BA {state['nb_alerts_sent']} alerts)")
    track_s1_alert_loop(state)


def run_s1_audit():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    state = load_today_state() or {}
    if os.path.exists(AUDIT_LOG_CSV) or os.path.exists(OUTCOMES_CSV):
        for path in (AUDIT_LOG_CSV, OUTCOMES_CSV):
            if os.path.exists(path):
                with open(path, "r", encoding="utf-8") as f:
                    if any(line.startswith(today_str + ",") for line in f):
                        print(f"[S1] EOD audit for {today_str} already saved. Skipping duplicate run.", flush=True)
                        return

    # every stock S1 looked at today, from the scan log
    seen: dict[str, dict] = {}
    if os.path.exists(SCANS_LOG_CSV):
        with open(SCANS_LOG_CSV, "r", newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if r.get("date") != today_str:
                    continue
                d = seen.setdefault(r["symbol"], {"first": r, "n": 0, "s1": False, "nb": False, "last": r})
                d["n"] += 1
                d["s1"] |= r.get("pass_s1") == "True"
                d["nb"] |= r.get("pass_s1_no_bidask") == "True"
                d["last"] = r
    stocks = state.get("stocks", [])
    keys = {s["symbol"]: s["instrument_key"] for s in stocks if s.get("instrument_key")}
    for sym in seen:
        keys.setdefault(sym, None)
    if any(v is None for v in keys.values()):
        uni = load_mid_smallcap_universe()
        keys = {k: (v or uni.get(k, {}).get("instrument_key")) for k, v in keys.items()}
    quotes = fetch_upstox_quotes_batch([v for v in keys.values() if v])
    alerted_by: dict[str, list[str]] = {}
    for s in stocks:
        if s.get("alerted_today"):
            alerted_by.setdefault(s["symbol"], []).append(S1_LABEL.get(s.get("variant", "S1"), "S1"))

    audit_rows = []
    for meta in stocks:
        q = quotes.get(meta["symbol"])
        if not q or q["price"] <= 0:
            continue
        cpx = float(meta.get("alert_price") or meta.get("ltp") or 0.0)
        dh, dc = round(float(q["high"]), 2), round(float(q["price"]), 2)
        audit_rows.append({
            "date": today_str, "symbol": meta["symbol"], "prev_close": meta["prev_close"],
            "captured_price": cpx, "gain_at_capture_pct": meta["gain_pct"], "vol_ratio": meta["vol_ratio"],
            "live_turnover_cr": meta["live_turnover_cr"], "avg20d_cr": meta["avg20d_cr"],
            "bid_ask_ratio": meta["bid_ask_ratio"], "c1_c2_1m": meta.get("c1_c2_1m", ""),
            "c2_to_c1_1m_x": meta.get("c2_to_c1_1m_x", ""), "day_high": dh, "day_close": dc,
            "gain_from_capture_to_high_pct": round(((dh - cpx) / cpx) * 100.0, 2) if cpx > 0 else 0.0,
            "gain_from_capture_to_close_pct": round(((dc - cpx) / cpx) * 100.0, 2) if cpx > 0 else 0.0,
            "alerted": "+".join(alerted_by.get(meta["symbol"], [])) if meta.get("alerted_today") else "",
        })
    append_csv_rows(AUDIT_LOG_CSV, S1_AUDIT_HEADERS, audit_rows)

    out_rows = []
    for sym, d in seen.items():
        q = quotes.get(sym)
        if not q or q["price"] <= 0:
            continue
        f0 = d["first"]
        fpx = float(f0.get("ltp") or 0) or 0.0
        prev = float(f0.get("prev_close") or 0) or 0.0
        uc = float(q.get("uc_limit") or f0.get("uc_limit") or 0)
        dh, dl, dc = float(q["high"]), float(q.get("low") or 0), float(q["price"])
        out_rows.append({
            "date": today_str, "symbol": sym, "first_seen_time": f0.get("scan_time_ist"), "first_seen_price": fpx,
            "first_seen_gain_pct": f0.get("gain_pct"), "times_seen": d["n"], "ever_pass_s1": d["s1"],
            "ever_pass_s1_no_bidask": d["nb"], "alerted_by": "+".join(alerted_by.get(sym, [])),
            "last_block_reason": d["last"].get("block_reason", ""), "prev_close": prev, "uc_limit": uc,
            "day_high": dh, "day_low": dl, "day_close": dc, "hit_uc": bool(uc > 0 and dh >= uc * 0.998),
            "max_gain_from_first_seen_pct": round((dh / fpx - 1) * 100, 2) if fpx else "",
            "close_vs_first_seen_pct": round((dc / fpx - 1) * 100, 2) if fpx else "",
            "day_high_vs_prev_close_pct": round((dh / prev - 1) * 100, 2) if prev else "",
        })
    append_csv_rows(OUTCOMES_CSV, S1_OUTCOME_HEADERS, out_rows)
    git_sync_records(f"S1 EOD Audit {today_str}")


def run_s1_health_check():
    print(f"[{now_ist().isoformat()}] S1 v8.1 (9:17-9:30 + 1m C2>C1 Vol Filter) Health Check:", flush=True)
    uni = load_mid_smallcap_universe()
    print(f"  - Universe OK: {len(uni)} stocks | 1m C2>C1 Vol Filter={REQUIRE_1M_C2_GT_C1_VOL}", flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["auto", "live", "audit", "check"], default="auto")
    args = ap.parse_args()
    if args.mode == "check":
        run_s1_health_check()
    elif args.mode == "audit":
        run_s1_audit()
    elif args.mode == "live":
        run_s1_live_session()
    else:
        now = now_ist()
        if now.hour * 60 + now.minute >= 15 * 60 + 30:
            run_s1_audit()
        else:
            run_s1_live_session()
