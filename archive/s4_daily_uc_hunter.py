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
# CONFIGURATION — S4 ALL-LEARNINGS DAILY UC HUNTER (v1.0)
# 100% isolated from S1, S2, and S3 (separate state, CSVs, workflow, lock & [S4] tags).
# ==============================================================================
IST = timezone(timedelta(hours=5, minutes=30))

UPSTOX_NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
UPSTOX_QUOTE_URL = "https://api.upstox.com/v2/market-quote/quotes"
UPSTOX_HIST_V3_URL = "https://api.upstox.com/v3/historical-candle/{ikey}/days/1/{to_date}/{from_date}"
UPSTOX_HIST_V2_URL = "https://api.upstox.com/v2/historical-candle/{ikey}/day/{to_date}/{from_date}"
UPSTOX_INTRADAY_1M_V3 = "https://api.upstox.com/v3/historical-candle/intraday/{ikey}/minutes/1"
UPSTOX_INTRADAY_3M_V3 = "https://api.upstox.com/v3/historical-candle/intraday/{ikey}/minutes/3"

NSE_CORP_ANN_URL = "https://www.nseindia.com/api/corporate-announcements?index=equities"
NIFTY50_INDEX_KEY = "NSE_INDEX|Nifty 50"

NIFTY100_CSV_URLS = [
    "https://www.niftyindices.com/IndexConstituent/ind_nifty100list.csv",
    "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv",
]

STATE_FILE = "s4_watchlist.json"
RECORDS_DIR = "records"
ALERTS_LOG_CSV = os.path.join(RECORDS_DIR, "s4_alerts_log.csv")
AUDIT_LOG_CSV = os.path.join(RECORDS_DIR, "s4_audit.csv")
UNIVERSE_LOG_CSV = os.path.join(RECORDS_DIR, "s4_universe.csv")

UPSTOX_BATCH_SIZE = 400
UPSTOX_BATCH_DELAY_SEC = 0.12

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

CATALYST_KEYWORDS = (
    "ORDER", "CONTRACT", "LOA", "LETTER OF AWARD", "AWARDED", "ACQUISITION",
    "USFDA", "DEMERGER", "PREFERENTIAL", "JOINT VENTURE", "MOU", "WORK ORDER",
    "EMPANELMENT", "APPROVAL", "PATENT", "BONUS", "BUYBACK",
)

SCAN_START_HOUR = 9
SCAN_START_MINUTE = 18
SCAN_START_SECOND = 0
MORNING_SLOT_END_MIN = 9 * 60 + 50
SCAN_END_HOUR = 14
SCAN_END_MINUTE = 30
SCAN_END_SECOND = 0
HARD_CUTOFF_HOUR = 14
HARD_CUTOFF_MINUTE = 32
SCAN_POLL_INTERVAL_SEC = 45

BAND20_MIN_GAIN = 4.0
BAND20_MAX_GAIN = 13.5
BAND20_MIN_ROOM_UC = 5.5
BAND10_MIN_GAIN = 3.0
BAND10_MAX_GAIN = 6.0
BAND10_MIN_ROOM_UC = 3.5

MAX_OPEN_GAP_PCT = 7.0
MIN_AVG20D_CR = 0.25
MAX_AVG20D_CR = 50.0
DYNAMIC_LIVE_CR_FLOOR = 1.50
DYNAMIC_LIVE_CR_MULT = 2.50
MIN_VOL_SURGE_RATIO = 2.50
MIN_VOL_SURGE_EARLY = 1.80
MAX_5D_RETURN_PCT = 25.0

MIN_LTP_VS_ATP_PCT = 0.01
MIN_CLV = 0.82
MIN_BID_ASK_RATIO = 2.00
MIN_BID_DEPTH_VS_20D = 0.20
C3_VOLUME_CLIFF_RATIO = 0.25

MIN_NIFTY50_PCT = -0.75
OVERRIDE_DECOUPLE_VOL = 6.0
OVERRIDE_DECOUPLE_BA = 3.0

MAX_ALERTS_PER_DAY = 2
INITIAL_STOP_PCT = -1.5
BREAKEVEN_TRIGGER_PCT = 2.0
PROFIT_LOCK_TRIGGER_PCT = 3.5
TRAIL_TRIGGER_PCT = 5.0
TRAIL_GAP_PCT = 1.5
LIVE_TRACK_END_HOUR = 14
LIVE_TRACK_END_MINUTE = 45

S4_ALERTS_HEADERS = [
    "date", "time_ist", "strategy", "slot", "symbol", "uc_band", "prev_close",
    "day_open", "open_gap_pct", "alert_price", "day_high_at_alert", "gain_pct",
    "vol_surge_x", "live_turnover_cr", "req_live_cr", "avg20d_cr", "clv", "atp",
    "ltp_vs_atp_pct", "bid_ask_ratio", "bid_depth_vs_20d", "uc_limit",
    "room_to_uc_pct", "ret_5d_pct", "dna_tags", "intraday_tags", "catalyst",
    "s4_uc_score", "nifty50_pct", "eod_high", "eod_close",
    "max_gain_from_alert_pct", "close_pnl_from_alert_pct",
    "exit_stage", "exit_price", "exit_pnl_pct", "status",
]

S4_AUDIT_HEADERS = [
    "date", "symbol", "uc_band", "slot", "prev_close", "captured_price",
    "gain_at_capture_pct", "vol_surge_x", "live_turnover_cr", "avg20d_cr",
    "bid_ask_ratio", "dna_tags", "intraday_tags", "catalyst", "s4_uc_score",
    "day_high", "day_close", "gain_from_capture_to_high_pct",
    "gain_from_capture_to_close_pct", "alerted", "exit_stage", "exit_pnl_pct",
]

S4_UNIVERSE_HEADERS = [
    "date", "captured_time_ist", "symbol", "uc_band", "prev_close", "day_open",
    "open_gap_pct", "ltp", "gain_pct", "vol_surge_x", "live_turnover_cr",
    "req_live_cr", "avg20d_cr", "clv", "bid_ask_ratio", "room_to_uc_pct",
    "ret_5d_pct", "dna_tags", "intraday_tags", "catalyst", "s4_uc_score", "block_reason",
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
            print(f"[S4] CSV migration warning ({filepath}): {e}", flush=True)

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
        s4_files = [STATE_FILE, ALERTS_LOG_CSV, AUDIT_LOG_CSV, UNIVERSE_LOG_CSV]
        existing_files = [p for p in s4_files if os.path.exists(p)]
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
        print(f"[S4] Git sync skipped: {e}", flush=True)


def send_telegram(message: str):
    print("\n" + message + "\n", flush=True)
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("[S4] Note: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set.", flush=True)
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        r = requests.post(url, json={"chat_id": chat_id, "text": message, "parse_mode": "Markdown"}, timeout=15)
        if r.status_code == 400 and "parse entities" in r.text:
            r = requests.post(url, json={"chat_id": chat_id, "text": message}, timeout=15)
        if r.status_code != 200:
            print(f"[S4] Telegram API error {r.status_code}: {r.text}", flush=True)
    except Exception as e:
        print(f"[S4] Telegram error: {e}", flush=True)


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
        print(f"[S4 {now.strftime('%H:%M:%S')}] Waiting {int(wait_secs)}s until {target.strftime('%H:%M:%S IST')} ({reason})...", flush=True)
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

    print(f"[S4] NSE Mid/Small-Cap universe loaded: {len(universe)} EQ stocks.", flush=True)
    return universe


def fetch_nse_catalyst_symbols() -> dict[str, str]:
    catalysts: dict[str, str] = {}
    try:
        sess = requests.Session()
        hdrs = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
            "Accept": "application/json,text/plain,*/*",
            "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
        }
        sess.get("https://www.nseindia.com", headers=hdrs, timeout=6)
        r = sess.get(NSE_CORP_ANN_URL, headers=hdrs, timeout=8)
        if r.status_code != 200:
            return {}
        items = r.json() if isinstance(r.json(), list) else []
        for it in items[:250]:
            sym = str(it.get("symbol") or "").strip().upper()
            text = f"{it.get('desc', '')} {it.get('attchmntText', '')}".upper()
            if not sym:
                continue
            for kw in CATALYST_KEYWORDS:
                if kw in text:
                    catalysts[sym] = kw
                    break
    except Exception:
        pass
    return catalysts


def upstox_headers() -> dict[str, str]:
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Missing UPSTOX_ACCESS_TOKEN secret.")
    return {"Accept": "application/json", "Authorization": f"Bearer {token}"}


def fetch_nifty50_change_pct() -> float | None:
    try:
        r = requests.get(UPSTOX_QUOTE_URL, headers=upstox_headers(), params={"instrument_key": NIFTY50_INDEX_KEY}, timeout=10)
        if r.status_code != 200:
            return None
        for _, q in (r.json().get("data") or {}).items():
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
                resp = requests.get(UPSTOX_QUOTE_URL, headers=headers, params={"instrument_key": ",".join(chunk)}, timeout=18)
                if resp.status_code == 429:
                    time.sleep(2.5 * (attempt + 1))
                    continue
                if resp.status_code == 401:
                    raise RuntimeError("[S4] Upstox HTTP 401 Unauthorized — refresh UPSTOX_ACCESS_TOKEN!")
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
    from_str = (to_dt - timedelta(days=365)).strftime("%Y-%m-%d")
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


def fetch_intraday_bars(instrument_key: str, today_str: str, tf_min: int = 3) -> list[list]:
    headers = upstox_headers()
    ek = url_quote(instrument_key, safe="")
    url = UPSTOX_INTRADAY_1M_V3.format(ikey=ek) if tf_min == 1 else UPSTOX_INTRADAY_3M_V3.format(ikey=ek)
    try:
        r = requests.get(url, headers=headers, timeout=10)
        if r.status_code == 429:
            time.sleep(1.2)
            r = requests.get(url, headers=headers, timeout=10)
        if r.status_code == 200:
            candles = (r.json().get("data") or {}).get("candles") or []
            bars = [c for c in candles if str(c[0])[:10] == today_str]
            bars.sort(key=lambda c: str(c[0]))
            return bars
    except Exception:
        pass
    return []


def detect_uc_band(prev_close: float, uc_limit: float) -> int:
    if prev_close <= 0 or uc_limit <= 0:
        return 0
    band_pct = ((uc_limit - prev_close) / prev_close) * 100.0
    if band_pct >= 17.5:
        return 20
    if band_pct >= 8.5:
        return 10
    return 5


def compute_pre_uc_dna(hist_candles: list[list], prev_close: float) -> dict | None:
    if len(hist_candles) < 20 or prev_close <= 0:
        return None
    last_20 = hist_candles[-20:]
    vols = [float(c[5]) for c in last_20]
    closes = [float(c[4]) for c in last_20]
    avg_vol_20d = sum(vols) / 20.0
    if avg_vol_20d <= 0:
        return None

    rel_v = [v / avg_vol_20d for v in vols]
    avg20d_cr = round((avg_vol_20d * prev_close) / 1e7, 2)
    c5 = closes[-6] if len(closes) >= 6 else closes[0]
    ret_5d_pct = round(((prev_close - c5) / c5) * 100.0, 2) if c5 > 0 else 0.0
    high_52w = max(float(c[2]) for c in hist_candles[-252:])
    dist_52w_high_pct = round(((high_52w - prev_close) / high_52w) * 100.0, 2) if high_52w > 0 else 0.0

    spike_idxs = [i for i in range(5, 19) if rel_v[i] >= 2.0]
    has_big_candle = len(spike_idxs) > 0
    spike_then_dry = False
    if spike_idxs:
        after = rel_v[spike_idxs[-1] + 1 : 19]
        if after and (sum(after) / len(after)) < 0.85:
            spike_then_dry = True

    v_t1 = rel_v[19]
    prev5_avg = sum(vols[14:19]) / 5.0
    has_t1_wakeup = (v_t1 >= 1.50) or (prev5_avg > 0 and vols[19] / prev5_avg >= 2.0)
    dry_days_5 = sum(1 for x in rel_v[15:20] if x < 0.60)
    has_vol_drain = (dry_days_5 >= 3) or ((sum(rel_v[15:19]) / 4.0) < 0.70)

    tags = []
    if spike_then_dry:
        tags.append("BIG_CANDLE+DRY")
    elif has_big_candle:
        tags.append("BIG_CANDLE_2-15D")
    if has_t1_wakeup:
        tags.append(f"T1_WAKEUP({v_t1:.1f}x)")
    if has_vol_drain:
        tags.append("VOL_DRAIN")

    return {
        "avg_vol_20d": avg_vol_20d,
        "avg20d_cr": avg20d_cr,
        "ret_5d_pct": ret_5d_pct,
        "dist_52w_high_pct": dist_52w_high_pct,
        "spike_then_dry": spike_then_dry,
        "has_big_candle": has_big_candle,
        "has_t1_wakeup": has_t1_wakeup,
        "has_vol_drain": has_vol_drain,
        "dna_tags": "+".join(tags) if tags else "CATALYST/FRESH",
    }


def analyze_intraday_3m_and_1m(bars_3m: list[list], bars_1m: list[list]) -> dict:
    tags = []
    vol_cliff_trap = False
    bonus = 0.0

    if len(bars_1m) >= 2:
        v1, v2 = float(bars_1m[0][5]), float(bars_1m[1][5])
        if v1 > 0 and v2 > v1:
            tags.append(f"1M_C2>C1({v2/v1:.1f}x)")
            bonus += 10.0

    if len(bars_3m) >= 3:
        b1, b2, b3 = bars_3m[-3], bars_3m[-2], bars_3m[-1]
        v1, v2, v3 = float(b1[5]), float(b2[5]), float(b3[5])
        if v2 > 0 and (v3 / v2) < C3_VOLUME_CLIFF_RATIO:
            vol_cliff_trap = True
            tags.append("3M_VOL_CLIFF")
        b2_inside_b1 = (float(b2[4]) <= float(b1[2])) and (float(b2[4]) >= float(b1[3]))
        b3_above_b2 = float(b3[4]) > float(b2[2])
        if b2_inside_b1 and b3_above_b2:
            tags.append("3M_PAUSE_BREAKOUT")
            bonus += 12.0
        if v1 > 0 and v2 > v1 and v3 > v2:
            tags.append("3M_CLIMAX_WARN")
            bonus -= 8.0

    return {
        "vol_cliff_trap": vol_cliff_trap,
        "intraday_bonus": bonus,
        "intraday_tags": "+".join(tags) if tags else "CLEAN",
    }


def evaluate_s4_snapshot(
    universe: dict[str, dict],
    quotes: dict[str, dict],
    now: datetime,
    hist_cache: dict[str, dict | None],
    catalysts: dict[str, str],
    alerted_symbols: set[str],
    nifty_pct: float | None,
) -> tuple[list[dict], list[dict]]:
    today_str = now.strftime("%Y-%m-%d")
    mins = now.hour * 60 + now.minute
    req_vol_surge = MIN_VOL_SURGE_EARLY if mins < (9 * 60 + 45) else MIN_VOL_SURGE_RATIO
    nifty_weak = (nifty_pct is not None) and (nifty_pct < MIN_NIFTY50_PCT)

    stage1 = []
    for sym, q in quotes.items():
        if sym not in universe or sym in alerted_symbols:
            continue
        ltp, prev_c, op, hi, lo = q["price"], q["prev_close"], q["open"], q["high"], q["low"]
        vol, atp, buy_q, sell_q, uc = q["volume"], q["atp"], q["buy_qty"], q["sell_qty"], q["uc_limit"]
        if ltp <= MIN_PRICE or prev_c <= MIN_PRICE or op <= 0 or vol <= 0 or atp <= 0 or uc <= 0:
            continue

        band = detect_uc_band(prev_c, uc)
        if band not in (10, 20):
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
        if band == 20:
            if not (BAND20_MIN_GAIN <= gain_pct <= BAND20_MAX_GAIN) or room_to_uc_pct < BAND20_MIN_ROOM_UC:
                continue
        else:
            if not (BAND10_MIN_GAIN <= gain_pct <= BAND10_MAX_GAIN) or room_to_uc_pct < BAND10_MIN_ROOM_UC:
                continue

        if live_turnover_cr < DYNAMIC_LIVE_CR_FLOOR:
            continue
        if ltp <= op or ltp_vs_atp_pct < MIN_LTP_VS_ATP_PCT or clv < MIN_CLV:
            continue
        if bid_ask_ratio < MIN_BID_ASK_RATIO:
            continue

        stage1.append({
            "symbol": sym,
            "instrument_key": universe[sym]["instrument_key"],
            "uc_band": band,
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

    stage1.sort(key=lambda x: ((20 if x["symbol"] in catalysts else 0) + min(x["bid_ask_ratio"], 8.0) * x["live_turnover_cr"]), reverse=True)
    finalists = stage1[:20]

    qualified, evaluated = [], []
    for cand in finalists:
        sym, ikey = cand["symbol"], cand["instrument_key"]
        if sym not in hist_cache:
            hist_cache[sym] = compute_pre_uc_dna(fetch_upstox_daily_history(ikey, today_str), cand["prev_close"])
            time.sleep(0.04)
        hmeta = hist_cache.get(sym)
        if not hmeta:
            continue

        avg_vol_20d = hmeta["avg_vol_20d"]
        avg20d_cr = hmeta["avg20d_cr"]
        req_live_cr = round(max(DYNAMIC_LIVE_CR_FLOOR, DYNAMIC_LIVE_CR_MULT * avg20d_cr), 2)
        vol_surge_x = round(cand["day_vol"] / avg_vol_20d, 2)
        bid_depth_vs_20d = round(cand["total_buy_qty"] / avg_vol_20d, 2)
        cat_kw = catalysts.get(sym, "")

        reasons = []
        if avg20d_cr < MIN_AVG20D_CR:
            reasons.append(f"avg20d={avg20d_cr}Cr<{MIN_AVG20D_CR}Cr")
        if avg20d_cr > MAX_AVG20D_CR:
            reasons.append(f"avg20d={avg20d_cr}Cr>{MAX_AVG20D_CR}Cr")
        if cand["live_turnover_cr"] < req_live_cr:
            reasons.append(f"live={cand['live_turnover_cr']}Cr<{req_live_cr}Cr")
        if vol_surge_x < req_vol_surge:
            reasons.append(f"vol={vol_surge_x}x<{req_vol_surge}x")
        if bid_depth_vs_20d < MIN_BID_DEPTH_VS_20D:
            reasons.append(f"depth={bid_depth_vs_20d}<{MIN_BID_DEPTH_VS_20D}")
        if hmeta["ret_5d_pct"] > MAX_5D_RETURN_PCT:
            reasons.append(f"ret5d={hmeta['ret_5d_pct']}%>{MAX_5D_RETURN_PCT}%")
        if nifty_weak and not (vol_surge_x >= OVERRIDE_DECOUPLE_VOL and cand["bid_ask_ratio"] >= OVERRIDE_DECOUPLE_BA):
            reasons.append(f"nifty={nifty_pct}%_guard")

        intra = {"vol_cliff_trap": False, "intraday_bonus": 0.0, "intraday_tags": "SKIPPED"}
        if not reasons:
            b3 = fetch_intraday_bars(ikey, today_str, tf_min=3)
            b1 = fetch_intraday_bars(ikey, today_str, tf_min=1)
            intra = analyze_intraday_3m_and_1m(b3, b1)
            time.sleep(0.04)
            if intra["vol_cliff_trap"]:
                reasons.append("3m_vol_cliff_trap")

        score = (
            min(cand["bid_ask_ratio"], 8.0) * 6.0
            + min(vol_surge_x, 12.0) * 3.5
            + min(bid_depth_vs_20d, 2.0) * 5.0
            + (12.0 if hmeta["spike_then_dry"] else (6.0 if hmeta["has_big_candle"] else 0.0))
            + (10.0 if hmeta["has_t1_wakeup"] else 0.0)
            + (6.0 if hmeta["has_vol_drain"] else 0.0)
            + (6.0 if hmeta["dist_52w_high_pct"] >= 10.0 else 0.0)
            + (8.0 if cand["uc_band"] == 20 else 0.0)
            + (20.0 if cat_kw else 0.0)
            + intra["intraday_bonus"]
        )
        score = round(score, 1)

        enriched = {
            **cand,
            "avg_vol_20d": int(avg_vol_20d),
            "avg20d_cr": avg20d_cr,
            "req_live_cr": req_live_cr,
            "vol_surge_x": vol_surge_x,
            "bid_depth_vs_20d": bid_depth_vs_20d,
            "ret_5d_pct": hmeta["ret_5d_pct"],
            "dist_52w_high_pct": hmeta["dist_52w_high_pct"],
            "dna_tags": hmeta["dna_tags"],
            "intraday_tags": intra["intraday_tags"],
            "catalyst": cat_kw or "NONE",
            "s4_uc_score": score,
            "block_reason": "; ".join(reasons),
        }
        evaluated.append(enriched)
        if not reasons:
            qualified.append(enriched)

    qualified.sort(key=lambda x: (x["s4_uc_score"], x["vol_surge_x"]), reverse=True)
    evaluated.sort(key=lambda x: (x["s4_uc_score"], x["vol_surge_x"]), reverse=True)
    return qualified, evaluated


def _fire_s4_alert(pick: dict, slot_label: str, now: datetime, nifty_pct: float | None) -> dict:
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")
    apx = pick["ltp"]
    sl_init = round(apx * (1.0 + INITIAL_STOP_PCT / 100.0), 2)
    be_px = round(apx * (1.0 + BREAKEVEN_TRIGGER_PCT / 100.0), 2)
    t35_px = round(apx * (1.0 + PROFIT_LOCK_TRIGGER_PCT / 100.0), 2)
    t5_px = round(apx * (1.0 + TRAIL_TRIGGER_PCT / 100.0), 2)
    nifty_str = f"{nifty_pct:+.2f}%" if nifty_pct is not None else "N/A"
    cat_line = f"• 📰 *NEWS CATALYST:* `{pick['catalyst']}`\n" if pick["catalyst"] != "NONE" else ""

    msg = (
        f"🔥 *[S4 — DAILY UC HUNTER | {slot_label}] ({now.strftime('%I:%M:%S %p IST')})*\n"
        f"*{pick['symbol']}* ({pick['uc_band']}% Band) — Entry *₹{apx}* (*+{pick['gain_pct']}%*) | S4 Score: *{pick['s4_uc_score']}*\n"
        f"{cat_line}"
        f"• Vol Surge: *{pick['vol_surge_x']}x* 20D avg | Live Money: *₹{pick['live_turnover_cr']} Cr* (Req ₹{pick['req_live_cr']} Cr | Avg ₹{pick['avg20d_cr']} Cr)\n"
        f"• Bid/Ask: *{pick['bid_ask_ratio']}x* (Depth {pick['bid_depth_vs_20d']}x) | ATP: ₹{pick['atp']} ({pick['ltp_vs_atp_pct']:+.2f}%) | CLV: {pick['clv']}\n"
        f"• UC Limit: *₹{pick['uc_limit']}* (Room: *{pick['room_to_uc_pct']}%*) | 5D: {pick['ret_5d_pct']:+.1f}% | Nifty50: {nifty_str}\n"
        f"• Pre-UC DNA: `{pick['dna_tags']}` | Intraday: `{pick['intraday_tags']}`\n"
        f"• *Stepped Capital Protection:* SL *-1.5%* (*₹{sl_init}*) → BE @+2% (*₹{be_px}*) → +1.5% @+3.5% (*₹{t35_px}*) → Trail @+5% (*₹{t5_px}*)"
    )
    send_telegram(msg)

    append_csv_rows(ALERTS_LOG_CSV, S4_ALERTS_HEADERS, [{
        "date": today_str, "time_ist": time_str, "strategy": "S4_DAILY_UC_HUNTER", "slot": slot_label,
        "symbol": pick["symbol"], "uc_band": pick["uc_band"], "prev_close": pick["prev_close"],
        "day_open": pick["day_open"], "open_gap_pct": pick["open_gap_pct"], "alert_price": apx,
        "day_high_at_alert": pick["day_high"], "gain_pct": pick["gain_pct"],
        "vol_surge_x": pick["vol_surge_x"], "live_turnover_cr": pick["live_turnover_cr"],
        "req_live_cr": pick["req_live_cr"], "avg20d_cr": pick["avg20d_cr"], "clv": pick["clv"],
        "atp": pick["atp"], "ltp_vs_atp_pct": pick["ltp_vs_atp_pct"],
        "bid_ask_ratio": pick["bid_ask_ratio"], "bid_depth_vs_20d": pick["bid_depth_vs_20d"],
        "uc_limit": pick["uc_limit"], "room_to_uc_pct": pick["room_to_uc_pct"],
        "ret_5d_pct": pick["ret_5d_pct"], "dna_tags": pick["dna_tags"],
        "intraday_tags": pick["intraday_tags"], "catalyst": pick["catalyst"],
        "s4_uc_score": pick["s4_uc_score"], "nifty50_pct": nifty_pct if nifty_pct is not None else "",
        "eod_high": "", "eod_close": "", "max_gain_from_alert_pct": "", "close_pnl_from_alert_pct": "",
        "exit_stage": "OPEN", "exit_price": "", "exit_pnl_pct": "", "status": "PENDING_EOD",
    }])

    return {
        **pick, "slot": slot_label, "alerted_today": True, "alert_price": apx,
        "alert_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "post_high": apx, "post_low": apx, "active_sl_price": sl_init,
        "sl_stage": "INITIAL_-1.5%", "be_notified": False, "profit_lock_notified": False,
        "trail_notified": False, "uc_notified": False, "exited": False,
        "exit_stage": "OPEN", "exit_price": 0.0, "exit_pnl_pct": 0.0,
    }


def apply_stepped_trail_step(stock: dict, ltp: float, uc_limit: float, now_label: str) -> list[str]:
    if stock.get("exited"):
        return []
    msgs = []
    sym = stock["symbol"]
    entry_px = float(stock["alert_price"])
    stock["post_high"] = round(max(float(stock.get("post_high") or entry_px), ltp), 2)
    stock["post_low"] = round(min(float(stock.get("post_low") or entry_px), ltp), 2)
    peak_pct = round(((stock["post_high"] - entry_px) / entry_px) * 100.0, 2)
    live_pct = round(((ltp - entry_px) / entry_px) * 100.0, 2)

    if not stock.get("uc_notified") and uc_limit > 0 and ltp >= uc_limit * 0.998:
        stock["uc_notified"] = stock["trail_notified"] = stock["profit_lock_notified"] = stock["be_notified"] = True
        trail_sl = round(max(entry_px * 1.035, stock["post_high"] * (1.0 - TRAIL_GAP_PCT / 100.0)), 2)
        stock["active_sl_price"] = max(float(stock["active_sl_price"]), trail_sl)
        stock["sl_stage"] = "UC_TRAIL"
        msgs.append(f"🚀 *[S4] UPPER CIRCUIT HIT ({now_label})*\n• *{sym}* locked at ₹{ltp} (Entry ₹{entry_px}) | Gain *+{live_pct}%* | Trail SL *₹{stock['active_sl_price']}*")
        return msgs

    if peak_pct >= TRAIL_TRIGGER_PCT:
        new_sl = round(max(entry_px * 1.035, stock["post_high"] * (1.0 - TRAIL_GAP_PCT / 100.0)), 2)
        if new_sl > float(stock["active_sl_price"]):
            stock["active_sl_price"] = new_sl
        stock["sl_stage"] = "DYNAMIC_TRAIL"
        if not stock.get("trail_notified"):
            stock["trail_notified"] = stock["profit_lock_notified"] = stock["be_notified"] = True
            msgs.append(f"🎯 *[S4] TARGET HIT (+5%) — TRAIL ACTIVE ({now_label})*\n• *{sym}* ₹{ltp} (Entry ₹{entry_px}) | Peak *+{peak_pct}%* | SL *₹{stock['active_sl_price']}*")
    elif peak_pct >= PROFIT_LOCK_TRIGGER_PCT and not stock.get("profit_lock_notified"):
        stock["profit_lock_notified"] = stock["be_notified"] = True
        stock["active_sl_price"] = max(float(stock["active_sl_price"]), round(entry_px * 1.015, 2))
        stock["sl_stage"] = "PROFIT_LOCK_+1.5%"
        msgs.append(f"💰 *[S4] PROFIT LOCKED (+1.5%) ({now_label})*\n• *{sym}* hit ₹{stock['post_high']} (*+{peak_pct}%*) | Move SL → *₹{stock['active_sl_price']}*")
    elif peak_pct >= BREAKEVEN_TRIGGER_PCT and not stock.get("be_notified"):
        stock["be_notified"] = True
        stock["active_sl_price"] = max(float(stock["active_sl_price"]), round(entry_px, 2))
        stock["sl_stage"] = "BREAKEVEN_0%"
        msgs.append(f"🔒 *[S4] BREAKEVEN LOCKED (0.0%) ({now_label})*\n• *{sym}* hit ₹{stock['post_high']} (*+{peak_pct}%*) | Move SL → Cost *₹{stock['active_sl_price']}*")

    active_sl = float(stock["active_sl_price"])
    if ltp <= active_sl:
        stock["exited"] = True
        stock["exit_price"] = round(ltp, 2)
        stock["exit_pnl_pct"] = live_pct
        stage = stock["sl_stage"]
        if stage == "INITIAL_-1.5%":
            stock["exit_stage"] = "INITIAL_SL_HIT"
            msgs.append(f"⚠️ *[S4] STOP LOSS HIT (-1.5%) ({now_label})*\n• *{sym}* ₹{ltp} (Entry ₹{entry_px}) | *{live_pct:+.2f}%*")
        elif stage == "BREAKEVEN_0%":
            stock["exit_stage"] = "BREAKEVEN_EXIT"
            msgs.append(f"🛡️ *[S4] BREAKEVEN EXIT ({now_label})*\n• *{sym}* ₹{ltp} (Entry ₹{entry_px}) | *{live_pct:+.2f}%* (Peak +{peak_pct}%)")
        else:
            stock["exit_stage"] = "PROFIT_TRAIL_EXIT"
            msgs.append(f"✅ *[S4] TRAILING PROFIT EXIT ({now_label})*\n• *{sym}* ₹{ltp} (Entry ₹{entry_px}) | Locked *{live_pct:+.2f}%* (Peak +{peak_pct}%)")
    return msgs


def _update_active_s4_trades(state: dict, quotes: dict[str, dict], now: datetime) -> bool:
    changed = False
    for s in state.get("alerted_stocks", []):
        if s.get("exited"):
            continue
        q = quotes.get(s["symbol"])
        if not q or q["price"] <= 0:
            continue
        msgs = apply_stepped_trail_step(s, q["price"], float(q.get("uc_limit") or s.get("uc_limit") or 0.0), now.strftime("%I:%M %p IST"))
        if msgs:
            changed = True
            for m in msgs:
                send_telegram(m)
    return changed


def run_s4_live_session():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    print(f"[S4 {now.strftime('%H:%M:%S')}] Starting S4 ALL-LEARNINGS DAILY UC HUNTER (v1.0)...", flush=True)

    state = load_today_state() or {
        "date": today_str, "morning_slot_used": False, "alerts_sent": 0, "alerted_stocks": [], "finalists": [],
    }
    hard_cutoff = now.replace(hour=HARD_CUTOFF_HOUR, minute=HARD_CUTOFF_MINUTE, second=0, microsecond=0)
    if now >= hard_cutoff and state["alerts_sent"] == 0:
        print(f"[S4 {now.strftime('%H:%M:%S')}] Past 14:32 IST hard cutoff with 0 alerts. Exiting cleanly.", flush=True)
        return

    universe = load_mid_smallcap_universe()
    all_keys = [v["instrument_key"] for v in universe.values()]
    wait_until_time(SCAN_START_HOUR, SCAN_START_MINUTE, SCAN_START_SECOND, "S4 9:18-14:30 Daily UC Hunter")

    scan_deadline = now_ist().replace(hour=SCAN_END_HOUR, minute=SCAN_END_MINUTE, second=SCAN_END_SECOND, microsecond=0)
    track_deadline = now_ist().replace(hour=LIVE_TRACK_END_HOUR, minute=LIVE_TRACK_END_MINUTE, second=0, microsecond=0)

    hist_cache: dict[str, dict | None] = {}
    catalysts: dict[str, str] = {}
    last_cat_ts = 0.0
    scan_num = 0

    while True:
        loop_now = now_ist()
        if loop_now >= track_deadline:
            break
        t0 = time.time()
        can_scan = (loop_now <= scan_deadline) and (state["alerts_sent"] < MAX_ALERTS_PER_DAY)
        mins = loop_now.hour * 60 + loop_now.minute
        in_morning_slot = mins < MORNING_SLOT_END_MIN
        waiting_for_midday_slot = in_morning_slot and state["morning_slot_used"]

        if can_scan and not waiting_for_midday_slot:
            scan_num += 1
            if (time.time() - last_cat_ts) >= 300.0:
                catalysts = fetch_nse_catalyst_symbols()
                last_cat_ts = time.time()

            nifty_pct = fetch_nifty50_change_pct()
            quotes = fetch_upstox_quotes_batch(all_keys)
            state_changed = _update_active_s4_trades(state, quotes, loop_now)

            alerted_syms = {s["symbol"] for s in state["alerted_stocks"]}
            hits, evaluated = evaluate_s4_snapshot(universe, quotes, loop_now, hist_cache, catalysts, alerted_syms, nifty_pct)
            if evaluated:
                state["finalists"] = evaluated[:20]

            print(
                f"[S4 {loop_now.strftime('%H:%M:%S')}] Scan #{scan_num} ({time.time()-t0:.1f}s, Nifty={nifty_pct}): "
                f"finalists={len(evaluated)} | QUALIFIED={len(hits)} | Sent={state['alerts_sent']}/{MAX_ALERTS_PER_DAY}",
                flush=True,
            )

            if hits:
                top_pick = hits[0]
                slot_lbl = "SLOT-1 MORNING" if in_morning_slot else f"SLOT-{state['alerts_sent']+1} MIDDAY/NEWS"
                alerted_stock = _fire_s4_alert(top_pick, slot_lbl, loop_now, nifty_pct)
                state["alerted_stocks"].append(alerted_stock)
                state["alerts_sent"] += 1
                if in_morning_slot:
                    state["morning_slot_used"] = True
                state_changed = True

                append_csv_rows(UNIVERSE_LOG_CSV, S4_UNIVERSE_HEADERS, [{
                    "date": today_str, "captured_time_ist": loop_now.strftime("%H:%M:%S"),
                    "symbol": r["symbol"], "uc_band": r["uc_band"], "prev_close": r["prev_close"],
                    "day_open": r["day_open"], "open_gap_pct": r["open_gap_pct"], "ltp": r["ltp"],
                    "gain_pct": r["gain_pct"], "vol_surge_x": r["vol_surge_x"],
                    "live_turnover_cr": r["live_turnover_cr"], "req_live_cr": r["req_live_cr"],
                    "avg20d_cr": r["avg20d_cr"], "clv": r["clv"], "bid_ask_ratio": r["bid_ask_ratio"],
                    "room_to_uc_pct": r["room_to_uc_pct"], "ret_5d_pct": r["ret_5d_pct"],
                    "dna_tags": r["dna_tags"], "intraday_tags": r["intraday_tags"],
                    "catalyst": r["catalyst"], "s4_uc_score": r["s4_uc_score"],
                    "block_reason": r.get("block_reason", ""),
                } for r in evaluated[:15]])

            if state_changed:
                save_state(state)
                git_sync_records(f"S4 update ({today_str}, {state['alerts_sent']} alerts)")
        else:
            open_trades = [s for s in state["alerted_stocks"] if not s.get("exited")]
            if not open_trades and (loop_now > scan_deadline or state["alerts_sent"] >= MAX_ALERTS_PER_DAY):
                break
            if open_trades:
                q_track = fetch_upstox_quotes_batch([s["instrument_key"] for s in open_trades])
                if _update_active_s4_trades(state, q_track, loop_now):
                    save_state(state)
                    git_sync_records(f"S4 trail update {loop_now.strftime('%H:%M IST')}")

        sleep_for = max(5.0, SCAN_POLL_INTERVAL_SEC - (time.time() - t0))
        time.sleep(min(sleep_for, max(1.0, (track_deadline - now_ist()).total_seconds())))

    if state["alerts_sent"] == 0:
        save_state(state)
        send_telegram(f"ℹ️ *[S4] 9:18–2:30 DAILY UC HUNTER COMPLETE ({today_str})*\n0 stocks passed S4 dual-band institutional UC rules today.")
        git_sync_records(f"S4 scan complete ({today_str}, 0 alerts)")


def run_s4_audit():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    state = load_today_state()
    if not state:
        return
    all_tracked = list(state.get("alerted_stocks", []))
    alerted_syms = {s["symbol"] for s in all_tracked}
    for f in state.get("finalists", []):
        if f["symbol"] not in alerted_syms:
            all_tracked.append({**f, "alerted_today": False, "alert_price": 0.0, "slot": ""})
    if not all_tracked:
        return

    quotes = fetch_upstox_quotes_batch([s["instrument_key"] for s in all_tracked if s.get("instrument_key")])
    eod_map = {}
    audit_rows = []
    for meta in all_tracked:
        sym = meta["symbol"]
        q = quotes.get(sym)
        if not q or q["price"] <= 0:
            continue
        dh, dc = round(float(q["high"]), 2), round(float(q["price"]), 2)
        cpx = float(meta.get("alert_price") or meta.get("ltp") or 0.0)
        eod_map[sym] = (dh, dc, meta.get("exit_stage", "OPEN"), meta.get("exit_price", 0.0), meta.get("exit_pnl_pct", 0.0))
        audit_rows.append({
            "date": today_str, "symbol": sym, "uc_band": meta.get("uc_band", ""), "slot": meta.get("slot", ""),
            "prev_close": meta["prev_close"], "captured_price": cpx, "gain_at_capture_pct": meta["gain_pct"],
            "vol_surge_x": meta["vol_surge_x"], "live_turnover_cr": meta["live_turnover_cr"],
            "avg20d_cr": meta["avg20d_cr"], "bid_ask_ratio": meta["bid_ask_ratio"],
            "dna_tags": meta.get("dna_tags", ""), "intraday_tags": meta.get("intraday_tags", ""),
            "catalyst": meta.get("catalyst", "NONE"), "s4_uc_score": meta.get("s4_uc_score", 0.0),
            "day_high": dh, "day_close": dc,
            "gain_from_capture_to_high_pct": round(((dh - cpx) / cpx) * 100.0, 2) if cpx > 0 else 0.0,
            "gain_from_capture_to_close_pct": round(((dc - cpx) / cpx) * 100.0, 2) if cpx > 0 else 0.0,
            "alerted": bool(meta.get("alerted_today")),
            "exit_stage": meta.get("exit_stage", ""), "exit_pnl_pct": meta.get("exit_pnl_pct", ""),
        })
    append_csv_rows(AUDIT_LOG_CSV, S4_AUDIT_HEADERS, audit_rows)

    outcomes = []
    if os.path.exists(ALERTS_LOG_CSV):
        with open(ALERTS_LOG_CSV, "r", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        updated = False
        for row in rows:
            if row.get("date") == today_str and row.get("status") == "PENDING_EOD" and row["symbol"] in eod_map:
                h, c, ex_st, ex_px, ex_pnl = eod_map[row["symbol"]]
                apx = float(row["alert_price"])
                mg = round(((h - apx) / apx) * 100.0, 2)
                cpnl = round(((c - apx) / apx) * 100.0, 2)
                eff = float(ex_pnl) if ex_st != "OPEN" else cpnl
                row["eod_high"], row["eod_close"] = h, c
                row["max_gain_from_alert_pct"], row["close_pnl_from_alert_pct"] = mg, cpnl
                row["exit_stage"], row["exit_price"], row["exit_pnl_pct"] = ex_st, (ex_px if ex_st != "OPEN" else c), eff
                row["status"] = "PROFIT_TRAILED" if ex_st == "PROFIT_TRAIL_EXIT" else ("BREAKEVEN_SAVED" if ex_st == "BREAKEVEN_EXIT" else ("INITIAL_SL_LOSS" if ex_st == "INITIAL_SL_HIT" else ("GREEN_CLOSE" if cpnl > 0 else "LOSS")))
                outcomes.append((row["symbol"], row["slot"], apx, mg, cpnl, eff, row["status"]))
                updated = True
        if updated:
            with open(ALERTS_LOG_CSV, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=S4_ALERTS_HEADERS)
                w.writeheader()
                w.writerows(rows)

    lines = [f"📊 *[S4] DAILY UC HUNTER — EOD AUDIT ({today_str})*\n"]
    if outcomes:
        for sym, slt, apx, mg, cpnl, eff, st in outcomes:
            lines.append(f"• *{sym}* ({slt}) @ ₹{apx}: Peak +{mg}% | Close {cpnl:+.2f}% | Trail *{eff:+.2f}%* ({st.replace('_', ' ')})")
    else:
        lines.append("_No [S4] alerts fired today._")
    send_telegram("\n".join(lines))
    git_sync_records(f"S4 EOD Audit {today_str}")


def run_s4_health_check():
    print(f"[{now_ist().isoformat()}] S4 ALL-LEARNINGS DAILY UC HUNTER (v1.0) Health Check:", flush=True)
    uni = load_mid_smallcap_universe()
    print(f"  - Universe OK: {len(uni)} stocks | Dual-Band 10% & 20% | Dynamic Floor max(₹{DYNAMIC_LIVE_CR_FLOOR}Cr, {DYNAMIC_LIVE_CR_MULT}x Avg20D)", flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["auto", "live", "audit", "check"], default="auto")
    args = ap.parse_args()
    if args.mode == "check":
        run_s4_health_check()
    elif args.mode == "audit":
        run_s4_audit()
    elif args.mode == "live":
        run_s4_live_session()
    else:
        now = now_ist()
        if now.hour * 60 + now.minute >= 15 * 60 + 30:
            run_s4_audit()
        else:
            run_s4_live_session()
