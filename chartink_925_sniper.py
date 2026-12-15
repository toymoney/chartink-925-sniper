import argparse
import csv
import gzip
import io
import json
import os
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import pandas as pd
import requests
import yfinance as yf
from playwright.sync_api import sync_playwright

# ==============================================================================
# CONFIGURATION — CHARTINK 925 BLASTER (LIVE CONTINUOUS TRACKER)
# ==============================================================================
IST = timezone(timedelta(hours=5, minutes=30))
UPSTOX_QUOTE_URL = "https://api.upstox.com/v2/market-quote/quotes"
UPSTOX_NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
NSE_EQUITY_URLS = [
    "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv",
    "https://archives.nseindia.com/content/equities/EQUITY_L.csv",
]

STATE_FILE = "morning_925_watchlist.json"
RECORDS_DIR = "records"
ALERTS_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_alerts_log.csv")
AUDIT_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_audit.csv")
UNIVERSE_LOG_CSV = os.path.join(RECORDS_DIR, "chartink_925_universe.csv")

# Step 1: Safety Guardrails (Chartink already filters Large Caps & ETFs)
ETF_SUFFIXES = ("BEES", "IETF", "ETF", "GOLD", "PSUBK", "LIQUID", "NIFTY")
MAX_AVG_TURNOVER_20D_CR = 120.0  # Raised from 15 Cr -> keeps liquid mid/small-cap movers (IVALUE 44Cr, QUICKHEAL 50Cr, ZENTEC 81Cr)
MIN_PRICE = 20.0                 # Skip sub-₹20 penny stocks
MAX_OPEN_GAP_PCT = 6.0           # Raised from 3% -> keeps gap-and-dip runners (IVALUE +4.75%, QUICKHEAL +3.11%)

# Step 2A: Instant 9:25 AM UC Ignition Filter (HPL-grade supply vacuum + volume surge)
MIN_VOL_OPEN_RATIO = 1.00        # First 15m vol >= 1.00x full-day 20D avg (keeps HPL 1.15x/81.5x, kills PANAMAPET 0.60x)
MIN_GAIN_AT_925_PCT = 2.0        # Up at least +2.0% at 9:25 AM
MAX_GAIN_AT_925_PCT = 11.0       # Avoid chasing stocks already near +20% UC
STEP2A_MAX_AVG_TURNOVER_CR = 5.0 # Thin-float supply cap for instant 9:25 AM UC alerts (HPL ₹1.5Cr vs PANAMAPET ₹6.5Cr)
STEP2A_MIN_CLV = 0.85            # Must stay pinned in top 15% of opening range (HPL 0.94-0.96 vs PANAMAPET 0.78)
MIN_BUY_SELL_RATIO_20D = 1.20    # Prior 20D accumulation vs distribution volume ratio >= 1.20x
GAP_EXHAUSTION_MIN_GAP = 3.0     # When open_gap >= 3.0%, apply blow-off guard
GAP_EXHAUSTION_MAX_GAIN = 8.5    # Skip gap-up stocks already > +8.5% (blocks climax tops like KOLTEPATIL)
GAP_EXHAUSTION_MAX_VOL = 10.0    # Skip >10x gap-up vol ONLY if Bid/Ask < 2.0x or LTP <= ATP (lets HPL 5.2x B/A fire)

# Step 2B: Intraday Sudden Breakout Filter (on recorded 9:25 AM stocks, until 2:30 PM IST)
SUDDEN_BLAST_15M_VEL = 0.65      # Sudden 15m volume burst >= 0.65x full-day 20D avg vol
SUDDEN_BLAST_MIN_GAIN = 3.5      # At least +3.5% from prev close
SUDDEN_BLAST_MAX_GAIN = 13.0     # Not already near circuit / exhausted
MIN_INTRADAY_CLV = 0.75          # Must hold in top 25% of day's range (no fading)
NEW_BREAKOUT_CUTOFF_HOUR = 14    # No new breakout alerts after 2:30 PM IST
NEW_BREAKOUT_CUTOFF_MINUTE = 30

# Chartink Backtest 9:25 AM Polling Window (starts at 9:27 AM IST, checks every 1 minute)
# Fetches ONLY the exact "DD-MM-YYYY 9:25 am" timestamp from Chartink's Backtest section.
# Runs a second 9:35:15 AM Backtest safety merge to catch late-populating 9:25 AM rows.
BACKTEST_POLL_START_HOUR = 9
BACKTEST_POLL_START_MINUTE = 27
BACKTEST_POLL_START_SECOND = 0
BACKTEST_POLL_INTERVAL_SEC = 60  # Poll Chartink backtest every 1 minute
BACKTEST_POLL_DEADLINE_HOUR = 9
BACKTEST_POLL_DEADLINE_MINUTE = 35
BACKTEST_MERGE_HOUR = 9
BACKTEST_MERGE_MINUTE = 35
BACKTEST_MERGE_SECOND = 15
TARGET_BACKTEST_HOUR = 9
TARGET_BACKTEST_MINUTE = 25

# Angle 1-3: Live Order-Book Microstructure & UC Conviction Guardrails (Upstox primary)
MIN_LTP_VS_ATP_PCT = 0.0         # LTP must be >= ATP (VWAP) — buyers paying above average cost
MIN_BID_ASK_RATIO = 1.50         # Total buy qty >= 1.50x total sell qty (blocks heavy sell walls)
MIN_BID_DEPTH_VS_20D = 0.25      # Live total_buy_qty >= 25% of 20D avg daily shares (blocks thin/fake order books)
MIN_ROOM_TO_UC_PCT = 5.0         # At least 5% room left to upper circuit (skips 5% band & already-locked stocks)

# Target & Stop-Loss Tracking (Strictly POST-ALERT live price tracking)
TARGET_MILESTONE_PCT = 5.0       # +5.0% from exact live alert_price
STOP_INVALIDATION_PCT = -2.5     # -2.5% from exact live alert_price
MAX_ALERTS_PER_DAY = 3           # Show #1 TOP UC PICK + up to 2 comparison picks (flip STRICT_TOP_1_ONLY = True for strictly 1)
STRICT_TOP_1_ONLY = False        # Set True once 5-day microstructure CSV audit locks in the #1 UC formula

# Live Loop Settings (Starts ~9:12 AM, waits for 9:25 AM, runs until 3:00 PM IST -> clean exit before 350m job timeout)
POLL_INTERVAL_SECONDS = 120      # Check live prices every 2 minutes
LIVE_LOOP_END_HOUR = 15
LIVE_LOOP_END_MINUTE = 0         # Stop live loop cleanly at 3:00 PM IST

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


_UPSTOX_ALERTED = {"sent": False}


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
    """Commits watchlist & CSV records mid-day when running in GitHub Actions.
    Retries with pull --rebase so a push never silently fails on a non-fast-forward."""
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
        for attempt in range(1, 5):
            push = subprocess.run(["git", "push"], capture_output=True, text=True)
            if push.returncode == 0:
                return
            print(f"Git push attempt {attempt} failed: {(push.stderr or push.stdout)[:200]}", flush=True)
            rb = subprocess.run(["git", "pull", "--rebase", "--autostash"], capture_output=True, text=True)
            if rb.returncode != 0:
                subprocess.run(["git", "rebase", "--abort"], check=False)
                print(f"Git rebase failed: {(rb.stderr or rb.stdout)[:200]}", flush=True)
            time.sleep(3 * attempt)
        send_telegram("⚠️ CHARTINK 925 BLASTER: could not push records to GitHub after 4 tries (data is still in this run's logs).")
    except Exception as e:
        print(f"Git sync skipped: {e}")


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
            print("Telegram Markdown parse warning — retrying cleanly as plain text...", flush=True)
            r = requests.post(
                url,
                json={"chat_id": chat_id, "text": message},
                timeout=15,
            )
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


def is_etf_symbol(sym: str) -> bool:
    s = sym.upper().strip()
    return any(s.endswith(sfx) or s.startswith(sfx) for sfx in ETF_SUFFIXES)


def _extract_symbols_from_json(obj, found: list[str]):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k.lower() in ("nsecode", "nse_code", "symbol") and isinstance(v, str):
                code = v.strip().upper()
                if re.fullmatch(r"[A-Z0-9&-]{2,20}", code):
                    found.append(code)
            else:
                _extract_symbols_from_json(v, found)
    elif isinstance(obj, list):
        for item in obj:
            _extract_symbols_from_json(item, found)


def fetch_chartink_symbols() -> list[str]:
    """Opens CHARTINK_URL in headless Chromium (Playwright) — NO scan_clause needed."""
    scan_url = os.getenv("CHARTINK_URL", "").strip()
    if not scan_url:
        raise RuntimeError("Missing CHARTINK_URL secret.")

    intercepted_codes: list[str] = []
    dom_codes: list[str] = []

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        context = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            viewport={"width": 1366, "height": 900},
        )
        page = context.new_page()

        def handle_response(response):
            try:
                if response.request.resource_type in ("xhr", "fetch"):
                    ct = response.headers.get("content-type", "")
                    if "json" in ct or "process" in response.url or "screener" in response.url:
                        data = response.json()
                        _extract_symbols_from_json(data, intercepted_codes)
            except Exception:
                pass

        page.on("response", handle_response)
        page.goto(scan_url, wait_until="domcontentloaded", timeout=45_000)

        try:
            page.wait_for_selector("table tbody tr", timeout=20_000)
        except Exception:
            pass
        page.wait_for_timeout(3_000)

        try:
            selects = page.locator("select")
            for idx in range(selects.count()):
                sel = selects.nth(idx)
                opts = sel.locator("option").all_inner_texts()
                for target in ("100", "200", "500", "All"):
                    if target in [o.strip() for o in opts]:
                        sel.select_option(label=target)
                        page.wait_for_timeout(1_500)
                        break
        except Exception:
            pass

        for _ in range(15):
            page_syms = page.evaluate(
                """() => {
                    const out = [];
                    const rows = document.querySelectorAll('table tbody tr');
                    for (const tr of rows) {
                        const links = tr.querySelectorAll('a[href]');
                        let foundInRow = false;
                        for (const a of links) {
                            const href = a.getAttribute('href') || '';
                            const mParam = href.match(/[?&]symbol=([A-Z0-9&-]+)/i);
                            if (mParam) {
                                out.push(mParam[1].toUpperCase());
                                foundInRow = true;
                                break;
                            }
                            const txt = (a.innerText || '').trim().toUpperCase();
                            if (/^[A-Z0-9&-]{2,20}$/.test(txt) && !txt.includes(' ')) {
                                out.push(txt);
                                foundInRow = true;
                                break;
                            }
                        }
                        if (foundInRow) continue;
                        const cells = Array.from(tr.querySelectorAll('td')).map(td => (td.innerText || '').trim());
                        for (const c of cells) {
                            if (/^(?=.*[A-Z])[A-Z0-9&-]{2,20}$/.test(c)) {
                                out.push(c);
                                break;
                            }
                        }
                    }
                    return out;
                }"""
            )
            before_len = len(dom_codes)
            for s in page_syms:
                if s not in dom_codes:
                    dom_codes.append(s)

            next_btn = page.locator(
                "button:has-text('Next'):not([disabled]), "
                "a:has-text('Next'):not(.disabled), "
                "li.next:not(.disabled) a, "
                "button[aria-label='Next']:not([disabled]), "
                "button[aria-label='Next Page']:not([disabled])"
            ).first
            try:
                if next_btn.count() > 0 and next_btn.is_visible() and next_btn.is_enabled():
                    next_btn.click()
                    page.wait_for_timeout(1_200)
                    if len(dom_codes) == before_len:
                        break
                else:
                    break
            except Exception:
                break

        browser.close()

    raw_list = intercepted_codes if len(intercepted_codes) >= len(dom_codes) else dom_codes

    symbols = []
    seen = set()
    for code in raw_list:
        c = code.strip().upper()
        if c and c not in seen and not is_etf_symbol(c):
            seen.add(c)
            symbols.append(c)

    print(
        f"Chartink Playwright fetch complete: {len(symbols)} equity symbols "
        f"(JSON hits={len(set(intercepted_codes))}, DOM hits={len(set(dom_codes))}).",
        flush=True,
    )
    return symbols




def _parse_chartink_timestamp(ts) -> datetime | None:
    """Converts Chartink backtest timestamp (epoch ms/s or string) into IST datetime."""
    if ts is None:
        return None
    if isinstance(ts, (int, float)):
        val = float(ts)
        if val > 1e12:
            val /= 1000.0
        try:
            # Chartink epoch timestamps can be UTC; convert to IST
            return datetime.fromtimestamp(val, tz=timezone.utc).astimezone(IST)
        except Exception:
            return None
    if isinstance(ts, str):
        s = ts.strip().lower()
        for fmt in (
            "%d-%m-%Y %I:%M %p",
            "%d-%m-%Y %H:%M",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M",
            "%d/%m/%Y %I:%M %p",
            "%d/%m/%Y %H:%M",
        ):
            try:
                return datetime.strptime(s, fmt).replace(tzinfo=IST)
            except Exception:
                continue
    return None


CHARTINK_META_WORDS = {
    "SMALLCAP", "MIDCAP", "LARGECAP", "MICROCAP", "MEGACAP",
    "ENERGY", "SERVICES", "INDUSTRIALS", "FINANCIALS", "TEXTILES",
    "FMCG", "REALTY", "MEDIA", "BANK", "BANKS", "MISCELLANEOUS",
    "HEALTHCARE", "CHEMICALS", "METALS", "AUTO", "INDICES", "INDEX",
    "TELECOM", "IT", "UTILITIES", "MATERIALS", "INFRASTRUCTURE",
    "PHARMA", "CEMENT", "POWER", "DEFENCE", "CO-WORKING", "RETAIL",
    "CONSUMER", "CAPITAL", "COMMODITIES", "DIVERSIFIED", "NA", "N/A",
    "TRANSPORTATION", "LOGISTICS", "TRADING", "PAPER", "MINING",
    "PACKAGING", "PLASTICS", "JEWELLERY", "SHIPPING", "ENGINEERING",
    "HOSPITALITY", "EDUCATION", "AVIATION", "AGRO", "FERTILIZERS",
    "SUGAR", "TYRES", "FOOTWEAR", "CABLES", "ELECTRONICS", "SOFTWARE",
    "HARDWARE", "CONGLOMERATE", "CONSTRUCTION", "INSURANCE", "FINANCE",
    "TECHNOLOGY", "AGRICULTURE", "HOTELS", "TOURISM", "PAINTS",
}


def _extract_tickers_from_backtest_bucket(bucket) -> list[str]:
    """
    Extracts clean NSE equity tickers from a single Chartink backtest bucket.
    Handles Chartink's [SYM, price, Marketcap, Sector, ...] stride cleanly so
    metadata labels like SMALLCAP / MIDCAP / ENERGY / SERVICES are never mixed in.
    """
    out = []
    if not isinstance(bucket, list) or not bucket:
        return out

    # Format 1: List of dicts [{"nsecode": "SYM1", ...}]
    if isinstance(bucket[0], dict):
        for item in bucket:
            if isinstance(item, dict):
                for k in ("nsecode", "nse_code", "symbol", "stock"):
                    v = item.get(k)
                    if isinstance(v, str):
                        code = v.strip().upper()
                        if (
                            re.fullmatch(r"(?=.*[A-Z])[A-Z0-9&-]{2,20}", code)
                            and code not in CHARTINK_META_WORDS
                            and not is_etf_symbol(code)
                        ):
                            out.append(code)
                        break
        return out

    # Format 2: Flat list with numeric prices right after each ticker: ["BEPL", 123.4, "Smallcap", "Chemicals", ...]
    has_numbers = any(isinstance(x, (int, float)) for x in bucket)
    if has_numbers:
        for i, item in enumerate(bucket):
            if isinstance(item, str) and i + 1 < len(bucket) and isinstance(bucket[i + 1], (int, float)):
                code = item.strip().upper()
                if (
                    re.fullmatch(r"(?=.*[A-Z])[A-Z0-9&-]{2,20}", code)
                    and code not in CHARTINK_META_WORDS
                    and not is_etf_symbol(code)
                ):
                    out.append(code)
        if out:
            return out

    # Format 3: Plain list of ticker strings (fallback with metadata word filter)
    for item in bucket:
        if isinstance(item, str):
            code = item.strip().upper()
            if (
                re.fullmatch(r"(?=.*[A-Z])[A-Z0-9&-]{2,20}", code)
                and code not in CHARTINK_META_WORDS
                and not is_etf_symbol(code)
            ):
                out.append(code)
    return out


def _find_925_in_backtest_json(payload, target_date_str: str, allow_latest_925: bool = False) -> tuple[str | None, list[str]]:
    """
    Parses Chartink /backtest/process JSON payload to find symbols for exact 9:25 AM IST.
    Returns (matched_timestamp_label, symbols_list).
    """
    if not isinstance(payload, dict):
        return None, []

    # Format A: Classic & modern Chartink backtest JSON -> metaData[0].tradeTimes + aggregatedStockList
    meta_list = payload.get("metaData") or payload.get("metadata")
    agg_list = payload.get("aggregatedStockList") or payload.get("aggregated_stock_list")

    if isinstance(meta_list, list) and meta_list and isinstance(agg_list, list):
        trade_times = meta_list[0].get("tradeTimes") if isinstance(meta_list[0], dict) else None
        if isinstance(trade_times, list) and len(trade_times) == len(agg_list):
            latest_925_match = (None, [])
            for ts, bucket in zip(trade_times, agg_list):
                dt = _parse_chartink_timestamp(ts)
                if dt is None:
                    continue
                if dt.hour == TARGET_BACKTEST_HOUR and dt.minute == TARGET_BACKTEST_MINUTE:
                    syms = _extract_tickers_from_backtest_bucket(bucket)
                    label = dt.strftime("%d-%m-%Y %I:%M %p IST")
                    if dt.strftime("%Y-%m-%d") == target_date_str:
                        return label, list(dict.fromkeys(syms))
                    if allow_latest_925 and syms:
                        latest_925_match = (label, list(dict.fromkeys(syms)))
            if allow_latest_925 and latest_925_match[0]:
                return latest_925_match

    # Format B: Row-oriented JSON list with date + nsecode/symbol fields
    rows = payload.get("data")
    if isinstance(rows, list) and rows and isinstance(rows[0], dict):
        matched_syms = []
        matched_label = None
        for r in rows:
            dt_val = r.get("date") or r.get("time") or r.get("timestamp")
            dt = _parse_chartink_timestamp(dt_val)
            if dt and dt.hour == TARGET_BACKTEST_HOUR and dt.minute == TARGET_BACKTEST_MINUTE:
                if dt.strftime("%Y-%m-%d") == target_date_str or allow_latest_925:
                    for k in ("nsecode", "nse_code", "symbol"):
                        v = r.get(k)
                        if isinstance(v, str):
                            c = v.strip().upper()
                            if re.fullmatch(r"(?=.*[A-Z])[A-Z0-9&-]{2,20}", c) and not is_etf_symbol(c):
                                matched_syms.append(c)
                                matched_label = dt.strftime("%d-%m-%Y %I:%M %p IST")
                            break
        if matched_syms:
            return matched_label, list(dict.fromkeys(matched_syms))

    return None, []


def fetch_chartink_backtest_925(target_date_str: str | None = None, allow_latest_925: bool = False) -> tuple[str | None, list[str]]:
    """
    Opens CHARTINK_URL in Playwright and extracts the EXACT 9:25 AM stock list
    from Chartink's Backtest section (intercepting /backtest/process JSON first,
    with DOM table click fallback). Returns (matched_label, symbols).
    """
    scan_url = os.getenv("CHARTINK_URL", "").strip()
    if not scan_url:
        raise RuntimeError("Missing CHARTINK_URL secret.")

    if not target_date_str:
        target_date_str = now_ist().strftime("%Y-%m-%d")

    target_ddmmyyyy = datetime.strptime(target_date_str, "%Y-%m-%d").strftime("%d-%m-%Y")
    target_dom_pattern = f"{target_ddmmyyyy} 9:25 am"

    backtest_payloads = []

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        context = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            viewport={"width": 1366, "height": 900},
        )
        page = context.new_page()

        def handle_response(response):
            try:
                if response.request.resource_type in ("xhr", "fetch"):
                    url_l = response.url.lower()
                    if "backtest" in url_l or "process" in url_l:
                        data = response.json()
                        if isinstance(data, dict) and (
                            "aggregatedStockList" in data
                            or "metaData" in data
                            or "backtest" in url_l
                        ):
                            backtest_payloads.append(data)
            except Exception:
                pass

        page.on("response", handle_response)
        page.goto(scan_url, wait_until="domcontentloaded", timeout=45_000)

        # Scroll down so Chartink triggers/loads the Backtest Results section
        page.wait_for_timeout(4_000)
        try:
            page.evaluate("window.scrollTo(0, document.body.scrollHeight * 0.65)")
            page.wait_for_timeout(3_500)
        except Exception:
            pass

        # 1) Check intercepted /backtest/process JSON payloads first (contains 100% of symbols!)
        for payload in backtest_payloads:
            label, syms = _find_925_in_backtest_json(payload, target_date_str, allow_latest_925=allow_latest_925)
            if label and syms:
                browser.close()
                print(f"Chartink Backtest JSON hit for [{label}]: {len(syms)} equity symbols.", flush=True)
                return label, syms

        # 2) DOM Fallback: look for the "DD-MM-YYYY 9:25 am" cell/link in Backtest table & click it
        dom_syms: list[str] = []
        matched_dom_label = None
        try:
            locator_str = f"text=/{re.escape(target_ddmmyyyy)}\\s+9:25\\s*am/i"
            cell = page.locator(locator_str).first
            if cell.count() == 0 and allow_latest_925:
                cell = page.locator("text=/\\d{2}-\\d{2}-\\d{4}\\s+9:25\\s*am/i").first

            if cell.count() > 0:
                matched_dom_label = cell.inner_text().strip()
                cell.click()
                page.wait_for_timeout(2_500)

                for _ in range(15):
                    page_syms = page.evaluate(
                        """() => {
                            const out = [];
                            const rows = document.querySelectorAll('table tbody tr');
                            for (const tr of rows) {
                                const text = (tr.innerText || '');
                                if (!/9:25\\s*am/i.test(text)) continue;
                                const links = tr.querySelectorAll('a[href]');
                                for (const a of links) {
                                    const txt = (a.innerText || '').trim().toUpperCase();
                                    if (/^(?=.*[A-Z])[A-Z0-9&-]{2,20}$/.test(txt)) {
                                        out.push(txt);
                                        break;
                                    }
                                }
                            }
                            return out;
                        }"""
                    )
                    before = len(dom_syms)
                    for s in page_syms:
                        if s not in dom_syms and not is_etf_symbol(s):
                            dom_syms.append(s)

                    next_btn = page.locator("button:has-text('Next'):not([disabled]), a:has-text('Next'):not(.disabled)").first
                    if next_btn.count() > 0 and next_btn.is_visible() and next_btn.is_enabled():
                        next_btn.click()
                        page.wait_for_timeout(1_000)
                        if len(dom_syms) == before:
                            break
                    else:
                        break
        except Exception:
            pass

        browser.close()

    if dom_syms:
        print(f"Chartink Backtest DOM hit for [{matched_dom_label}]: {len(dom_syms)} equity symbols.", flush=True)
        return matched_dom_label, dom_syms

    return None, []


def poll_backtest_until_925_appears() -> list[str]:
    """
    Waits until 9:27:00 AM IST, then polls Chartink's Backtest section every 1 minute
    until today's exact 'DD-MM-YYYY 9:25 am' result appears (up to 9:35 AM IST).
    If not found by 9:35 AM IST, falls back cleanly to live Chartink scrape.
    """
    wait_until_time(
        BACKTEST_POLL_START_HOUR,
        BACKTEST_POLL_START_MINUTE,
        BACKTEST_POLL_START_SECOND,
        "Chartink 9:25 AM Backtest 1-minute polling",
    )

    today_str = now_ist().strftime("%Y-%m-%d")
    attempt = 0

    while True:
        now = now_ist()
        attempt += 1
        print(
            f"[{now.strftime('%H:%M:%S')}] Backtest Poll #{attempt}: checking Chartink Backtest for {today_str} 9:25 AM...",
            flush=True,
        )
        try:
            label, syms = fetch_chartink_backtest_925(target_date_str=today_str, allow_latest_925=False)
            if label and syms:
                print(
                    f"[{now_ist().strftime('%H:%M:%S')}] SUCCESS! Captured exact [{label}] backtest list ({len(syms)} symbols).",
                    flush=True,
                )
                return syms
            else:
                print(f"[{now_ist().strftime('%H:%M:%S')}] {today_str} 9:25 AM not yet on Chartink Backtest.", flush=True)
        except Exception as e:
            print(f"[{now_ist().strftime('%H:%M:%S')}] Backtest poll warning: {e}", flush=True)

        # Check deadline (9:35 AM IST)
        now_check = now_ist()
        if (now_check.hour > BACKTEST_POLL_DEADLINE_HOUR) or (
            now_check.hour == BACKTEST_POLL_DEADLINE_HOUR and now_check.minute >= BACKTEST_POLL_DEADLINE_MINUTE
        ):
            print(
                f"[{now_check.strftime('%H:%M:%S')}] Reached 9:35 AM deadline without Backtest 9:25 AM row. "
                "Falling back to live Chartink table scrape.",
                flush=True,
            )
            return fetch_chartink_symbols()

        time.sleep(BACKTEST_POLL_INTERVAL_SEC)


def fetch_isin_map() -> dict[str, str]:
    """
    Loads NSE equity symbol -> ISIN (or instrument_key suffix) mapping.
    Primary: Upstox's official CloudFront NSE.json.gz master (cloud-friendly, never WAF-blocked).
    Backup : NSE EQUITY_L.csv archive with browser headers.
    """
    if not os.getenv("UPSTOX_ACCESS_TOKEN", "").strip():
        return {}

    # Source 1: Official Upstox NSE Instrument Master (CloudFront CDN)
    try:
        r = requests.get(
            UPSTOX_NSE_INSTRUMENTS_URL,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=25,
        )
        r.raise_for_status()
        raw_bytes = gzip.decompress(r.content) if r.content[:2] == b"\x1f\x8b" else r.content
        items = json.loads(raw_bytes.decode("utf-8"))
        mapping: dict[str, str] = {}
        for item in items:
            if item.get("segment") != "NSE_EQ":
                continue
            itype = str(item.get("instrument_type", "")).upper()
            if itype not in ("EQ", "BE", "BZ", "SM", "ST", ""):
                continue
            sym = str(item.get("trading_symbol", "")).strip().upper()
            ikey = str(item.get("instrument_key", "")).strip()
            if sym and ikey.startswith("NSE_EQ|"):
                isin = ikey.split("|", 1)[1].strip()
                # Prefer EQ series if duplicate symbol exists
                if sym not in mapping or itype == "EQ":
                    mapping[sym] = isin
        if mapping:
            print(f"Instrument map loaded from Upstox NSE.json.gz: {len(mapping)} NSE_EQ symbols.", flush=True)
            return mapping
    except Exception as e:
        print(f"Upstox NSE.json.gz fetch warning (trying NSE CSV backup): {e}", flush=True)

    # Source 2: NSE EQUITY_L.csv fallback
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        "Accept": "text/csv,text/plain,*/*",
        "Referer": "https://www.nseindia.com/",
    }
    for url in NSE_EQUITY_URLS:
        try:
            r = requests.get(url, headers=headers, timeout=20)
            r.raise_for_status()
            df = pd.read_csv(io.StringIO(r.text))
            df.columns = [c.strip().upper() for c in df.columns]
            if "SERIES" in df.columns:
                df = df[df["SERIES"].str.strip().isin(["EQ", "BE"])]
            isin_col = "ISIN NUMBER" if "ISIN NUMBER" in df.columns else None
            if not isin_col:
                continue
            mapping = {
                str(row["SYMBOL"]).strip().upper(): str(row[isin_col]).strip()
                for _, row in df.iterrows()
                if str(row["SYMBOL"]).strip()
            }
            if mapping:
                print(f"Instrument map loaded from NSE CSV: {len(mapping)} symbols.", flush=True)
                return mapping
        except Exception as e:
            print(f"NSE CSV fetch warning ({url}): {e}", flush=True)
            continue

    print("WARNING: Failed to load ISIN map from both Upstox NSE.json.gz and NSE CSV!", flush=True)
    return {}


def fetch_upstox_live(stocks: list[dict]) -> dict[str, dict]:
    """
    Fetches live NSE quotes, official prev_close, OHLC, and order-book microstructure
    from Upstox v2 API in chunks of 50 keys:
    last_price, prev_close (derived from last_price - net_change / ohlc.close),
    open, high, low, volume, average_price (ATP), total_buy_quantity, total_sell_quantity,
    upper_circuit_limit, lower_circuit_limit.
    """
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token:
        return {}

    keys = list(dict.fromkeys(f"NSE_EQ|{s['isin']}" for s in stocks if s.get("isin")))
    if not keys:
        print(f"Upstox quote skipped: 0 valid ISIN keys matched out of {len(stocks)} symbols.", flush=True)
        return {}

    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    result: dict[str, dict] = {}

    for i in range(0, len(keys), 50):
        chunk = keys[i : i + 50]
        try:
            resp = requests.get(
                UPSTOX_QUOTE_URL,
                headers=headers,
                params={"instrument_key": ",".join(chunk)},
                timeout=15,
            )
            if resp.status_code != 200:
                print(f"Upstox API HTTP {resp.status_code}: {resp.text[:160]}", flush=True)
                if resp.status_code in (401, 403) and not _UPSTOX_ALERTED["sent"]:
                    _UPSTOX_ALERTED["sent"] = True
                    send_telegram(
                        "⚠️ CHARTINK 925 BLASTER: Upstox token rejected (HTTP %d). "
                        "Update the UPSTOX_ACCESS_TOKEN secret. Running on yfinance fallback meanwhile." % resp.status_code
                    )
                continue
            raw = resp.json().get("data", {})
            for _, quote in raw.items():
                sym = str(quote.get("symbol", "")).strip().upper()
                if not sym:
                    continue
                ltp = float(quote.get("last_price") or 0.0)
                ohlc = quote.get("ohlc") or {}
                q_open = float(ohlc.get("open") or 0.0)
                q_high = float(ohlc.get("high") or 0.0)
                q_low = float(ohlc.get("low") or 0.0)
                ohlc_close = float(ohlc.get("close") or 0.0)

                net_chg = quote.get("net_change")
                if ltp > 0 and net_chg is not None:
                    prev_c = round(ltp - float(net_chg), 2)
                elif ohlc_close > 0:
                    prev_c = round(ohlc_close, 2)
                else:
                    prev_c = 0.0

                result[sym] = {
                    "price": ltp,
                    "prev_close": prev_c,
                    "open": q_open,
                    "high": q_high,
                    "low": q_low,
                    "volume": int(quote.get("volume") or 0),
                    "atp": float(quote.get("average_price") or 0.0),
                    "buy_qty": int(quote.get("total_buy_quantity") or 0),
                    "sell_qty": int(quote.get("total_sell_quantity") or 0),
                    "uc_limit": float(quote.get("upper_circuit_limit") or 0.0),
                    "lc_limit": float(quote.get("lower_circuit_limit") or 0.0),
                }
        except Exception as e:
            print(f"Upstox batch warning: {e}", flush=True)
            continue

    print(f"Upstox live quotes fetched: {len(result)}/{len(keys)} symbols.", flush=True)
    return result


def fetch_float_shares_map(symbols: list[str]) -> dict[str, int]:
    """Fetches free-float shares (fallback: sharesOutstanding) in parallel via yfinance."""
    if not symbols:
        return {}

    def _one(sym: str) -> tuple[str, int]:
        try:
            t = yf.Ticker(f"{sym}.NS")
            info = t.info or {}
            fs = info.get("floatShares") or info.get("sharesOutstanding") or 0
            if not fs:
                fi = getattr(t, "fast_info", None)
                if fi is not None:
                    fs = getattr(fi, "shares", 0) or 0
            return sym, int(fs) if fs and fs > 0 else 0
        except Exception:
            return sym, 0

    out: dict[str, int] = {}
    with ThreadPoolExecutor(max_workers=6) as ex:
        for sym, fs in ex.map(_one, symbols):
            out[sym] = fs
    return out


def compute_20d_buy_sell_ratio(hist_df: pd.DataFrame) -> float:
    """
    Splits the prior 20 trading days into Accumulation (Buy) days vs Distribution (Sell) days:
      - Buy day : Close >= Open AND close is in the upper half of the day's range (CLV >= 0.50)
      - Sell day: All other sessions
    Returns buy_vol_20d / sell_vol_20d.
    """
    recent = hist_df.iloc[-20:].copy()
    if recent.empty or "Volume" not in recent.columns:
        return 1.0

    buy_vol = 0.0
    sell_vol = 0.0
    has_ohlc = all(c in recent.columns for c in ("Open", "High", "Low", "Close"))

    for _, row in recent.iterrows():
        vol = float(row.get("Volume") or 0.0)
        if vol <= 0:
            continue
        if has_ohlc:
            op = float(row["Open"])
            hi = float(row["High"])
            lo = float(row["Low"])
            cl = float(row["Close"])
            clv = ((cl - lo) / (hi - lo)) if hi > lo else 0.5
            is_buy = (cl >= op) and (clv >= 0.50)
        else:
            is_buy = True

        if is_buy:
            buy_vol += vol
        else:
            sell_vol += vol

    if sell_vol <= 0:
        return 99.0 if buy_vol > 0 else 1.0
    return round(buy_vol / sell_vol, 2)


def compute_microstructure(
    live_price: float,
    vol_so_far: float,
    upstox_q: dict | None,
    float_shares: int,
    avg_vol_20d: float = 0.0,
) -> dict:
    """Computes ATP spread, Bid/Ask ratio, Bid Depth vs 20D Avg Vol, Room-to-UC %, and Float Absorption %."""
    atp = 0.0
    ltp_vs_atp_pct = 0.0
    buy_qty = 0
    sell_qty = 0
    bid_ask_ratio = 0.0
    bid_depth_vs_20d = 0.0
    uc_limit = 0.0
    room_to_uc_pct = 0.0
    has_upstox = False

    if upstox_q and upstox_q.get("price", 0) > 0:
        has_upstox = True
        atp = round(float(upstox_q.get("atp") or 0.0), 2)
        buy_qty = int(upstox_q.get("buy_qty") or 0)
        sell_qty = int(upstox_q.get("sell_qty") or 0)
        uc_limit = round(float(upstox_q.get("uc_limit") or 0.0), 2)

        if atp > 0:
            ltp_vs_atp_pct = round(((live_price - atp) / atp) * 100.0, 2)
        if sell_qty > 0:
            bid_ask_ratio = round(buy_qty / sell_qty, 2)
        elif buy_qty > 0:
            bid_ask_ratio = 99.0  # Zero sellers / circuit lock
        if avg_vol_20d > 0 and buy_qty > 0:
            bid_depth_vs_20d = round(buy_qty / avg_vol_20d, 2)
        if uc_limit > 0 and live_price > 0:
            room_to_uc_pct = round(((uc_limit - live_price) / live_price) * 100.0, 2)

    float_traded_pct = round((vol_so_far / float_shares) * 100.0, 3) if float_shares > 0 else 0.0

    return {
        "has_upstox": has_upstox,
        "atp": atp,
        "ltp_vs_atp_pct": ltp_vs_atp_pct,
        "total_buy_qty": buy_qty,
        "total_sell_qty": sell_qty,
        "bid_ask_ratio": bid_ask_ratio,
        "bid_depth_vs_20d": bid_depth_vs_20d,
        "uc_limit": uc_limit,
        "room_to_uc_pct": room_to_uc_pct,
        "float_shares": int(float_shares),
        "float_traded_pct": float_traded_pct,
    }


def compute_uc_conviction_score(
    vol_ratio: float,
    clv_now: float,
    ret_5d_pct: float,
    dist_52w_high_pct: float,
    micro: dict,
    buy_sell_ratio_20d: float = 1.0,
    ask_delta_pct: float = 0.0,
) -> float:
    """
    Multi-angle Upper-Circuit Conviction Score (higher = cleaner UC lock potential):
      - Angle 1 (Order Book): Bid/Ask Ratio + Bid Depth vs 20D Vol + LTP above ATP + Ask Shrinkage
      - Angle 2 (Supply Vacuum): Float Absorption % + Opening Volume Velocity + 20D Accumulation + Fresh 5D Base
      - Angle 3 (Overhead Airspace): Distance below 52W high + Room left to UC
    """
    score = 0.0

    # Angle 1: Live Order-Book Absorption (anti-spoof: only credit Bid/Ask when price holds above ATP)
    if micro.get("has_upstox"):
        ltp_atp = micro.get("ltp_vs_atp_pct", 0.0)
        ba = micro.get("bid_ask_ratio", 0.0)
        bd20 = micro.get("bid_depth_vs_20d", 0.0)
        if ltp_atp >= 0.0:
            score += min(ltp_atp, 5.0) * 4.0   # up to +20 pts
            if clv_now >= 0.70:
                score += min(ba, 5.0) * 6.0    # up to +30 pts
                score += min(bd20, 2.0) * 5.0  # up to +10 pts for deep bid queue vs 20D avg vol
        else:
            score -= 15.0  # trading below average traded price = trapped buyers
        if ask_delta_pct <= -15.0 and clv_now >= 0.75:
            score += 8.0   # sellers pulling asks while price holds high

    # Angle 2: Supply Vacuum (Float Absorption + Volume Velocity + 20D Buy/Sell Accumulation + Fresh Base)
    ft = micro.get("float_traded_pct", 0.0)
    score += min(ft, 5.0) * 4.0                # up to +20 pts
    score += min(vol_ratio, 4.0) * 5.0         # up to +20 pts
    score += max(0.0, (clv_now - 0.65)) * 20.0 # up to +7 pts
    score += min(max(buy_sell_ratio_20d - 1.0, 0.0), 2.0) * 4.0  # up to +8 pts for 20D accumulation

    if ret_5d_pct <= 8.0:
        score += 10.0                          # fresh quiet base (HPL style)
    elif ret_5d_pct > 15.0:
        score -= 12.0                          # already rallied hard over 5 days (KOLTEPATIL style)

    # Angle 3: Overhead Airspace (52W High room + UC band room)
    if dist_52w_high_pct >= 15.0:
        score += 8.0
    elif dist_52w_high_pct < 6.0:
        score -= 8.0

    room_uc = micro.get("room_to_uc_pct", 0.0)
    if micro.get("has_upstox") and room_uc >= 8.0:
        score += 6.0

    return round(score, 1)


def extract_ticker_df(data: pd.DataFrame, yf_sym: str, total_syms: int) -> pd.DataFrame:
    if data is None or data.empty:
        return pd.DataFrame()
    if total_syms == 1:
        return data
    if isinstance(data.columns, pd.MultiIndex):
        if yf_sym in data.columns.get_level_values(0):
            return data[yf_sym]
        return pd.DataFrame()
    return data


def load_today_state() -> dict | None:
    if not os.path.exists(STATE_FILE):
        return None
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            state = json.load(f)
        if state.get("date") == now_ist().strftime("%Y-%m-%d") and state.get("stocks"):
            return state
    except Exception:
        pass
    return None


def save_state(state: dict):
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


# ==============================================================================
# STEP 1 + STEP 2A: UPSTOX-FIRST 9:25 AM CAPTURE & UC IGNITION ENGINE
# ==============================================================================
def _evaluate_symbols_upstox_first(
    symbols_to_eval: list[str],
    now: datetime,
    stage_label: str,
    remaining_slots: int,
) -> tuple[list[dict], list[dict], list[dict]]:
    """
    Evaluates a list of NSE symbols using Upstox as primary source for official
    prev_close, day_open, high, low, live_ltp, volume, ATP, Bid/Ask, and UC limit.
    Uses yfinance (single-threaded, zero SQLite lock risk) strictly for 20D volume,
    20D Buy/Sell accumulation ratio, 5D return, 52W high, and free-float shares.
    """
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    isin_map = fetch_isin_map()
    has_upstox_token = bool(os.getenv("UPSTOX_ACCESS_TOKEN", "").strip())

    # If official NSE instrument map loaded, drop any leaked Chartink metadata words (e.g., TRANSPORTATION)
    if isin_map:
        clean_syms = [s for s in symbols_to_eval if s in isin_map]
        dropped = [s for s in symbols_to_eval if s not in isin_map]
        if dropped:
            print(f"Filtered out non-NSE/unmapped labels ({len(dropped)}): {dropped[:10]}", flush=True)
        if clean_syms:
            symbols_to_eval = clean_syms

    # 1) Primary Live Quotes & Official NSE prev_close from Upstox
    dummy_stocks = [{"symbol": s, "isin": isin_map.get(s, "")} for s in symbols_to_eval]
    upstox_live = fetch_upstox_live(dummy_stocks)
    upstox_feed_healthy = len(upstox_live) > 0

    if has_upstox_token and not upstox_feed_healthy:
        print(
            "WARNING: Upstox returned 0 live quotes (check if UPSTOX_ACCESS_TOKEN expired!). "
            "Activating automatic yfinance 1m fallback so watchlist is not empty.",
            flush=True,
        )

    # 2) Historical 1Y daily bars (threads=False avoids yfinance SQLite 'database is locked')
    yf_syms = [f"{s}.NS" for s in symbols_to_eval]
    d1 = yf.download(
        yf_syms, period="1y", interval="1d", group_by="ticker",
        auto_adjust=True, threads=False, progress=False
    )

    # Download yfinance 1m bars whenever Upstox token is missing OR Upstox feed failed/returned partial coverage
    d1m = pd.DataFrame()
    if not upstox_feed_healthy or len(upstox_live) < len(symbols_to_eval):
        d1m = yf.download(
            yf_syms, period="1d", interval="1m", group_by="ticker",
            auto_adjust=True, threads=False, progress=False
        )

    float_map = fetch_float_shares_map(symbols_to_eval)

    frozen_stocks: list[dict] = []
    universe_rows: list[dict] = []
    step2a_hits: list[dict] = []

    for sym in symbols_to_eval:
        yf_sym = f"{sym}.NS"
        try:
            df1 = extract_ticker_df(d1, yf_sym, len(yf_syms)).dropna(subset=["Close", "Volume"])
            if len(df1) < 20:
                continue

            last_bar_date = df1.index[-1].strftime("%Y-%m-%d")
            hist_df = df1.iloc[:-1] if last_bar_date == today_str else df1
            if len(hist_df) < 20:
                continue

            yf_prev_close = float(hist_df["Close"].iloc[-1])
            avg_vol_20d = float(hist_df["Volume"].iloc[-20:].mean())
            if avg_vol_20d <= 0:
                continue

            buy_sell_ratio_20d = compute_20d_buy_sell_ratio(hist_df)
            close_5d_ago = float(hist_df["Close"].iloc[-6]) if len(hist_df) >= 6 else float(hist_df["Close"].iloc[0])
            high_52w = float(hist_df["High"].max()) if "High" in hist_df.columns else yf_prev_close

            uq = upstox_live.get(sym)
            if uq and uq["price"] > 0:
                live_ltp = uq["price"]
                prev_close = uq["prev_close"] if uq["prev_close"] > 0 else yf_prev_close
                day_open = uq["open"] if uq["open"] > 0 else live_ltp
                high_so_far = max(uq["high"], live_ltp) if uq["high"] > 0 else live_ltp
                low_so_far = min(uq["low"], live_ltp) if uq["low"] > 0 else live_ltp
                vol_so_far = float(uq["volume"])
            elif not d1m.empty:
                df1m = extract_ticker_df(d1m, yf_sym, len(yf_syms)).dropna(subset=["Open", "High", "Low", "Close", "Volume"])
                if df1m.empty:
                    continue
                prev_close = yf_prev_close
                day_open = float(df1m["Open"].iloc[0])
                live_ltp = float(df1m["Close"].iloc[-1])
                high_so_far = float(df1m["High"].max())
                low_so_far = float(df1m["Low"].min())
                vol_so_far = float(df1m["Volume"].sum())
            else:
                continue

            if prev_close < MIN_PRICE or live_ltp <= 0:
                continue

            avg20d_cr = round((avg_vol_20d * prev_close) / 1e7, 2)
            ret_5d_pct = round(((prev_close - close_5d_ago) / close_5d_ago) * 100.0, 2) if close_5d_ago > 0 else 0.0
            open_gap_pct = round(((day_open - prev_close) / prev_close) * 100.0, 2)
            gain_now = round(((live_ltp - prev_close) / prev_close) * 100.0, 2)
            vol_ratio = round(vol_so_far / avg_vol_20d, 2)
            clv_now = round((live_ltp - low_so_far) / (high_so_far - low_so_far), 2) if high_so_far > low_so_far else 1.0
            dist_52w_high_pct = round(((high_52w - live_ltp) / high_52w) * 100.0, 2) if high_52w > 0 else 0.0

            micro = compute_microstructure(
                live_ltp, vol_so_far, uq, float_map.get(sym, 0), avg_vol_20d=avg_vol_20d
            )
            uc_score = compute_uc_conviction_score(
                vol_ratio, clv_now, ret_5d_pct, dist_52w_high_pct, micro,
                buy_sell_ratio_20d=buy_sell_ratio_20d,
            )

            passed_step1 = (avg20d_cr <= MAX_AVG_TURNOVER_20D_CR) and (open_gap_pct <= MAX_OPEN_GAP_PCT)

            universe_rows.append({
                "date": today_str,
                "captured_time_ist": time_str,
                "symbol": sym,
                "prev_close": round(prev_close, 2),
                "day_open": round(day_open, 2),
                "open_gap_pct": open_gap_pct,
                "price_925": round(live_ltp, 2),
                "high_925": round(high_so_far, 2),
                "vol10m_ratio": vol_ratio,
                "buy_sell_ratio_20d": buy_sell_ratio_20d,
                "avg20d_cr": avg20d_cr,
                "atp": micro["atp"],
                "ltp_vs_atp_pct": micro["ltp_vs_atp_pct"],
                "total_buy_qty": micro["total_buy_qty"],
                "total_sell_qty": micro["total_sell_qty"],
                "bid_ask_ratio": micro["bid_ask_ratio"],
                "bid_depth_vs_20d": micro["bid_depth_vs_20d"],
                "uc_limit": micro["uc_limit"],
                "room_to_uc_pct": micro["room_to_uc_pct"],
                "float_shares": micro["float_shares"],
                "float_traded_pct": micro["float_traded_pct"],
                "ret_5d_pct": ret_5d_pct,
                "dist_52w_high_pct": dist_52w_high_pct,
                "uc_score": uc_score,
                "passed_step1": passed_step1,
            })

            if not passed_step1:
                continue

            entry = {
                "symbol": sym,
                "yf_symbol": yf_sym,
                "isin": isin_map.get(sym, ""),
                "prev_close": round(prev_close, 2),
                "day_open": round(day_open, 2),
                "open_gap_pct": open_gap_pct,
                "price_925": round(live_ltp, 2),
                "high_925": round(high_so_far, 2),
                "avg_vol_20d": int(avg_vol_20d),
                "avg20d_cr": avg20d_cr,
                "vol10m_ratio": vol_ratio,
                "buy_sell_ratio_20d": buy_sell_ratio_20d,
                "float_shares": micro["float_shares"],
                "float_traded_pct": micro["float_traded_pct"],
                "ret_5d_pct": ret_5d_pct,
                "dist_52w_high_pct": dist_52w_high_pct,
                "atp": micro["atp"],
                "ltp_vs_atp_pct": micro["ltp_vs_atp_pct"],
                "total_buy_qty": micro["total_buy_qty"],
                "total_sell_qty": micro["total_sell_qty"],
                "prev_sell_qty": micro["total_sell_qty"],
                "bid_ask_ratio": micro["bid_ask_ratio"],
                "bid_depth_vs_20d": micro["bid_depth_vs_20d"],
                "uc_limit": micro["uc_limit"],
                "room_to_uc_pct": micro["room_to_uc_pct"],
                "uc_score": uc_score,
                "alerted_today": False,
                "alerted_stage": "",
                "alert_price": 0.0,
                "alert_time": "",
                "post_high": 0.0,
                "post_low": 0.0,
                "hit_5pct_notified": False,
                "stop_notified": False,
            }

            # Order-book-aware Gap-Exhaustion Guard:
            # Blocks gap-ups > +8.5%, and blocks >10x blow-off vol ONLY when Bid/Ask < 2.0x or LTP <= ATP
            strong_book_override = (
                micro["has_upstox"]
                and micro["bid_ask_ratio"] >= 2.0
                and micro["ltp_vs_atp_pct"] > 0.0
            )
            is_gap_exhausted = (
                open_gap_pct >= GAP_EXHAUSTION_MIN_GAP
                and (
                    gain_now > GAP_EXHAUSTION_MAX_GAIN
                    or (vol_ratio > GAP_EXHAUSTION_MAX_VOL and not strong_book_override)
                )
            )

            # Live Upstox microstructure guardrails (enforced strictly whenever Upstox live feed is healthy)
            micro_ok = True
            if upstox_feed_healthy:
                if not micro["has_upstox"] or micro["atp"] <= 0:
                    micro_ok = False
                elif micro["ltp_vs_atp_pct"] < MIN_LTP_VS_ATP_PCT:
                    micro_ok = False
                elif micro["bid_ask_ratio"] < MIN_BID_ASK_RATIO:
                    micro_ok = False
                elif micro["bid_depth_vs_20d"] < MIN_BID_DEPTH_VS_20D:
                    micro_ok = False
                elif micro["uc_limit"] > 0 and micro["room_to_uc_pct"] < MIN_ROOM_TO_UC_PCT:
                    micro_ok = False

            if (
                not is_gap_exhausted
                and micro_ok
                and avg20d_cr <= STEP2A_MAX_AVG_TURNOVER_CR
                and vol_ratio >= MIN_VOL_OPEN_RATIO
                and buy_sell_ratio_20d >= MIN_BUY_SELL_RATIO_20D
                and MIN_GAIN_AT_925_PCT <= gain_now <= MAX_GAIN_AT_925_PCT
                and clv_now >= STEP2A_MIN_CLV
            ):
                step2a_hits.append({
                    **entry,
                    "alert_price": round(live_ltp, 2),
                    "gain_pct": gain_now,
                    "intraday_clv": clv_now,
                    "day_vol": int(vol_so_far),
                    "day_vol_mult": vol_ratio,
                })

            frozen_stocks.append(entry)
        except Exception as e:
            print(f"Step 1 eval warning for {sym}: {e}", flush=True)
            continue

    step2a_hits.sort(key=lambda x: (x["uc_score"], x["vol10m_ratio"]), reverse=True)
    selected_2a = step2a_hits[:max(0, remaining_slots)]

    alerted_map = {s["symbol"]: s["alert_price"] for s in selected_2a}
    alert_ts = now.strftime("%Y-%m-%d %H:%M:%S")
    for s in frozen_stocks:
        if s["symbol"] in alerted_map:
            apx = alerted_map[s["symbol"]]
            s["alerted_today"] = True
            s["alerted_stage"] = stage_label
            s["alert_price"] = apx
            s["alert_time"] = alert_ts
            s["post_high"] = apx
            s["post_low"] = apx

    return frozen_stocks, universe_rows, selected_2a


def _emit_step2a_alerts(
    selected_2a: list[dict],
    total_recorded: int,
    now: datetime,
    stage_label: str,
    header_title: str,
):
    if not selected_2a:
        return
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    alert_rows = []
    lines = [f"⚡ *{header_title} ({now.strftime('%I:%M %p IST')})*"]
    lines.append(f"_Recorded {total_recorded} small/mid-caps | Ranked by UC Conviction Score:_\n")
    for idx, s in enumerate(selected_2a, 1):
        t5 = round(s["alert_price"] * (1 + TARGET_MILESTONE_PCT / 100.0), 2)
        sl = round(s["alert_price"] * (1 + STOP_INVALIDATION_PCT / 100.0), 2)
        rank_tag = "TOP_1_UC_PICK" if idx == 1 else f"RUNNER_UP_{idx}"
        badge = "🏆 *#1 TOP UC PICK*" if idx == 1 else f"#{idx} _(Comparison)_"
        micro_str = (
            f"   • ATP: ₹{s['atp']} ({s['ltp_vs_atp_pct']:+.2f}%) | Bid/Ask: *{s['bid_ask_ratio']}x* (Depth: {s['bid_depth_vs_20d']}x 20D) | Room UC: {s['room_to_uc_pct']}%\n"
            if s["atp"] > 0
            else ""
        )
        lines.append(
            f"{badge} — *{s['symbol']}* @ ₹{s['alert_price']} (*+{s['gain_pct']}%*) | Score: *{s['uc_score']}*\n"
            f"   • Open Vol: *{s['vol10m_ratio']}x* | 20D B/S: {s['buy_sell_ratio_20d']}x | Float: {s['float_traded_pct']}% | 5D: {s['ret_5d_pct']:+.1f}%\n"
            f"{micro_str}"
            f"   • +5% Target: ₹{t5} | -2.5% Stop: ₹{sl}"
        )
        alert_rows.append({
            "date": today_str,
            "time_ist": time_str,
            "stage": stage_label,
            "rank_tag": rank_tag,
            "symbol": s["symbol"],
            "prev_close": s["prev_close"],
            "day_open": s["day_open"],
            "open_gap_pct": s["open_gap_pct"],
            "high_925": s["high_925"],
            "alert_price": s["alert_price"],
            "gain_pct": s["gain_pct"],
            "vol10m_ratio": s["vol10m_ratio"],
            "buy_sell_ratio_20d": s["buy_sell_ratio_20d"],
            "candle_15m_vel": "",
            "day_vol_mult": s["day_vol_mult"],
            "intraday_clv": s["intraday_clv"],
            "avg20d_cr": s["avg20d_cr"],
            "atp": s["atp"],
            "ltp_vs_atp_pct": s["ltp_vs_atp_pct"],
            "total_buy_qty": s["total_buy_qty"],
            "total_sell_qty": s["total_sell_qty"],
            "bid_ask_ratio": s["bid_ask_ratio"],
            "bid_depth_vs_20d": s["bid_depth_vs_20d"],
            "ask_delta_pct": 0.0,
            "uc_limit": s["uc_limit"],
            "room_to_uc_pct": s["room_to_uc_pct"],
            "float_shares": s["float_shares"],
            "float_traded_pct": s["float_traded_pct"],
            "ret_5d_pct": s["ret_5d_pct"],
            "dist_52w_high_pct": s["dist_52w_high_pct"],
            "uc_score": s["uc_score"],
            "eod_high": "",
            "eod_close": "",
            "max_gain_from_alert_pct": "",
            "close_pnl_from_alert_pct": "",
            "status": "PENDING_EOD",
        })
    append_csv_rows(ALERTS_LOG_CSV, ALERTS_HEADERS, alert_rows)
    send_telegram("\n".join(lines))


def run_step1_and_step2a(override_symbols: list[str] | None = None) -> dict:
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    raw_symbols = override_symbols if override_symbols is not None else fetch_chartink_symbols()

    if not raw_symbols:
        state = {"date": today_str, "captured_at": time_str, "backtest_merged": False, "alerts_sent": 0, "stocks": []}
        save_state(state)
        print("Chartink returned 0 symbols.", flush=True)
        return state

    max_picks = 1 if STRICT_TOP_1_ONLY else MAX_ALERTS_PER_DAY
    frozen_stocks, universe_rows, selected_2a = _evaluate_symbols_upstox_first(
        raw_symbols, now, stage_label="STEP2A_925AM", remaining_slots=max_picks
    )

    append_csv_rows(UNIVERSE_LOG_CSV, UNIVERSE_HEADERS, universe_rows)

    state = {
        "date": today_str,
        "captured_at": time_str,
        "backtest_merged": False,
        "alerts_sent": len(selected_2a),
        "captured_symbols": sorted(set(raw_symbols)),
        "stocks": frozen_stocks,
    }
    save_state(state)

    if selected_2a:
        _emit_step2a_alerts(
            selected_2a,
            len(frozen_stocks),
            now,
            stage_label="STEP2A_925AM",
            header_title="CHARTINK 925 BLASTER — 9:25 AM UC IGNITION",
        )
    else:
        print(f"[{time_str}] Recorded {len(frozen_stocks)} stocks from 9:25 AM Chartink. 0 instant ignition hits.", flush=True)

    git_sync_records("Recorded 9:25 AM watchlist & Step 2A alerts")
    return state


def merge_late_backtest_925_symbols() -> dict | None:
    """
    Safety Pass 2 (9:35:15 AM IST): Re-queries Chartink's exact 'DD-MM-YYYY 9:25 am'
    backtest bucket to capture any delayed 9:25 AM rows that Chartink populated
    between 9:31 AM and 9:35 AM (e.g., the remaining Drilldown symbols).
    """
    state = load_today_state()
    if state is None:
        return run_step1_and_step2a()

    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    existing_syms = {s["symbol"] for s in state.get("stocks", [])} | set(state.get("captured_symbols", []))
    _, bt_syms = fetch_chartink_backtest_925(target_date_str=today_str, allow_latest_925=False)
    new_symbols = [s for s in bt_syms if s not in existing_syms]

    state["backtest_merged"] = True
    if not new_symbols:
        save_state(state)
        print(f"[{time_str}] 9:35 AM backtest safety merge: 0 new late-arriving symbols.", flush=True)
        return state

    print(f"[{time_str}] 9:35 AM backtest safety merge: evaluating {len(new_symbols)} newly populated 9:25 AM symbols...", flush=True)

    alerts_sent_today = int(state.get("alerts_sent", 0))
    max_cap = 1 if STRICT_TOP_1_ONLY else MAX_ALERTS_PER_DAY
    remaining_slots = max(0, max_cap - alerts_sent_today)

    added_stocks, universe_rows, selected_late = _evaluate_symbols_upstox_first(
        new_symbols, now, stage_label="STEP2A_925AM_LATE", remaining_slots=remaining_slots
    )

    append_csv_rows(UNIVERSE_LOG_CSV, UNIVERSE_HEADERS, universe_rows)

    state["stocks"].extend(added_stocks)
    state["captured_symbols"] = sorted(set(state.get("captured_symbols", [])) | set(new_symbols))
    state["alerts_sent"] = alerts_sent_today + len(selected_late)
    save_state(state)

    if selected_late:
        _emit_step2a_alerts(
            selected_late,
            len(added_stocks),
            now,
            stage_label="STEP2A_925AM_LATE",
            header_title="CHARTINK 925 BLASTER — 9:25 AM LATE BACKTEST SYNC",
        )
    else:
        print(f"[{time_str}] 9:35 AM backtest safety merge: added {len(added_stocks)} stocks to watchlist (0 instant hits).", flush=True)

    git_sync_records("Merged delayed 9:25 AM Backtest symbols")
    return state


# ==============================================================================
# STEP 2B: SINGLE LIVE POLL CYCLE (STRICT POST-ALERT TARGET/SL + SUDDEN BLAST)
# ==============================================================================
def run_step2b_single_poll():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    state = load_today_state()
    if state is None:
        print(f"[{time_str}] Initializing today's 9:25 AM watchlist first...", flush=True)
        state = run_step1_and_step2a()

    stocks = state.get("stocks", [])
    if not stocks:
        print(f"[{time_str}] Watchlist is empty.", flush=True)
        return

    upstox_quotes = fetch_upstox_live(stocks)
    yf_syms = [s["yf_symbol"] for s in stocks]
    meta_map = {s["yf_symbol"]: s for s in stocks}

    d15 = yf.download(
        yf_syms, period="1d", interval="15m", group_by="ticker",
        auto_adjust=True, threads=False, progress=False
    )

    mention_tag = os.getenv("TELEGRAM_MENTION", "").strip()
    mention_line = f"{mention_tag} " if mention_tag else ""

    target_hits = []
    stop_hits = []
    sudden_blasts = []

    alerts_sent_today = int(state.get("alerts_sent", 0))
    remaining_blast_slots = max(0, MAX_ALERTS_PER_DAY - alerts_sent_today)

    for yf_sym in yf_syms:
        try:
            meta = meta_map[yf_sym]
            sym = meta["symbol"]
            uq = upstox_quotes.get(sym)
            df = extract_ticker_df(d15, yf_sym, len(yf_syms)).dropna(subset=["Open", "High", "Low", "Close", "Volume"])

            if not df.empty:
                day_high = float(df["High"].max())
                day_low = float(df["Low"].min())
                candle_15m_vol = int(df["Volume"].iloc[-1])
                yf_price = float(df["Close"].iloc[-1])
                yf_day_vol = int(df["Volume"].sum())
            elif uq and uq["price"] > 0:
                # Upstox-only fallback when Yahoo Finance 15m hits HTTP 429 rate-limit
                day_high = max(float(uq.get("high") or 0.0), uq["price"])
                day_low = min(float(uq.get("low") or uq["price"]), uq["price"])
                candle_15m_vol = 0
                yf_price = uq["price"]
                yf_day_vol = int(uq.get("volume") or 0)
            else:
                continue

            if uq and uq["price"] > 0:
                live_price = uq["price"]
                day_vol = max(uq["volume"], yf_day_vol)
                day_high = max(day_high, float(uq.get("high") or live_price), live_price)
                if uq.get("low", 0) > 0:
                    day_low = min(day_low, float(uq["low"]), live_price)
                else:
                    day_low = min(day_low, live_price)
            else:
                live_price = yf_price
                day_vol = yf_day_vol

            micro_now = compute_microstructure(
                live_price, float(day_vol), uq, int(meta.get("float_shares") or 0),
                avg_vol_20d=float(meta.get("avg_vol_20d") or 0),
            )
            prev_sell = int(meta.get("prev_sell_qty") or 0)
            curr_sell = micro_now["total_sell_qty"]
            ask_delta_pct = round(((curr_sell - prev_sell) / prev_sell) * 100.0, 2) if (micro_now["has_upstox"] and prev_sell > 0) else 0.0
            if micro_now["has_upstox"]:
                meta["prev_sell_qty"] = curr_sell

            if live_price <= 0 or meta["avg_vol_20d"] <= 0:
                continue

            # 1) Track ALREADY-ALERTED stocks strictly using live price AFTER alert_time
            if meta.get("alerted_today"):
                entry_px = float(meta.get("alert_price") or meta.get("price_925") or 0)
                if entry_px > 0:
                    prev_post_high = float(meta.get("post_high") or entry_px)
                    prev_post_low = float(meta.get("post_low") or entry_px)
                    post_high = max(prev_post_high, live_price)
                    post_low = min(prev_post_low, live_price)
                    meta["post_high"] = round(post_high, 2)
                    meta["post_low"] = round(post_low, 2)

                    live_pct = round(((live_price - entry_px) / entry_px) * 100, 2)
                    peak_pct = round(((post_high - entry_px) / entry_px) * 100, 2)
                    low_pct = round(((post_low - entry_px) / entry_px) * 100, 2)

                    if not meta.get("hit_5pct_notified") and live_pct >= TARGET_MILESTONE_PCT:
                        meta["hit_5pct_notified"] = True
                        target_hits.append({
                            "symbol": sym,
                            "entry_px": entry_px,
                            "live_price": round(live_price, 2),
                            "peak_pct": peak_pct,
                            "live_pct": live_pct,
                        })
                    elif not meta.get("stop_notified") and live_pct <= STOP_INVALIDATION_PCT:
                        meta["stop_notified"] = True
                        stop_hits.append({
                            "symbol": sym,
                            "entry_px": entry_px,
                            "live_price": round(live_price, 2),
                            "low_pct": low_pct,
                            "live_pct": live_pct,
                        })
                continue

            # 2) Check remaining 9:25 AM watchlist stocks for a SUDDEN BREAKOUT (before 2:00 PM IST only)
            if remaining_blast_slots > 0 and (now.hour < NEW_BREAKOUT_CUTOFF_HOUR or (now.hour == NEW_BREAKOUT_CUTOFF_HOUR and now.minute < NEW_BREAKOUT_CUTOFF_MINUTE)):
                prev_close = meta["prev_close"]
                gain_pct = round(((live_price - prev_close) / prev_close) * 100, 2)
                intraday_clv = round((live_price - day_low) / (day_high - day_low), 2) if day_high > day_low else 1.0
                candle_15m_vel = round(candle_15m_vol / meta["avg_vol_20d"], 2)
                day_vol_mult = round(day_vol / meta["avg_vol_20d"], 2)

                micro_ok_2b = True
                if micro_now["has_upstox"]:
                    if micro_now["atp"] > 0 and micro_now["ltp_vs_atp_pct"] < MIN_LTP_VS_ATP_PCT:
                        micro_ok_2b = False
                    if micro_now["bid_ask_ratio"] < MIN_BID_ASK_RATIO:
                        micro_ok_2b = False
                    if micro_now["bid_depth_vs_20d"] < MIN_BID_DEPTH_VS_20D:
                        micro_ok_2b = False
                    if micro_now["uc_limit"] > 0 and micro_now["room_to_uc_pct"] < MIN_ROOM_TO_UC_PCT:
                        micro_ok_2b = False

                if (
                    micro_ok_2b
                    and live_price > meta["high_925"]
                    and SUDDEN_BLAST_MIN_GAIN <= gain_pct <= SUDDEN_BLAST_MAX_GAIN
                    and intraday_clv >= MIN_INTRADAY_CLV
                    and candle_15m_vel >= SUDDEN_BLAST_15M_VEL
                ):
                    uc_score_2b = compute_uc_conviction_score(
                        candle_15m_vel,
                        intraday_clv,
                        float(meta.get("ret_5d_pct") or 0.0),
                        float(meta.get("dist_52w_high_pct") or 0.0),
                        micro_now,
                        buy_sell_ratio_20d=float(meta.get("buy_sell_ratio_20d") or 1.0),
                        ask_delta_pct=ask_delta_pct,
                    )
                    sudden_blasts.append({
                        **meta,
                        "alert_price": round(live_price, 2),
                        "gain_pct": gain_pct,
                        "intraday_clv": intraday_clv,
                        "candle_15m_vol": candle_15m_vol,
                        "candle_15m_vel": candle_15m_vel,
                        "day_vol": day_vol,
                        "day_vol_mult": day_vol_mult,
                        "atp": micro_now["atp"],
                        "ltp_vs_atp_pct": micro_now["ltp_vs_atp_pct"],
                        "total_buy_qty": micro_now["total_buy_qty"],
                        "total_sell_qty": micro_now["total_sell_qty"],
                        "bid_ask_ratio": micro_now["bid_ask_ratio"],
                        "bid_depth_vs_20d": micro_now["bid_depth_vs_20d"],
                        "ask_delta_pct": ask_delta_pct,
                        "uc_limit": micro_now["uc_limit"],
                        "room_to_uc_pct": micro_now["room_to_uc_pct"],
                        "float_traded_pct": micro_now["float_traded_pct"],
                        "uc_score": uc_score_2b,
                    })
        except Exception:
            continue

    state_changed = False

    if target_hits:
        state_changed = True
        lines = [f"🎯 *CHARTINK 925 BLASTER — TARGET HIT (+5%) ({now.strftime('%I:%M %p IST')})*"]
        if mention_line:
            lines.append(f"{mention_line}Target reached:")
        for t in target_hits:
            lines.append(
                f"• *{t['symbol']}* — Live ₹{t['live_price']} (Entry ₹{t['entry_px']}) | Gain *+{t['live_pct']}%*"
            )
        send_telegram("\n".join(lines))

    if stop_hits:
        state_changed = True
        lines = [f"⚠️ *CHARTINK 925 BLASTER — STOP LOSS HIT (-2.5%) ({now.strftime('%I:%M %p IST')})*"]
        for s_hit in stop_hits:
            lines.append(
                f"• *{s_hit['symbol']}* — Live ₹{s_hit['live_price']} (Entry ₹{s_hit['entry_px']}) | Move *{s_hit['live_pct']}%*"
            )
        send_telegram("\n".join(lines))

    max_cap = 1 if STRICT_TOP_1_ONLY else MAX_ALERTS_PER_DAY
    remaining_blast_slots = max(0, max_cap - alerts_sent_today)

    if sudden_blasts and remaining_blast_slots > 0:
        state_changed = True
        sudden_blasts.sort(key=lambda x: (x.get("uc_score", 0.0), x["candle_15m_vel"]), reverse=True)
        selected_blasts = sudden_blasts[:remaining_blast_slots]

        alerted_map = {s["symbol"]: s["alert_price"] for s in selected_blasts}
        alert_ts = now.strftime("%Y-%m-%d %H:%M:%S")
        for s in state["stocks"]:
            if s["symbol"] in alerted_map:
                apx = alerted_map[s["symbol"]]
                s["alerted_today"] = True
                s["alerted_stage"] = "STEP2B_BLAST"
                s["alert_price"] = apx
                s["alert_time"] = alert_ts
                s["post_high"] = apx
                s["post_low"] = apx
                s["hit_5pct_notified"] = False
                s["stop_notified"] = False
        state["alerts_sent"] = alerts_sent_today + len(selected_blasts)

        alert_rows = []
        lines = [f"💥 *CHARTINK 925 BLASTER — SUDDEN BREAKOUT ({now.strftime('%I:%M %p IST')})*"]
        lines.append("_Recorded 9:25 AM stock broke out with volume & strength:_\n")
        for idx, s in enumerate(selected_blasts, 1):
            t5 = round(s["alert_price"] * (1 + TARGET_MILESTONE_PCT / 100.0), 2)
            sl = round(s["alert_price"] * (1 + STOP_INVALIDATION_PCT / 100.0), 2)
            micro_2b_str = (
                f"   • ATP: ₹{s.get('atp', 0)} ({s.get('ltp_vs_atp_pct', 0):+.2f}%) | Bid/Ask: *{s.get('bid_ask_ratio', 0)}x* | Ask Δ: {s.get('ask_delta_pct', 0):+.1f}%\n"
                if s.get("atp", 0) > 0
                else ""
            )
            lines.append(
                f"{idx}. *{s['symbol']}* — Live ₹{s['alert_price']} (*+{s['gain_pct']}%*) | Score: *{s.get('uc_score', 0)}*\n"
                f"   • 15m Blast Vol: *{s['candle_15m_vel']}x* avg | Broke > ₹{s['high_925']} | CLV: {s['intraday_clv']}\n"
                f"{micro_2b_str}"
                f"   • +5% Target: ₹{t5} | -2.5% Stop: ₹{sl}"
            )
            alert_rows.append({
                "date": today_str,
                "time_ist": time_str,
                "stage": "STEP2B_BLAST",
                "rank_tag": "BREAKOUT_BLAST",
                "symbol": s["symbol"],
                "prev_close": s["prev_close"],
                "day_open": s["day_open"],
                "open_gap_pct": s["open_gap_pct"],
                "high_925": s["high_925"],
                "alert_price": s["alert_price"],
                "gain_pct": s["gain_pct"],
                "vol10m_ratio": s["vol10m_ratio"],
                "buy_sell_ratio_20d": s.get("buy_sell_ratio_20d", 1.0),
                "candle_15m_vel": s["candle_15m_vel"],
                "day_vol_mult": s["day_vol_mult"],
                "intraday_clv": s["intraday_clv"],
                "avg20d_cr": s["avg20d_cr"],
                "atp": s.get("atp", 0.0),
                "ltp_vs_atp_pct": s.get("ltp_vs_atp_pct", 0.0),
                "total_buy_qty": s.get("total_buy_qty", 0),
                "total_sell_qty": s.get("total_sell_qty", 0),
                "bid_ask_ratio": s.get("bid_ask_ratio", 0.0),
                "bid_depth_vs_20d": s.get("bid_depth_vs_20d", 0.0),
                "ask_delta_pct": s.get("ask_delta_pct", 0.0),
                "uc_limit": s.get("uc_limit", 0.0),
                "room_to_uc_pct": s.get("room_to_uc_pct", 0.0),
                "float_shares": s.get("float_shares", 0),
                "float_traded_pct": s.get("float_traded_pct", 0.0),
                "ret_5d_pct": s.get("ret_5d_pct", 0.0),
                "dist_52w_high_pct": s.get("dist_52w_high_pct", 0.0),
                "uc_score": s.get("uc_score", 0.0),
                "eod_high": "",
                "eod_close": "",
                "max_gain_from_alert_pct": "",
                "close_pnl_from_alert_pct": "",
                "status": "PENDING_EOD",
            })
        append_csv_rows(ALERTS_LOG_CSV, ALERTS_HEADERS, alert_rows)
        send_telegram("\n".join(lines))

    save_state(state)
    if state_changed:
        git_sync_records(f"Live update at {time_str} IST")
    else:
        print(f"[{time_str}] Live poll OK: monitoring {len(stocks)} stocks (no new breakout/target/SL).", flush=True)


def wait_until_time(hour: int, minute: int, second: int, reason: str):
    """Holds execution cleanly until the exact IST target time."""
    now = now_ist()
    target = now.replace(hour=hour, minute=minute, second=second, microsecond=0)
    if now < target:
        wait_secs = (target - now).total_seconds()
        print(
            f"[{now.strftime('%H:%M:%S')}] Runner is warm & ready early. "
            f"Waiting {int(wait_secs)}s until {target.strftime('%H:%M:%S IST')} ({reason})...",
            flush=True,
        )
        while True:
            rem = (target - now_ist()).total_seconds()
            if rem <= 0:
                break
            time.sleep(min(15, rem))
        print(f"[{now_ist().strftime('%H:%M:%S')}] Reached {target.strftime('%H:%M:%S IST')}! Proceeding with {reason}.", flush=True)


def wait_until_925am():
    wait_until_time(BACKTEST_POLL_START_HOUR, BACKTEST_POLL_START_MINUTE, BACKTEST_POLL_START_SECOND, "9:27 AM Backtest polling start")


# ==============================================================================
# CONTINUOUS LIVE LOOP (WARM START <9:20 AM -> 9:27 AM 1-MIN BACKTEST POLL -> 3:05 PM IST)
# ==============================================================================
def run_live_session():
    print(f"[{now_ist().strftime('%H:%M:%S')}] Starting CHARTINK 925 BLASTER continuous live session...", flush=True)
    # 1) Wait until 9:27 AM IST, then poll Chartink Backtest every 1 minute until exact 9:25 AM list appears
    state = load_today_state()
    if state is None:
        syms_925 = poll_backtest_until_925_appears()
        state = run_step1_and_step2a(override_symbols=syms_925)

    # 2) Safety Pass 2 at 9:35:15 AM IST: merge any delayed 9:25 AM rows that Chartink populated after 9:31 AM
    now_after = now_ist()
    if state is not None and not state.get("backtest_merged") and now_after.hour < 10:
        wait_until_time(
            BACKTEST_MERGE_HOUR,
            BACKTEST_MERGE_MINUTE,
            BACKTEST_MERGE_SECOND,
            "9:35 AM Backtest 9:25 AM safety merge",
        )
        merge_late_backtest_925_symbols()

    # 3) Stay running live until 3:00 PM IST (safe under GitHub's 350-minute job cap)
    while True:
        now = now_ist()
        if (now.hour > LIVE_LOOP_END_HOUR) or (now.hour == LIVE_LOOP_END_HOUR and now.minute >= LIVE_LOOP_END_MINUTE):
            print(f"[{now.strftime('%H:%M:%S')}] Reached {LIVE_LOOP_END_HOUR:02d}:{LIVE_LOOP_END_MINUTE:02d} IST. Ending live loop cleanly.", flush=True)
            break

        try:
            run_step2b_single_poll()
        except Exception as e:
            print(f"[{now.strftime('%H:%M:%S')}] Poll warning (will retry in {POLL_INTERVAL_SECONDS}s): {e}", flush=True)

        time.sleep(POLL_INTERVAL_SECONDS)


# ==============================================================================
# STEP 3: EOD BACKEND AUDIT (3:47 PM IST)
# ==============================================================================
def run_step3_audit():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    state = load_today_state()
    if not state or not state.get("stocks"):
        print("No watchlist recorded today.", flush=True)
        return

    stocks = state["stocks"]
    yf_syms = [s["yf_symbol"] for s in stocks]
    meta_map = {s["yf_symbol"]: s for s in stocks}

    d1 = yf.download(
        yf_syms, period="2d", interval="1d", group_by="ticker",
        auto_adjust=True, threads=False, progress=False
    )

    eod_prices = {}
    audit_rows = []
    winners = []

    for yf_sym in yf_syms:
        try:
            meta = meta_map[yf_sym]
            df = extract_ticker_df(d1, yf_sym, len(yf_syms)).dropna(subset=["High", "Close"])
            if df.empty:
                continue
            day_high = round(float(df["High"].iloc[-1]), 2)
            day_close = round(float(df["Close"].iloc[-1]), 2)
            eod_prices[meta["symbol"]] = (day_high, day_close)

            p925 = meta["price_925"]
            gain_high_925 = round(((day_high - p925) / p925) * 100, 2)
            gain_close_925 = round(((day_close - p925) / p925) * 100, 2)

            audit_rows.append({
                "date": today_str,
                "symbol": meta["symbol"],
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
                "float_traded_pct": meta.get("float_traded_pct", 0.0),
                "ret_5d_pct": meta.get("ret_5d_pct", 0.0),
                "dist_52w_high_pct": meta.get("dist_52w_high_pct", 0.0),
                "room_to_uc_pct": meta.get("room_to_uc_pct", 0.0),
                "uc_score": meta.get("uc_score", 0.0),
                "day_high": day_high,
                "day_close": day_close,
                "gain_from_925_to_high_pct": gain_high_925,
                "gain_from_925_to_close_pct": gain_close_925,
                "alerted_stage": meta.get("alerted_stage", ""),
            })
            if gain_high_925 >= 5.0:
                winners.append((meta["symbol"], gain_high_925, gain_close_925, meta.get("alerted_stage", "")))
        except Exception:
            continue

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
                    max_g = round(((h - apx) / apx) * 100, 2)
                    close_pnl = round(((c - apx) / apx) * 100, 2)
                    status = "HIT_5PCT_TARGET" if max_g >= 5.0 else ("GREEN_CLOSE" if close_pnl > 0 else "LOSS")
                    row["eod_high"] = h
                    row["eod_close"] = c
                    row["max_gain_from_alert_pct"] = max_g
                    row["close_pnl_from_alert_pct"] = close_pnl
                    row["status"] = status
                    alert_outcomes.append((sym, row["stage"], apx, max_g, close_pnl, status))
                    updated = True
        if updated:
            with open(ALERTS_LOG_CSV, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=ALERTS_HEADERS)
                writer.writeheader()
                writer.writerows(all_rows)

    lines = [f"📊 *CHARTINK 925 BLASTER — EOD AUDIT ({today_str})*\n"]
    if alert_outcomes:
        lines.append("*Live Alerts Verified (From Alert Price):*")
        for sym, stg, apx, mg, cpnl, st in alert_outcomes:
            lines.append(f"• *{sym}* ({stg.replace('_', ' ')}) @ ₹{apx}: Max +{mg}% | Close {cpnl:+.2f}% ({st.replace('_', ' ')})")
        lines.append("")
    else:
        lines.append("_No alerts fired today._\n")

    winners.sort(key=lambda x: x[1], reverse=True)
    if winners:
        lines.append("*All 9:25 AM Stocks Moving >= +5%:*")
        for sym, gh, gc, stg in winners:
            tag = f"✅ {stg.replace('_', ' ')}" if stg else "⚪ Missed"
            lines.append(f"• *{sym}*: High +{gh}% | Close {gc:+.2f}% ({tag})")
    else:
        lines.append(f"_0 of {len(stocks)} morning stocks gained >= 5% today._")

    send_telegram("\n".join(lines))
    git_sync_records(f"EOD Audit {today_str}")


def run_health_check():
    now = now_ist()
    scan_url = os.getenv("CHARTINK_URL", "").strip()
    has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip())
    has_upstox = bool(os.getenv("UPSTOX_ACCESS_TOKEN", "").strip())
    print(f"[{now.isoformat()}] CHARTINK 925 BLASTER (v7.7 — Upstox-First + CloudFront Master) — Health Check:", flush=True)
    print(f"  - CHARTINK_URL Secret Present: {bool(scan_url)}", flush=True)
    print(f"  - Telegram Secrets Present   : {has_tg}", flush=True)
    print(f"  - Upstox Token Present       : {has_upstox}", flush=True)
    if has_upstox:
        imap = fetch_isin_map()
        test_sym = "RELIANCE" if "RELIANCE" in imap else (next(iter(imap), "") if imap else "")
        if test_sym:
            q_test = fetch_upstox_live([{"symbol": test_sym, "isin": imap[test_sym]}])
            if test_sym in q_test and q_test[test_sym].get("price", 0) > 0:
                qt = q_test[test_sym]
                print(
                    f"  - Upstox Live Quote Test OK  : {test_sym} LTP=₹{qt['price']} prev_close=₹{qt['prev_close']} ATP=₹{qt['atp']}",
                    flush=True,
                )
            else:
                print("  - Upstox Live Quote Test FAIL: 0 quotes returned (refresh UPSTOX_ACCESS_TOKEN!)", flush=True)
    if scan_url:
        try:
            bt_label, bt_syms = fetch_chartink_backtest_925(allow_latest_925=True)
            bt_sorted = sorted(bt_syms)
            print(f"  - Backtest 9:25 AM Scrape OK [{bt_label}] ({len(bt_sorted)} symbols): {bt_sorted}", flush=True)
        except Exception as e:
            print(f"  - Backtest Scrape Warning: {e}", flush=True)
        try:
            syms = fetch_chartink_symbols()
            print(f"  - Live Chartink Fallback Scrape OK ({len(syms)} symbols): {syms[:10]}", flush=True)
        except Exception as e:
            print(f"  - Live Scrape Warning: {e}", flush=True)


def is_market_closed_today() -> bool:
    """True on weekends and NSE trading holidays. Fails open (False) if the holiday API is unreachable."""
    now = now_ist()
    if now.weekday() >= 5:
        return True
    try:
        headers = {"Accept": "application/json"}
        tok = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        r = requests.get(
            f"https://api.upstox.com/v2/market/holidays/{now.strftime('%Y-%m-%d')}",
            headers=headers, timeout=15,
        )
        if r.status_code == 200:
            for h in r.json().get("data", []) or []:
                if str(h.get("holiday_type", "")).upper() == "TRADING_HOLIDAY" and "NSE" in (h.get("closed_exchanges") or []):
                    print(f"NSE trading holiday today: {h.get('description')}", flush=True)
                    return True
    except Exception as e:
        print(f"Holiday check skipped (assuming market open): {e}", flush=True)
    return False


def run_auto_by_ist():
    now = now_ist()
    mins = now.hour * 60 + now.minute

    if is_market_closed_today():
        print(f"[{now.strftime('%H:%M:%S')}] Market closed today (weekend/NSE holiday). Nothing to do - exiting cleanly.", flush=True)
        return

    if mins >= 15 * 60 + 30:
        run_step3_audit()
    elif mins >= LIVE_LOOP_END_HOUR * 60 + LIVE_LOOP_END_MINUTE:
        print(f"[{now.strftime('%H:%M:%S')}] Live window already over (>= 15:00 IST). Exiting cleanly.", flush=True)
    else:
        # One short Telegram line so a late / duplicate start is visible without opening GitHub
        delay = mins - (9 * 60 + 27)
        if delay > 0:
            send_telegram(f"ℹ️ CHARTINK 925 BLASTER started late at {now.strftime('%H:%M')} IST (GitHub delayed the schedule by ~{delay} min). Catching up via Backtest row.")
        run_live_session()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["auto", "live", "morning925", "intraday", "audit", "check"], default="auto")
    args = parser.parse_args()

    if args.mode in ("auto",):
        run_auto_by_ist()
    elif args.mode == "live":
        run_live_session()
    elif args.mode == "morning925":
        syms_925 = poll_backtest_until_925_appears()
        run_step1_and_step2a(override_symbols=syms_925)
    elif args.mode == "intraday":
        run_step2b_single_poll()
    elif args.mode == "audit":
        run_step3_audit()
    else:
        run_health_check()
