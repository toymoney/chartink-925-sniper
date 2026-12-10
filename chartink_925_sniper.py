import argparse
import csv
import io
import json
import os
import re
import subprocess
import time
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

# Step 2A: Instant 9:25 AM Ignition Filter
MIN_VOL_OPEN_RATIO = 0.40        # First 10-15m vol >= 0.40x full-day avg (caught 4/5 winners: IVALUE 0.66x, QUICKHEAL 2.45x, NIITLTD 7.58x, ZENTEC 0.46x)
MIN_GAIN_AT_925_PCT = 2.0        # Up at least +2.0% at 9:25 AM
MAX_GAIN_AT_925_PCT = 11.0       # Avoid chasing stocks already near +20% UC

# Step 2B: Intraday Sudden Breakout Filter (on recorded 9:25 AM stocks, until 2:00 PM IST)
SUDDEN_BLAST_15M_VEL = 0.65      # Sudden 15m volume burst >= 0.65x full-day 20D avg vol
SUDDEN_BLAST_MIN_GAIN = 3.5      # At least +3.5% from prev close
SUDDEN_BLAST_MAX_GAIN = 13.0     # Not already near circuit / exhausted
MIN_INTRADAY_CLV = 0.75          # Must hold in top 25% of day's range (no fading)
NEW_BREAKOUT_CUTOFF_HOUR = 14    # No new breakout alerts after 2:30 PM IST
NEW_BREAKOUT_CUTOFF_MINUTE = 30

# Chartink Backtest 9:25 AM Polling Window (starts at 9:27 AM IST, checks every 1 minute)
# Fetches ONLY the exact "DD-MM-YYYY 9:25 am" timestamp from Chartink's Backtest section.
# Falls back to live table only if backtest hasn't populated by 9:35 AM IST.
BACKTEST_POLL_START_HOUR = 9
BACKTEST_POLL_START_MINUTE = 27
BACKTEST_POLL_START_SECOND = 0
BACKTEST_POLL_INTERVAL_SEC = 60  # Poll Chartink backtest every 1 minute
BACKTEST_POLL_DEADLINE_HOUR = 9
BACKTEST_POLL_DEADLINE_MINUTE = 35
TARGET_BACKTEST_HOUR = 9
TARGET_BACKTEST_MINUTE = 25

# Target & Stop-Loss Tracking (Strictly POST-ALERT live price tracking)
TARGET_MILESTONE_PCT = 5.0       # +5.0% from exact live alert_price
STOP_INVALIDATION_PCT = -2.5     # -2.5% from exact live alert_price
MAX_ALERTS_PER_DAY = 5           # Cap total live buy alerts per day

# Live Loop Settings (Starts ~9:12 AM, waits for 9:25 AM, runs until 3:05 PM IST -> safe under GitHub's 6h limit)
POLL_INTERVAL_SECONDS = 120      # Check live prices every 2 minutes
LIVE_LOOP_END_HOUR = 15
LIVE_LOOP_END_MINUTE = 5         # Stop live loop at 3:05 PM IST (5h 53m max runtime)

ALERTS_HEADERS = [
    "date", "time_ist", "stage", "symbol", "prev_close", "day_open",
    "open_gap_pct", "high_925", "alert_price", "gain_pct", "vol10m_ratio",
    "candle_15m_vel", "day_vol_mult", "intraday_clv", "avg20d_cr",
    "eod_high", "eod_close", "max_gain_from_alert_pct",
    "close_pnl_from_alert_pct", "status",
]

AUDIT_HEADERS = [
    "date", "symbol", "prev_close", "price_925", "high_925",
    "vol10m_ratio", "avg20d_cr", "day_high", "day_close",
    "gain_from_925_to_high_pct", "gain_from_925_to_close_pct",
    "alerted_stage",
]

UNIVERSE_HEADERS = [
    "date", "captured_time_ist", "symbol", "prev_close", "day_open",
    "open_gap_pct", "price_925", "high_925", "vol10m_ratio",
    "avg20d_cr", "passed_step1",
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
    with open(filepath, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        if not file_exists:
            writer.writeheader()
        for row in rows:
            writer.writerow(row)


def git_sync_records(msg: str):
    """Commits watchlist & CSV records mid-day when running in GitHub Actions."""
    if os.getenv("GITHUB_ACTIONS", "").lower() != "true":
        return
    try:
        subprocess.run(["git", "config", "user.name", "github-actions[bot]"], check=False)
        subprocess.run(["git", "config", "user.email", "github-actions[bot]@users.noreply.github.com"], check=False)
        subprocess.run(["git", "add", STATE_FILE, RECORDS_DIR], check=False)
        diff = subprocess.run(["git", "diff", "--staged", "--quiet"])
        if diff.returncode != 0:
            subprocess.run(["git", "commit", "-m", msg], check=False)
            subprocess.run(["git", "push"], check=False)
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
    if not os.getenv("UPSTOX_ACCESS_TOKEN", "").strip():
        return {}
    headers = {"User-Agent": "Mozilla/5.0"}
    for url in NSE_EQUITY_URLS:
        try:
            r = requests.get(url, headers=headers, timeout=20)
            r.raise_for_status()
            df = pd.read_csv(io.StringIO(r.text))
            df.columns = [c.strip().upper() for c in df.columns]
            if "SERIES" in df.columns:
                df = df[df["SERIES"].str.strip() == "EQ"]
            isin_col = "ISIN NUMBER" if "ISIN NUMBER" in df.columns else None
            if not isin_col:
                return {}
            return {
                str(row["SYMBOL"]).strip().upper(): str(row[isin_col]).strip()
                for _, row in df.iterrows()
                if str(row["SYMBOL"]).strip()
            }
        except Exception:
            continue
    return {}


def fetch_upstox_live(stocks: list[dict]) -> dict[str, dict]:
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token:
        return {}

    keys = [f"NSE_EQ|{s['isin']}" for s in stocks if s.get("isin")]
    if not keys:
        return {}

    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    try:
        resp = requests.get(
            UPSTOX_QUOTE_URL,
            headers=headers,
            params={"instrument_key": ",".join(keys)},
            timeout=15,
        )
        if resp.status_code != 200:
            return {}
        raw = resp.json().get("data", {})
        result = {}
        for _, quote in raw.items():
            sym = str(quote.get("symbol", "")).strip().upper()
            if sym:
                result[sym] = {
                    "price": float(quote.get("last_price", 0)),
                    "volume": int(quote.get("volume", 0)),
                }
        return result
    except Exception:
        return {}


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
        if state.get("date") == now_ist().strftime("%Y-%m-%d"):
            return state
    except Exception:
        pass
    return None


def save_state(state: dict):
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


# ==============================================================================
# STEP 1 + STEP 2A: 9:25 AM CAPTURE & INSTANT IGNITION CHECK (USES LIVE LTP!)
# ==============================================================================
def run_step1_and_step2a(override_symbols: list[str] | None = None) -> dict:
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    raw_symbols = override_symbols if override_symbols is not None else fetch_chartink_symbols()
    isin_map = fetch_isin_map()

    if not raw_symbols:
        state = {"date": today_str, "captured_at": time_str, "alerts_sent": 0, "stocks": []}
        save_state(state)
        print("Chartink returned 0 symbols.", flush=True)
        return state

    yf_syms = [f"{s}.NS" for s in raw_symbols]
    d1 = yf.download(
        yf_syms, period="2mo", interval="1d", group_by="ticker",
        auto_adjust=True, threads=True, progress=False
    )
    d1m = yf.download(
        yf_syms, period="1d", interval="1m", group_by="ticker",
        auto_adjust=True, threads=True, progress=False
    )

    # Fetch live Upstox LTP if token is configured
    dummy_stocks = [{"symbol": s, "isin": isin_map.get(s, "")} for s in raw_symbols]
    upstox_live = fetch_upstox_live(dummy_stocks)

    frozen_stocks = []
    universe_rows = []
    step2a_hits = []

    for sym in raw_symbols:
        yf_sym = f"{sym}.NS"
        try:
            df1 = extract_ticker_df(d1, yf_sym, len(yf_syms)).dropna(subset=["Close", "Volume"])
            df1m = extract_ticker_df(d1m, yf_sym, len(yf_syms)).dropna(subset=["Open", "High", "Low", "Close", "Volume"])
            if len(df1) < 21 or df1m.empty:
                continue

            last_bar_date = df1.index[-1].strftime("%Y-%m-%d")
            hist_df = df1.iloc[:-1] if last_bar_date == today_str else df1
            if len(hist_df) < 20:
                continue

            prev_close = float(hist_df["Close"].iloc[-1])
            avg_vol_20d = float(hist_df["Volume"].iloc[-20:].mean())
            if prev_close < MIN_PRICE or avg_vol_20d <= 0:
                continue

            avg20d_cr = round((avg_vol_20d * prev_close) / 1e7, 2)

            # Use ACTUAL LIVE LTP at capture time (not stale 9:20 AM candle!)
            day_open = float(df1m["Open"].iloc[0])
            yf_ltp = float(df1m["Close"].iloc[-1])
            high_so_far = float(df1m["High"].max())
            low_so_far = float(df1m["Low"].min())
            vol_so_far = float(df1m["Volume"].sum())

            if sym in upstox_live and upstox_live[sym]["price"] > 0:
                live_ltp = upstox_live[sym]["price"]
                vol_so_far = max(vol_so_far, float(upstox_live[sym]["volume"]))
                high_so_far = max(high_so_far, live_ltp)
                low_so_far = min(low_so_far, live_ltp)
            else:
                live_ltp = yf_ltp

            open_gap_pct = round(((day_open - prev_close) / prev_close) * 100, 2)
            gain_now = round(((live_ltp - prev_close) / prev_close) * 100, 2)
            vol_ratio = round(vol_so_far / avg_vol_20d, 2)
            clv_now = round((live_ltp - low_so_far) / (high_so_far - low_so_far), 2) if high_so_far > low_so_far else 1.0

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
                "avg20d_cr": avg20d_cr,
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
                "alerted_today": False,
                "alerted_stage": "",
                "alert_price": 0.0,
                "alert_time": "",
                "post_high": 0.0,
                "post_low": 0.0,
                "hit_5pct_notified": False,
                "stop_notified": False,
            }

            if (
                vol_ratio >= MIN_VOL_OPEN_RATIO
                and MIN_GAIN_AT_925_PCT <= gain_now <= MAX_GAIN_AT_925_PCT
                and clv_now >= 0.70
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
        except Exception:
            continue

    append_csv_rows(UNIVERSE_LOG_CSV, UNIVERSE_HEADERS, universe_rows)

    step2a_hits.sort(key=lambda x: x["vol10m_ratio"], reverse=True)
    selected_2a = step2a_hits[:MAX_ALERTS_PER_DAY]

    alerted_map = {s["symbol"]: s["alert_price"] for s in selected_2a}
    alert_ts = now.strftime("%Y-%m-%d %H:%M:%S")
    for s in frozen_stocks:
        if s["symbol"] in alerted_map:
            apx = alerted_map[s["symbol"]]
            s["alerted_today"] = True
            s["alerted_stage"] = "STEP2A_925AM"
            s["alert_price"] = apx
            s["alert_time"] = alert_ts
            s["post_high"] = apx   # Strictly initialized to alert_price (zero pre-alert contamination!)
            s["post_low"] = apx

    state = {
        "date": today_str,
        "captured_at": time_str,
        "alerts_sent": len(selected_2a),
        "stocks": frozen_stocks,
    }
    save_state(state)

    if selected_2a:
        alert_rows = []
        lines = [f"⚡ *CHARTINK 925 BLASTER — 9:25 AM IGNITION ({now.strftime('%I:%M %p IST')})*"]
        lines.append(f"_Recorded {len(frozen_stocks)} small/mid-caps | Live Entry Alerts:_\n")
        for idx, s in enumerate(selected_2a, 1):
            t5 = round(s["alert_price"] * (1 + TARGET_MILESTONE_PCT / 100.0), 2)
            sl = round(s["alert_price"] * (1 + STOP_INVALIDATION_PCT / 100.0), 2)
            lines.append(
                f"{idx}. *{s['symbol']}* — Live ₹{s['alert_price']} (*+{s['gain_pct']}%*)\n"
                f"   • Open Vol: *{s['vol10m_ratio']}x* avg | Turnover: ₹{s['avg20d_cr']} Cr\n"
                f"   • +5% Target: ₹{t5} | -2.5% Stop: ₹{sl}"
            )
            alert_rows.append({
                "date": today_str,
                "time_ist": time_str,
                "stage": "STEP2A_925AM",
                "symbol": s["symbol"],
                "prev_close": s["prev_close"],
                "day_open": s["day_open"],
                "open_gap_pct": s["open_gap_pct"],
                "high_925": s["high_925"],
                "alert_price": s["alert_price"],
                "gain_pct": s["gain_pct"],
                "vol10m_ratio": s["vol10m_ratio"],
                "candle_15m_vel": "",
                "day_vol_mult": s["day_vol_mult"],
                "intraday_clv": s["intraday_clv"],
                "avg20d_cr": s["avg20d_cr"],
                "eod_high": "",
                "eod_close": "",
                "max_gain_from_alert_pct": "",
                "close_pnl_from_alert_pct": "",
                "status": "PENDING_EOD",
            })
        append_csv_rows(ALERTS_LOG_CSV, ALERTS_HEADERS, alert_rows)
        send_telegram("\n".join(lines))
    else:
        print(f"[{time_str}] Recorded {len(frozen_stocks)} stocks from 9:25 AM Chartink. 0 instant ignition hits.", flush=True)

    git_sync_records("Recorded 9:25 AM watchlist & Step 2A alerts")
    return state




def merge_late_chartink_symbols() -> dict | None:
    """
    Safety Pass 2 (9:30:30 AM IST): Re-scrapes Chartink once more in case Chartink's
    9:25 AM candle refresh lagged slightly past 9:28 AM. Merges ONLY new symbols into
    today's frozen watchlist without overwriting already-locked or alerted stocks.
    """
    state = load_today_state()
    if state is None:
        return run_step1_and_step2a()

    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    existing_syms = {s["symbol"] for s in state.get("stocks", [])}
    raw_symbols = fetch_chartink_symbols()
    new_symbols = [s for s in raw_symbols if s not in existing_syms]

    if not new_symbols:
        print(f"[{time_str}] 9:30 AM safety merge: 0 new late-arriving symbols on Chartink.", flush=True)
        return state

    print(f"[{time_str}] 9:30 AM safety merge: evaluating {len(new_symbols)} newly appeared Chartink symbols...", flush=True)
    isin_map = fetch_isin_map()
    yf_syms = [f"{s}.NS" for s in new_symbols]

    d1 = yf.download(
        yf_syms, period="2mo", interval="1d", group_by="ticker",
        auto_adjust=True, threads=True, progress=False
    )
    d1m = yf.download(
        yf_syms, period="1d", interval="1m", group_by="ticker",
        auto_adjust=True, threads=True, progress=False
    )

    dummy_stocks = [{"symbol": s, "isin": isin_map.get(s, "")} for s in new_symbols]
    upstox_live = fetch_upstox_live(dummy_stocks)

    added_stocks = []
    universe_rows = []
    late_2a_hits = []

    for sym in new_symbols:
        yf_sym = f"{sym}.NS"
        try:
            df1 = extract_ticker_df(d1, yf_sym, len(yf_syms)).dropna(subset=["Close", "Volume"])
            df1m = extract_ticker_df(d1m, yf_sym, len(yf_syms)).dropna(subset=["Open", "High", "Low", "Close", "Volume"])
            if len(df1) < 21 or df1m.empty:
                continue

            last_bar_date = df1.index[-1].strftime("%Y-%m-%d")
            hist_df = df1.iloc[:-1] if last_bar_date == today_str else df1
            if len(hist_df) < 20:
                continue

            prev_close = float(hist_df["Close"].iloc[-1])
            avg_vol_20d = float(hist_df["Volume"].iloc[-20:].mean())
            if prev_close < MIN_PRICE or avg_vol_20d <= 0:
                continue

            avg20d_cr = round((avg_vol_20d * prev_close) / 1e7, 2)

            day_open = float(df1m["Open"].iloc[0])
            yf_ltp = float(df1m["Close"].iloc[-1])
            high_so_far = float(df1m["High"].max())
            low_so_far = float(df1m["Low"].min())
            vol_so_far = float(df1m["Volume"].sum())

            if sym in upstox_live and upstox_live[sym]["price"] > 0:
                live_ltp = upstox_live[sym]["price"]
                vol_so_far = max(vol_so_far, float(upstox_live[sym]["volume"]))
                high_so_far = max(high_so_far, live_ltp)
                low_so_far = min(low_so_far, live_ltp)
            else:
                live_ltp = yf_ltp

            open_gap_pct = round(((day_open - prev_close) / prev_close) * 100, 2)
            gain_now = round(((live_ltp - prev_close) / prev_close) * 100, 2)
            vol_ratio = round(vol_so_far / avg_vol_20d, 2)
            clv_now = round((live_ltp - low_so_far) / (high_so_far - low_so_far), 2) if high_so_far > low_so_far else 1.0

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
                "avg20d_cr": avg20d_cr,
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
                "alerted_today": False,
                "alerted_stage": "",
                "alert_price": 0.0,
                "alert_time": "",
                "post_high": 0.0,
                "post_low": 0.0,
                "hit_5pct_notified": False,
                "stop_notified": False,
            }

            if (
                vol_ratio >= MIN_VOL_OPEN_RATIO
                and MIN_GAIN_AT_925_PCT <= gain_now <= MAX_GAIN_AT_925_PCT
                and clv_now >= 0.70
            ):
                late_2a_hits.append({
                    **entry,
                    "alert_price": round(live_ltp, 2),
                    "gain_pct": gain_now,
                    "intraday_clv": clv_now,
                    "day_vol": int(vol_so_far),
                    "day_vol_mult": vol_ratio,
                })

            added_stocks.append(entry)
        except Exception:
            continue

    append_csv_rows(UNIVERSE_LOG_CSV, UNIVERSE_HEADERS, universe_rows)

    if not added_stocks:
        print(f"[{time_str}] 9:30 AM safety merge: 0 late symbols passed Step 1 filters.", flush=True)
        return state

    alerts_sent_today = int(state.get("alerts_sent", 0))
    remaining_slots = max(0, MAX_ALERTS_PER_DAY - alerts_sent_today)

    late_2a_hits.sort(key=lambda x: x["vol10m_ratio"], reverse=True)
    selected_late = late_2a_hits[:remaining_slots]

    alerted_map = {s["symbol"]: s["alert_price"] for s in selected_late}
    alert_ts = now.strftime("%Y-%m-%d %H:%M:%S")
    for s in added_stocks:
        if s["symbol"] in alerted_map:
            apx = alerted_map[s["symbol"]]
            s["alerted_today"] = True
            s["alerted_stage"] = "STEP2A_925AM_LATE"
            s["alert_price"] = apx
            s["alert_time"] = alert_ts
            s["post_high"] = apx
            s["post_low"] = apx

    state["stocks"].extend(added_stocks)
    state["alerts_sent"] = alerts_sent_today + len(selected_late)
    save_state(state)

    if selected_late:
        alert_rows = []
        lines = [f"⚡ *CHARTINK 925 BLASTER — 9:25 AM LATE SYNC ({now.strftime('%I:%M %p IST')})*"]
        lines.append(f"_Merged {len(added_stocks)} delayed Chartink stocks | Live Entry Alerts:_\n")
        for idx, s in enumerate(selected_late, 1):
            t5 = round(s["alert_price"] * (1 + TARGET_MILESTONE_PCT / 100.0), 2)
            sl = round(s["alert_price"] * (1 + STOP_INVALIDATION_PCT / 100.0), 2)
            lines.append(
                f"{idx}. *{s['symbol']}* — Live ₹{s['alert_price']} (*+{s['gain_pct']}%*)\n"
                f"   • Open Vol: *{s['vol10m_ratio']}x* avg | Turnover: ₹{s['avg20d_cr']} Cr\n"
                f"   • +5% Target: ₹{t5} | -2.5% Stop: ₹{sl}"
            )
            alert_rows.append({
                "date": today_str,
                "time_ist": time_str,
                "stage": "STEP2A_925AM_LATE",
                "symbol": s["symbol"],
                "prev_close": s["prev_close"],
                "day_open": s["day_open"],
                "open_gap_pct": s["open_gap_pct"],
                "high_925": s["high_925"],
                "alert_price": s["alert_price"],
                "gain_pct": s["gain_pct"],
                "vol10m_ratio": s["vol10m_ratio"],
                "candle_15m_vel": "",
                "day_vol_mult": s["day_vol_mult"],
                "intraday_clv": s["intraday_clv"],
                "avg20d_cr": s["avg20d_cr"],
                "eod_high": "",
                "eod_close": "",
                "max_gain_from_alert_pct": "",
                "close_pnl_from_alert_pct": "",
                "status": "PENDING_EOD",
            })
        append_csv_rows(ALERTS_LOG_CSV, ALERTS_HEADERS, alert_rows)
        send_telegram("\n".join(lines))
    else:
        print(f"[{time_str}] 9:30 AM safety merge: added {len(added_stocks)} delayed stocks to watchlist (0 instant hits).", flush=True)

    git_sync_records("Merged delayed 9:25 AM Chartink symbols")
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
        auto_adjust=True, threads=True, progress=False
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
            df = extract_ticker_df(d15, yf_sym, len(yf_syms)).dropna(subset=["Open", "High", "Low", "Close", "Volume"])
            if df.empty:
                continue

            day_high = float(df["High"].max())
            day_low = float(df["Low"].min())
            candle_15m_vol = int(df["Volume"].iloc[-1])
            yf_price = float(df["Close"].iloc[-1])
            yf_day_vol = int(df["Volume"].sum())

            sym = meta["symbol"]
            if sym in upstox_quotes and upstox_quotes[sym]["price"] > 0:
                live_price = upstox_quotes[sym]["price"]
                day_vol = max(upstox_quotes[sym]["volume"], yf_day_vol)
                day_high = max(day_high, live_price)
                day_low = min(day_low, live_price)
            else:
                live_price = yf_price
                day_vol = yf_day_vol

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

                if (
                    live_price > meta["high_925"]
                    and SUDDEN_BLAST_MIN_GAIN <= gain_pct <= SUDDEN_BLAST_MAX_GAIN
                    and intraday_clv >= MIN_INTRADAY_CLV
                    and candle_15m_vel >= SUDDEN_BLAST_15M_VEL
                ):
                    sudden_blasts.append({
                        **meta,
                        "alert_price": round(live_price, 2),
                        "gain_pct": gain_pct,
                        "intraday_clv": intraday_clv,
                        "candle_15m_vol": candle_15m_vol,
                        "candle_15m_vel": candle_15m_vel,
                        "day_vol": day_vol,
                        "day_vol_mult": day_vol_mult,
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

    if sudden_blasts and remaining_blast_slots > 0:
        state_changed = True
        sudden_blasts.sort(key=lambda x: (x["candle_15m_vel"], x["gain_pct"]), reverse=True)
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
            lines.append(
                f"{idx}. *{s['symbol']}* — Live ₹{s['alert_price']} (*+{s['gain_pct']}%*) | CLV: {s['intraday_clv']}\n"
                f"   • 15m Blast Vol: *{s['candle_15m_vel']}x* avg | Broke > ₹{s['high_925']}\n"
                f"   • +5% Target: ₹{t5} | -2.5% Stop: ₹{sl}"
            )
            alert_rows.append({
                "date": today_str,
                "time_ist": time_str,
                "stage": "STEP2B_BLAST",
                "symbol": s["symbol"],
                "prev_close": s["prev_close"],
                "day_open": s["day_open"],
                "open_gap_pct": s["open_gap_pct"],
                "high_925": s["high_925"],
                "alert_price": s["alert_price"],
                "gain_pct": s["gain_pct"],
                "vol10m_ratio": s["vol10m_ratio"],
                "candle_15m_vel": s["candle_15m_vel"],
                "day_vol_mult": s["day_vol_mult"],
                "intraday_clv": s["intraday_clv"],
                "avg20d_cr": s["avg20d_cr"],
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
    if load_today_state() is None:
        syms_925 = poll_backtest_until_925_appears()
        run_step1_and_step2a(override_symbols=syms_925)

    # 2) Stay running live until 3:05 PM IST (safe under GitHub's 6-hour job cap)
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
        auto_adjust=True, threads=True, progress=False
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
                "avg20d_cr": meta["avg20d_cr"],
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
    print(f"[{now.isoformat()}] CHARTINK 925 BLASTER (v7.3) — Health Check:", flush=True)
    print(f"  - CHARTINK_URL Secret Present: {bool(scan_url)}", flush=True)
    print(f"  - Telegram Secrets Present   : {has_tg}", flush=True)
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


def run_auto_by_ist():
    now = now_ist()
    mins = now.hour * 60 + now.minute
    if mins >= 15 * 60 + 30:
        run_step3_audit()
    else:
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
