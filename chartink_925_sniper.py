import argparse
import csv
import io
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
import pandas as pd
import requests
import yfinance as yf
from playwright.sync_api import sync_playwright

# ==============================================================================
# CONFIGURATION — 9:25 AM CHARTINK 3-STEP SNIPER (PLAYWRIGHT AUTO-SCRAPER)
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
MAX_AVG_TURNOVER_20D_CR = 15.0   # Safety cap to keep nimble small/mid-caps
MIN_PRICE = 20.0                 # Skip sub-₹20 penny stocks
MAX_OPEN_GAP_PCT = 3.0           # Skip gap-up exhaustion traps (> +3% gap at open)

# Step 2A: Instant 9:25 AM Ignition Filter
MIN_VOL_OPEN_RATIO = 0.18      # First 10m vol >= 30% of full-day 20D avg vol
MIN_GAIN_AT_925_PCT = 1.5        # Up at least +1.5% at 9:25 AM
MAX_GAIN_AT_925_PCT = 12.0       # Avoid chasing stocks already near +20% UC

# Step 2B: Intraday Watchlist Breakout Filter (9:35 AM - 2:55 PM IST)
MIN_CANDLE_15M_VELOCITY = 0.50   # Single 15m candle >= 50% of full-day 20D avg vol
MIN_DAY_VOL_MULT = 1.50          # OR cumulative day vol >= 1.5x full-day 20D avg vol
MIN_INTRADAY_GAIN_PCT = 3.0      # Up at least +3.0% from prev close
MAX_INTRADAY_GAIN_PCT = 14.0     # Avoid chasing locked/exhausted moves
MIN_INTRADAY_CLV = 0.75          # Must hold in top 25% of day's range (no fading)

MAX_ALERTS_PER_DAY = 3           # Max live alerts per day across Step 2A + 2B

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


def send_telegram(message: str):
    """Sends Telegram alert if secrets are configured; always prints to console."""
    print("\n" + message + "\n")
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("Note: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set. Printed to console only.")
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        r = requests.post(
            url,
            json={"chat_id": chat_id, "text": message, "parse_mode": "Markdown"},
            timeout=15,
        )
        if r.status_code != 200:
            print(f"Telegram API error {r.status_code}: {r.text}")
    except Exception as e:
        print(f"Telegram error: {e}")


def is_etf_symbol(sym: str) -> bool:
    s = sym.upper().strip()
    return any(s.endswith(sfx) or s.startswith(sfx) for sfx in ETF_SUFFIXES)


def _extract_symbols_from_json(obj, found: list[str]):
    """Recursively extracts any 'nsecode' or 'symbol' fields from intercepted JSON."""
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
    """
    Opens CHARTINK_URL in headless Chromium (Playwright) — NO scan_clause needed!
    Works with Chartink's updated SPA frontend by capturing both network JSON
    responses and the rendered DOM table across all pagination pages.
    """
    scan_url = os.getenv("CHARTINK_URL", "").strip()
    if not scan_url:
        raise RuntimeError(
            "Missing CHARTINK_URL secret. Add your Chartink screener link to GitHub Secrets."
        )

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

        # Wait for Chartink's JS scan to populate table rows
        try:
            page.wait_for_selector("table tbody tr", timeout=20_000)
        except Exception:
            pass
        page.wait_for_timeout(3_000)

        # Try expanding rows-per-page dropdown to 100/All if available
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

        # Scrape all table pages (up to 15 pages) in case results span multiple pages
        for _ in range(15):
            page_syms = page.evaluate(
                """() => {
                    const out = [];
                    const rows = document.querySelectorAll('table tbody tr');
                    for (const tr of rows) {
                        // 1) Check links pointing to /stocks or symbol=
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

                        // 2) Fallback: check individual table cells for clean NSE ticker format
                        const cells = Array.from(tr.querySelectorAll('td')).map(td => (td.innerText || '').trim());
                        for (const c of cells) {
                            if (/^[A-Z][A-Z0-9&-]{1,19}$/.test(c)) {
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

            # Click "Next" pagination button if enabled
            next_btn = page.locator(
                "button:has-text('Next'):not([disabled]), a:has-text('Next'):not(.disabled), li.next:not(.disabled) a"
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

    # Prefer full intercepted JSON list if larger, otherwise use paginated DOM list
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
        f"(JSON hits={len(set(intercepted_codes))}, DOM hits={len(set(dom_codes))})."
    )
    return symbols


def fetch_isin_map() -> dict[str, str]:
    """Maps 'SYMBOL' -> 'ISIN' for optional Upstox live quotes."""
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
    """Optional: fetches real-time LTP & cumulative volume from Upstox v2 if token is provided."""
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
# STEP 1 + STEP 2A: CAPTURE 9:25 AM CHARTINK UNIVERSE & RUN INSTANT 9:25 ALERT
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
        print("Chartink returned 0 symbols.")
        return state

    yf_syms = [f"{s}.NS" for s in raw_symbols]
    d1 = yf.download(
        yf_syms, period="2mo", interval="1d", group_by="ticker",
        auto_adjust=True, threads=True, progress=False
    )
    d5 = yf.download(
        yf_syms, period="1d", interval="5m", group_by="ticker",
        auto_adjust=True, threads=True, progress=False
    )

    frozen_stocks = []
    universe_rows = []
    step2a_hits = []

    for sym in raw_symbols:
        yf_sym = f"{sym}.NS"
        try:
            df1 = extract_ticker_df(d1, yf_sym, len(yf_syms)).dropna(subset=["Close", "Volume"])
            df5 = extract_ticker_df(d5, yf_sym, len(yf_syms)).dropna(subset=["Open", "High", "Low", "Close", "Volume"])
            if len(df1) < 21 or df5.empty:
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

            # First 2 five-minute bars = 9:15-9:25 AM opening 10-minute window
            bars_10m = df5.iloc[:2]
            day_open = float(bars_10m["Open"].iloc[0])
            price_925 = float(bars_10m["Close"].iloc[-1])
            high_925 = float(bars_10m["High"].max())
            low_925 = float(bars_10m["Low"].min())
            vol_10m = float(bars_10m["Volume"].sum())

            open_gap_pct = round(((day_open - prev_close) / prev_close) * 100, 2)
            gain_at_925 = round(((price_925 - prev_close) / prev_close) * 100, 2)
            vol10m_ratio = round(vol_10m / avg_vol_20d, 2)
            clv_925 = round((price_925 - low_925) / (high_925 - low_925), 2) if high_925 > low_925 else 1.0

            # Step 1 Safety Cut: Small/Mid-Cap Turnover <= 15 Cr & Open Gap <= 3%
            passed_step1 = (avg20d_cr <= MAX_AVG_TURNOVER_20D_CR) and (open_gap_pct <= MAX_OPEN_GAP_PCT)

            universe_rows.append({
                "date": today_str,
                "captured_time_ist": time_str,
                "symbol": sym,
                "prev_close": round(prev_close, 2),
                "day_open": round(day_open, 2),
                "open_gap_pct": open_gap_pct,
                "price_925": round(price_925, 2),
                "high_925": round(high_925, 2),
                "vol10m_ratio": vol10m_ratio,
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
                "price_925": round(price_925, 2),
                "high_925": round(high_925, 2),
                "avg_vol_20d": int(avg_vol_20d),
                "avg20d_cr": avg20d_cr,
                "vol10m_ratio": vol10m_ratio,
                "alerted_today": False,
                "alerted_stage": "",
            }

            # Step 2A: Instant 9:25 AM Ignition Check
            if (
                vol10m_ratio >= MIN_VOL_OPEN_RATIO
                and MIN_GAIN_AT_925_PCT <= gain_at_925 <= MAX_GAIN_AT_925_PCT
                and clv_925 >= 0.70
            ):
                step2a_hits.append({
                    **entry,
                    "alert_price": round(price_925, 2),
                    "gain_pct": gain_at_925,
                    "intraday_clv": clv_925,
                    "day_vol": int(vol_10m),
                    "day_vol_mult": round(vol_10m / avg_vol_20d, 2),
                })

            frozen_stocks.append(entry)
        except Exception:
            continue

    append_csv_rows(UNIVERSE_LOG_CSV, UNIVERSE_HEADERS, universe_rows)

    step2a_hits.sort(key=lambda x: x["vol10m_ratio"], reverse=True)
    selected_2a = step2a_hits[:MAX_ALERTS_PER_DAY]

    alerted_syms = {s["symbol"] for s in selected_2a}
    for s in frozen_stocks:
        if s["symbol"] in alerted_syms:
            s["alerted_today"] = True
            s["alerted_stage"] = "STEP2A_920AM"

    state = {
        "date": today_str,
        "captured_at": time_str,
        "alerts_sent": len(selected_2a),
        "stocks": frozen_stocks,
    }
    save_state(state)

    if selected_2a:
        alert_rows = []
        lines = [f"⚡ *STEP 2A: 9:20 AM IGNITION ALERT ({now.strftime('%I:%M %p IST')})*"]
        lines.append(f"_Locked {len(frozen_stocks)} small/mid-caps from Chartink | Instant 10m Velocity Hits:_\n")
        for idx, s in enumerate(selected_2a, 1):
            lines.append(
                f"{idx}. *{s['symbol']}* — ₹{s['alert_price']} (*+{s['gain_pct']}%*)\n"
                f"   • First 10m Vol: *{s['vol10m_ratio']}x* full-day avg | Avg Turnover: ₹{s['avg20d_cr']} Cr\n"
                f"   • Open Gap: {s['open_gap_pct']:+.1f}% | 9:25 High: ₹{s['high_925']}"
            )
            alert_rows.append({
                "date": today_str,
                "time_ist": time_str,
                "stage": "STEP2A_920AM",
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
        print(f"[{time_str}] Step 1 locked {len(frozen_stocks)} stocks. 0 met Step 2A instant 9:25 AM velocity.")

    return state


# ==============================================================================
# STEP 2B: INTRADAY VELOCITY MONITOR (9:35 AM - 2:55 PM IST, SELF-HEALING)
# ==============================================================================
def run_step2b_intraday():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M:%S")

    state = load_today_state()
    if state is None:
        print(f"[{time_str}] Today's 9:25 AM watchlist not initialized yet. Running Step 1 + 2A automatically...")
        state = run_step1_and_step2a()

    alerts_sent = int(state.get("alerts_sent", 0))
    remaining_slots = MAX_ALERTS_PER_DAY - alerts_sent
    if remaining_slots <= 0:
        print(f"[{time_str}] Daily alert cap reached ({alerts_sent}/{MAX_ALERTS_PER_DAY}).")
        return

    pending = [s for s in state.get("stocks", []) if not s.get("alerted_today", False)]
    if not pending:
        print(f"[{time_str}] No pending stocks left in today's 9:25 AM watchlist.")
        return

    upstox_quotes = fetch_upstox_live(pending)
    yf_syms = [s["yf_symbol"] for s in pending]
    meta_map = {s["yf_symbol"]: s for s in pending}

    d15 = yf.download(
        yf_syms, period="1d", interval="15m", group_by="ticker",
        auto_adjust=True, threads=True, progress=False
    )

    confirmed = []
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

            prev_close = meta["prev_close"]
            gain_pct = round(((live_price - prev_close) / prev_close) * 100, 2)
            intraday_clv = round((live_price - day_low) / (day_high - day_low), 2) if day_high > day_low else 1.0
            candle_15m_vel = round(candle_15m_vol / meta["avg_vol_20d"], 2)
            day_vol_mult = round(day_vol / meta["avg_vol_20d"], 2)

            if (
                live_price > meta["high_925"]
                and MIN_INTRADAY_GAIN_PCT <= gain_pct <= MAX_INTRADAY_GAIN_PCT
                and intraday_clv >= MIN_INTRADAY_CLV
                and (candle_15m_vel >= MIN_CANDLE_15M_VELOCITY or day_vol_mult >= MIN_DAY_VOL_MULT)
            ):
                confirmed.append({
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

    confirmed.sort(key=lambda x: (x["candle_15m_vel"], x["day_vol_mult"]), reverse=True)
    selected = confirmed[:remaining_slots]

    if not selected:
        print(f"[{time_str}] Step 2B Intraday: 0 of {len(pending)} 9:25 AM stocks triggered breakout velocity.")
        return

    alerted_syms = {s["symbol"] for s in selected}
    for s in state["stocks"]:
        if s["symbol"] in alerted_syms:
            s["alerted_today"] = True
            s["alerted_stage"] = "STEP2B_INTRADAY"
    state["alerts_sent"] = alerts_sent + len(selected)
    save_state(state)

    alert_rows = []
    lines = [f"🚀 *STEP 2B: 9:25 AM WATCHLIST BREAKOUT ({now.strftime('%I:%M %p IST')})*"]
    lines.append(f"_Delayed Ignition From Morning Chartink List:_\n")
    for idx, s in enumerate(selected, 1):
        lines.append(
            f"{idx}. *{s['symbol']}* — ₹{s['alert_price']} (*+{s['gain_pct']}%*) | CLV: {s['intraday_clv']}\n"
            f"   • 15m Vol Velocity: *{s['candle_15m_vel']}x* full-day avg | Day Vol: *{s['day_vol_mult']}x*\n"
            f"   • Broke 9:25 AM High (> ₹{s['high_925']}) | Turnover: ₹{s['avg20d_cr']} Cr"
        )
        alert_rows.append({
            "date": today_str,
            "time_ist": time_str,
            "stage": "STEP2B_INTRADAY",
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


# ==============================================================================
# STEP 3: EOD BACKEND AUDIT (3:47 PM IST)
# ==============================================================================
def run_step3_audit():
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    state = load_today_state()
    if not state or not state.get("stocks"):
        print("No 9:25 AM watchlist recorded today.")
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
                    status = "HIT_4PCT_TARGET" if max_g >= 4.0 else ("GREEN_CLOSE" if close_pnl > 0 else "LOSS")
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

    lines = [f"📊 *9:25 AM CHARTINK SNIPER — EOD AUDIT ({today_str})*\n"]
    if alert_outcomes:
        lines.append("*Live Alerts Verified (From Alert Price):*")
        for sym, stg, apx, mg, cpnl, st in alert_outcomes:
            lines.append(f"• *{sym}* ({stg}) @ ₹{apx}: Max +{mg}% | Close {cpnl:+.2f}% ({st})")
        lines.append("")
    else:
        lines.append("_No alerts fired today._\n")

    winners.sort(key=lambda x: x[1], reverse=True)
    if winners:
        lines.append("*All 9:25 AM Stocks Moving >= +5% From 9:25 Price:*")
        for sym, gh, gc, stg in winners:
            tag = f"✅ {stg}" if stg else "⚪ Missed"
            lines.append(f"• *{sym}*: High +{gh}% | Close {gc:+.2f}% ({tag})")
    else:
        lines.append(f"_0 of {len(stocks)} 9:25 AM stocks gained >= 5% after 9:25 AM today._")

    send_telegram("\n".join(lines))


def run_health_check():
    """Runs automatically on git push so you know Playwright + CHARTINK_URL + Telegram work."""
    now = now_ist()
    scan_url = os.getenv("CHARTINK_URL", "").strip()
    has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip())
    print(f"[{now.isoformat()}] Auto-Deploy Health Check (Playwright Mode):")
    print(f"  - CHARTINK_URL Secret Present: {bool(scan_url)}")
    print(f"  - Telegram Secrets Present   : {has_tg}")
    if scan_url:
        try:
            syms = fetch_chartink_symbols()
            print(f"  - Live Chartink Playwright Scrape OK ({len(syms)} symbols): {syms[:10]}")
        except Exception as e:
            print(f"  - Chartink Scrape Warning: {e}")
    else:
        print("  - Action needed: Add CHARTINK_URL to GitHub Secrets.")




def run_auto_by_ist():
    """
    Single-command entry point: checks current IST time and runs the exact right phase
    automatically—zero manual mode picking needed.
    """
    now = now_ist()
    mins_since_midnight = now.hour * 60 + now.minute

    # Before 9:32 AM IST -> Opening capture + Step 2A instant ignition check
    if mins_since_midnight < 9 * 60 + 32:
        run_step1_and_step2a()
    # After 3:30 PM IST -> EOD backend audit & P&L verification
    elif mins_since_midnight >= 15 * 60 + 30:
        run_step3_audit()
    # During market hours (9:32 AM - 3:30 PM IST) -> Step 2B intraday monitor (self-healing)
    else:
        run_step2b_intraday()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["auto", "morning925", "intraday", "audit", "check"], default="auto")
    args = parser.parse_args()

    if args.mode == "auto":
        run_auto_by_ist()
    elif args.mode == "morning925":
        run_step1_and_step2a()
    elif args.mode == "intraday":
        run_step2b_intraday()
    elif args.mode == "audit":
        run_step3_audit()
    else:
        run_health_check()
