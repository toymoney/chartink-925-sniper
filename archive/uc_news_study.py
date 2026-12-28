"""Do company announcements made before 9:00 AM separate UC stocks from the rest?
Needs uc_full_backtest.py and chartink_925_sniper.py in the same folder. Places no orders."""
import bisect, gzip, json, os, re, time
from collections import defaultdict
from datetime import date, datetime, timedelta
import pandas as pd, requests
import chartink_925_sniper as c
from uc_full_backtest import candles, FAILED, START, END, SPLIT, COST

UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0 Safari/537.36",
      "Accept": "application/json, text/plain, */*", "Accept-Language": "en-US,en;q=0.9"}
FIRST = START - timedelta(days=7)          # covers news before the first trading day
DAYS = [FIRST + timedelta(days=i) for i in range((END - FIRST).days + 1)]

# first match wins inside each line; one announcement can carry several types
TYPES = {
    "price-move clarification": r"clarification|price movement|movement in (the )?(price|volume)|spurt in volume",
    "order or contract": r"\border\b(?! passed)|\borders\b|contract|letter of (award|intent|acceptance)|\bL1\b|work order|bagg?ing|bagged",
    "results": r"financial result|unaudited|audited result|quarterly result",
    "acquisition or stake": r"acquisition|acquire|amalgamation|merger|demerger|takeover|joint venture|stake",
    "fund raising": r"preferential|warrant|rights issue|\bQIP\b|qualified institution|fund ?rais|raising of funds",
    "bonus, split, buyback": r"\bbonus\b|stock split|sub-?division|buy-?back",
    "dividend": r"dividend",
    "approval or patent": r"USFDA|\bFDA\b|patent|regulatory approval|\bANDA\b|licen[cs]e",
    "new plant or product": r"commercial production|commenc|capacity|new product|launch|expansion|MoU|memorandum of understanding|agreement",
    "press release": r"press release|media release|investor presentation",
    "credit rating": r"credit rating",
    "management change": r"resignation|appointment|change in (director|management)",
}
TYPES = {k: re.compile(v, re.I) for k, v in TYPES.items()}

def parse_time(s):
    s = str(s or "").strip()
    for fmt in ("%d-%b-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(s.split(".")[0], fmt)
        except ValueError:
            pass
    return None

def get_json(session, url, params):
    last = "no reply"
    for attempt in range(4):
        try:
            r = session.get(url, params=params, timeout=30)
            last = f"HTTP {r.status_code}"
            if r.status_code == 200:
                return r.json()
            if r.status_code in (401, 403, 404):
                break
        except (requests.RequestException, ValueError) as e:
            last = type(e).__name__
        time.sleep(3 * (attempt + 1))
    raise RuntimeError(last)

def nse_news(by_isin, universe):
    """All NSE equity announcements, one day per request. The time used is when it became public."""
    error = None
    for host in ("https://www.nseindia.in", "https://www.nseindia.com"):
        s = requests.Session()
        s.headers.update(UA)
        page = f"{host}/companies-listing/corporate-filings-announcements"
        s.headers["Referer"] = page
        try:
            s.get(page, timeout=30)                      # normal page visit sets the cookies
            rows, seen = [], 0
            for d in DAYS:
                day = d.strftime("%d-%m-%Y")
                data = get_json(s, f"{host}/api/corporate-announcements",
                                {"index": "equities", "from_date": day, "to_date": day})
                data = data.get("data", []) if isinstance(data, dict) else data
                seen += len(data)
                for x in data:
                    when = parse_time(x.get("exchdisstime")) or parse_time(x.get("an_dt"))
                    sym = by_isin.get(x.get("sm_isin")) or str(x.get("symbol", "")).upper()
                    if when and sym in universe:
                        rows.append((sym, when, f"{x.get('desc') or ''} | {x.get('attchmntText') or ''}"))
                time.sleep(1)
                if d == DAYS[13] and not seen:
                    raise RuntimeError("two weeks came back empty")
            return rows
        except (RuntimeError, requests.RequestException) as e:
            error = f"{host}: {e}"
            print("NSE failed -", error, flush=True)
    raise RuntimeError(error)

def bse_news(by_isin):
    """Backup source. BSE uses its own codes, matched to NSE symbols by ISIN."""
    r = requests.get("https://assets.upstox.com/market-quote/instruments/exchange/BSE.json.gz", headers=UA, timeout=60)
    r.raise_for_status()
    raw = gzip.decompress(r.content) if r.content[:2] == b"\x1f\x8b" else r.content
    code = {}
    for x in json.loads(raw):
        key = str(x.get("instrument_key", ""))
        if key.startswith("BSE_EQ|") and key[7:] in by_isin:
            code[str(x.get("exchange_token"))] = by_isin[key[7:]]
    s = requests.Session()
    s.headers.update({**UA, "Referer": "https://www.bseindia.com/", "Origin": "https://www.bseindia.com/"})
    rows = []
    for n, d in enumerate(DAYS):
        page, got = 1, 0
        while True:
            data = get_json(s, "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w",
                            {"pageno": page, "strCat": "-1", "subcategory": "-1", "strPrevDate": f"{d:%Y%m%d}",
                             "strToDate": f"{d:%Y%m%d}", "strSearch": "P", "strScrip": "", "strType": "C"})
            table = data.get("Table") or []
            total = (data.get("Table1") or [{}])[0].get("ROWCNT") or 0
            got += len(table)
            for x in table:
                when = parse_time(x.get("DissemDT")) or parse_time(x.get("NEWS_DT"))
                sym = code.get(str(x.get("SCRIP_CD")))
                if sym and when:
                    rows.append((sym, when, f"{x.get('SUBCATNAME') or ''} | {x.get('NEWSSUB') or ''} | {x.get('HEADLINE') or ''}"))
            time.sleep(0.4)
            if not table or got >= total:
                break
            page += 1
        if n == 13 and not rows:
            raise RuntimeError("two weeks came back empty")
    return rows

def get_news(by_isin, universe):
    try:
        return "NSE", nse_news(by_isin, universe)
    except RuntimeError as e:
        c.send_telegram(f"News study: NSE did not give the data ({e}). Trying BSE.")
    return "BSE", bse_news(by_isin)

def types_of(text):
    return [k for k, rx in TYPES.items() if rx.search(text)] or ["other / routine"]

def build(universe, news):
    """One row per stock-day, with the types of news made public before 9:00 and during market hours."""
    rows = []
    for n, (sym, info) in enumerate(universe.items(), 1):
        daily = candles(info["instrument_key"], "days", 1, START - timedelta(days=30), END)
        items = sorted(news.get(sym, []))
        times = [x[0] for x in items]
        for k in range(1, len(daily)):
            d, prev = daily[k][0][:10], daily[k - 1][4]
            if d < str(START) or prev <= c.MIN_PRICE:
                continue
            o, h, _, cl = daily[k][1:5]
            a = bisect.bisect_right(times, datetime.fromisoformat(daily[k - 1][0][:10] + "T15:30:00"))
            b = bisect.bisect_right(times, datetime.fromisoformat(d + "T09:00:00"))
            e = bisect.bisect_right(times, datetime.fromisoformat(d + "T15:30:00"))
            before = items[a:b]
            rows.append({"date": d, "symbol": sym, "gap": round((o / prev - 1) * 100, 2),
                         "uc": h >= prev * 1.199, "buyable": o < prev * 1.17,
                         "pnl": round((cl / o - 1) * 100 - COST, 2),
                         "news": bool(before), "intraday_news": e > b,
                         "types": "; ".join(sorted({t for x in before for t in types_of(x[1])})),
                         "text": " || ".join(x[1] for x in before)[:400]})
        if n % 200 == 0:
            print(f"{n}/{len(universe)}", flush=True)
    return pd.DataFrame(rows)

def stat(x):
    b = x[x.buyable]
    return f"{len(x)} stock-days, UC {100*x.uc.mean():.2f}%, P&L {b.pnl.mean():+.2f}%" if len(b) else "no cases"

def report(a, source, total):
    old = a.date < SPLIT
    uc = a[a.uc]
    lines = [f"NEWS vs UC, {START} to {END} (source {source}, {total} announcements)",
             "P&L = buy at open, sell at close, after costs, no stop.", "",
             f"UC stock-days: {len(uc)}",
             f"- news before 9:00: {100*uc.news.mean():.0f}% (all stock-days: {100*a.news.mean():.0f}%)",
             f"- news only during the day: {100*(uc.intraday_news & ~uc.news).mean():.0f}% (all: {100*(a.intraday_news & ~a.news).mean():.0f}%)",
             f"- no news: {100*(~uc.news & ~uc.intraday_news).mean():.0f}%", ""]
    jump = a.gap.between(2, 8)
    for name, m in (("News before 9:00", a.news), ("No news before 9:00", ~a.news),
                    ("News + opens 2-8% up", a.news & jump), ("No news + opens 2-8% up", ~a.news & jump)):
        lines += [name, f"  first 4m: {stat(a[m & old])}", f"  last 2m: {stat(a[m & ~old])}"]
    found = []
    for t in [*TYPES, "other / routine"]:
        m = a.types.str.split("; ").map(lambda v: t in v)
        if (m & old).sum() >= 50:
            found.append((a[m & old].uc.mean(), t, m))
    kinds = ["NEWS TYPE, highest UC chance first (order set by first 4 months)"]
    for _, t, m in sorted(found, key=lambda r: -r[0]):
        kinds += [t, f"  first 4m: {stat(a[m & old])}", f"  last 2m: {stat(a[m & ~old])}"]
    kinds.append(f"Failed Upstox requests: {len(FAILED)}")
    return "\n".join(lines), "\n".join(kinds)

def send_file(path):
    token, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if token and chat:
        with open(path, "rb") as f:
            requests.post(f"https://api.telegram.org/bot{token}/sendDocument",
                          data={"chat_id": chat}, files={"document": f}, timeout=120).raise_for_status()

def main():
    universe = c.load_mid_smallcap_universe()
    source, rows = get_news({v["isin"]: k for k, v in universe.items()}, universe)
    if not rows:
        raise RuntimeError("announcements downloaded but none matched our stocks")
    news = defaultdict(list)
    for sym, when, text in set(rows):
        news[sym].append((when, " ".join(text.split())))
    total = sum(map(len, news.values()))
    c.send_telegram(f"News study: got {total} announcements from {source}. Now downloading prices.")
    a = build(universe, news)
    for message in report(a, source, total):
        c.send_telegram(message)
    a[a.news | a.uc].to_csv("uc_news_events.csv.gz", index=False)
    send_file("uc_news_events.csv.gz")

if __name__ == "__main__":
    try:
        main()
    except BaseException as e:
        c.send_telegram(f"News study failed: {e}")
        raise
