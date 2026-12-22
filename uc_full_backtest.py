"""Full-market test of S1/S2 (no order-book rules: history has no bid/ask). Run from the repo root."""
import time, sys
from datetime import date, datetime, timedelta
from collections import defaultdict
from urllib.parse import quote
import requests
import chartink_925_sniper as c
import s2_institutional_uc_scanner as s2

END = date.today() - timedelta(days=1)
START = END - timedelta(days=183)
SPLIT = str(START + timedelta(days=122))   # choose on first 4 months, judge on last 2
COST = 0.25                                # assumed round-trip cost, %
FAILED = []

def candles(ikey, unit, n, frm, to):
    url = f"https://api.upstox.com/v3/historical-candle/{quote(ikey)}/{unit}/{n}/{to}/{frm}"
    for attempt in range(4):
        time.sleep(0.65)                   # with latency, near 2000 requests / 30 min
        try:
            r = requests.get(url, headers=c.upstox_headers(), timeout=30)
            if r.status_code == 401:
                raise SystemExit("Upstox token expired")
            if r.status_code == 200:
                return sorted(r.json()["data"]["candles"], key=lambda x: x[0])
            time.sleep(30 if r.status_code == 429 else 2)
        except requests.RequestException:
            time.sleep(5)
    FAILED.append((ikey, str(frm)))
    return []

def signals(bars, prev, h):
    """Yield (variant, bar_index, score) for every minute where the rules pass."""
    op, hi, lo, vol, val = bars[0][1], 0, 1e18, 0, 0
    gap = (op / prev - 1) * 100
    uc = prev * 1.2                        # assumes a 20% band
    for i, b in enumerate(bars):
        hi, lo = max(hi, b[2]), min(lo, b[3])
        vol += b[5]
        val += (b[2] + b[3] + b[4]) / 3 * b[5]
        t = b[0][11:16]                    # bar start; signal is known at its close
        if t >= "13:30" or gap > 6 or not vol:
            continue
        ltp, atp = b[4], val / vol
        gain = (ltp / prev - 1) * 100
        clv = (ltp - lo) / (hi - lo) if hi > lo else 1
        room = (uc / ltp - 1) * 100
        ratio = vol / h["avg_vol_20d"]
        if not (ltp > c.MIN_PRICE and ltp > op and ltp >= atp and clv >= 0.85 and h["ret_5d_pct"] <= 15):
            continue
        if t < "09:30" and 2 <= gain <= 11 and room >= 5 and ltp * vol >= 0.5e7:
            need = 0.5 if t < "09:19" else 0.75 if t < "09:24" else 1.0
            exhausted = gap >= 3 and (gain > 8.5 or ratio > 10)
            if ratio >= need and not exhausted:
                score = c.compute_uc_conviction_score(ratio, clv, h["ret_5d_pct"],
                    (h["high_52w"] - ltp) / h["high_52w"] * 100, (ltp / atp - 1) * 100,
                    0, 0, room, h["buy_sell_ratio_20d"])
                for cap in (5, 25):
                    if h["avg20d_cr"] <= cap:
                        yield f"S1 cap{cap}", i, score
        if 5 <= gain <= 12 and room >= 6 and atp * vol >= 5e7 and ltp > atp and ratio >= 3:
            yield "S2", i, min(ratio, 15)

def outcome(bars, i, prev):
    if i + 1 >= len(bars):
        return None
    entry, stop, target, t5, uc, pnl = bars[i + 1][1], None, None, False, False, None
    stop, target = entry * 0.975, entry * 1.05
    for b in bars[i + 1:]:
        if b[3] <= stop:                   # stop counted first if both in one bar
            pnl = (min(b[1], stop) / entry - 1) * 100
            break
        t5 = t5 or b[2] >= target
        uc = uc or b[2] >= prev * 1.199
    if pnl is None:
        pnl = (bars[-1][4] / entry - 1) * 100
    return {"uc": uc, "t5": t5, "stopped": b[3] <= stop, "pnl": pnl - COST}

def run():
    universe = c.load_mid_smallcap_universe()
    found = defaultdict(list)              # (variant, day) -> [(time, score, symbol, result)]
    days = set()
    for n, (sym, info) in enumerate(universe.items(), 1):
        ikey = info["instrument_key"]
        daily = candles(ikey, "days", 1, START - timedelta(days=380), END)
        months = defaultdict(dict)         # month -> {day: (prev_close, history)}
        for k in range(20, len(daily)):
            d, prev = daily[k][0][:10], daily[k - 1][4]
            if d < str(START):
                continue
            days.add(d)
            if prev <= c.MIN_PRICE or daily[k][2] < prev * 1.02:
                continue                   # no rule can fire below +2%
            h = c.compute_history_metrics(daily[:k], prev)
            if h:
                months[d[:7]][d] = (prev, h)
        for month, wanted in months.items():
            first = date.fromisoformat(month + "-01")
            last = min(END, (first + timedelta(days=32)).replace(day=1) - timedelta(days=1))
            by_day = defaultdict(list)
            for b in candles(ikey, "minutes", 1, max(first, START), last):
                by_day[b[0][:10]].append(b)
            for d, (prev, h) in wanted.items():
                bars = by_day.get(d)
                if not bars:
                    continue
                seen = set()
                for v, i, score in signals(bars, prev, h):
                    t = bars[i][0][11:16]
                    keys = []
                    if v not in seen:
                        keys.append(v + " first")
                        seen.add(v)
                    if t == ("10:04" if v == "S2" else "09:24"):
                        keys.append(v + " ranked")
                    if keys:
                        res = outcome(bars, i, prev)
                        if res:
                            for key in keys:
                                found[(key, d)].append((t, score, sym, res))
        if n % 200 == 0:
            print(f"{n}/{len(universe)} stocks", flush=True)
    return found, sorted(days)

def stats(found, v, days):
    picks = []
    for d in days:
        rows = found.get((v, d))
        if rows:                           # one pick per day
            best = min(rows, key=lambda r: (r[0], -r[1]))
            picks.append(best[3])
    n = len(picks)
    if not n:
        return 0, -99, "no picks"
    pct = lambda k: 100 * sum(p[k] for p in picks) / n
    avg = sum(p["pnl"] for p in picks) / n
    return n, avg, f"{n}/{len(days)} days, UC {pct('uc'):.0f}%, +5% {pct('t5'):.0f}%, SL {pct('stopped'):.0f}%, avg {avg:+.2f}%"

if __name__ == "__main__":
    try:
        found, days = run()
        train = [d for d in days if d < SPLIT]
        test = [d for d in days if d >= SPLIT]
        names = sorted({v for v, _ in found})
        lines = [f"Full-market backtest {START} to {END}", "UC/+5% = reached before stop-loss", "", "First 4 months:"]
        lines += [f"{v}: {stats(found, v, train)[2]}" for v in names]
        ok = [v for v in names if stats(found, v, train)[0] >= 20]
        if ok:
            best = max(ok, key=lambda v: stats(found, v, train)[1])
            lines += ["", f"Best by avg P&L: {best}", f"Last 2 months: {stats(found, best, test)[2]}"]
        lines += ["", f"Failed requests: {len(FAILED)}", "No bid/ask rules; 20% band assumed; today's stock list."]
        c.send_telegram("\n".join(lines))
    except BaseException as e:
        c.send_telegram(f"Backtest failed: {e}")
        raise
