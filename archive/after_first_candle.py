"""After a big first move: what do candles 1 and 2 look like in fallers vs risers, on 5 timeframes."""
import itertools
from collections import defaultdict
from datetime import date, timedelta
import numpy as np, pandas as pd
import chartink_925_sniper as c
from uc_full_backtest import candles, FAILED
from uc_pattern_finder import send_file

END = date.today() - timedelta(days=1)
START = END - timedelta(days=183)
SPLIT = str(START + timedelta(days=122))
TFS = (1, 3, 5, 10, 15)

def resample(bars, tf):
    groups = defaultdict(list)
    for b in bars:
        groups[(int(b[0][11:13]) * 60 + int(b[0][14:16]) - 555) // tf].append(b)
    return {k: (g[0][1], max(x[2] for x in g), min(x[3] for x in g), g[-1][4], sum(x[5] for x in g))
            for k, g in groups.items()}

def cases(sym, day, bars, prev, avg_vol):
    for tf in TFS:
        r = resample(bars, tf)
        if 0 not in r or 1 not in r or (r[0][3] / prev - 1) * 100 < 3:
            continue
        rest = [b for b in bars if int(b[0][11:13]) * 60 + int(b[0][14:16]) - 555 >= 2 * tf]
        if not rest or prev * 1.2 / rest[0][1] - 1 < 0.03:
            continue
        entry = rest[0][1]
        pnl = None
        for b in rest:
            if b[3] <= entry * 0.975:
                pnl = (min(b[1], entry * 0.975) / entry - 1) * 100
                break
        row = {"date": day, "symbol": sym, "tf": tf}
        for n in (0, 1):
            o, h, l, cl, v = r[n]
            size = max(h - l, 0.01)
            p = f"candle{n + 1}"
            row[f"{p} colour"] = "green" if cl > o else "red"
            up, low = (h - max(o, cl)) / size, (min(o, cl) - l) / size
            row[f"{p} upper wick"] = "small" if up < 0.2 else "medium" if up < 0.45 else "long"
            row[f"{p} lower tail"] = "small" if low < 0.2 else "medium" if low < 0.45 else "long"
            row[f"{p} body"] = "small" if abs(cl - o) / size < 0.35 else "medium" if abs(cl - o) / size < 0.7 else "big"
        share = r[0][4] / max(avg_vol, 1)
        row["candle1 volume"] = "under 0.1 day" if share < 0.1 else "0.1-0.5 day" if share < 0.5 else "over 0.5 day"
        ratio = r[1][4] / max(r[0][4], 1)
        row["candle2 volume"] = "much lower" if ratio < 0.4 else "lower" if ratio < 1 else "higher"
        row["candle2 close"] = ("above candle1 high" if r[1][3] > r[0][1] else
                                "below candle1 low" if r[1][3] < r[0][2] else "inside candle1")
        row["fell"] = bars[-1][4] < entry
        row["uc"] = max(b[2] for b in rest) >= prev * 1.199
        row["pnl"] = (pnl if pnl is not None else (bars[-1][4] / entry - 1) * 100) - 0.25
        yield row

def collect():
    rows = []
    universe = c.load_mid_smallcap_universe()
    for n, (sym, info) in enumerate(universe.items(), 1):
        key = info["instrument_key"]
        daily = candles(key, "days", 1, START - timedelta(days=60), END)
        months = defaultdict(dict)
        for k in range(20, len(daily)):
            d, prev = daily[k][0][:10], daily[k - 1][4]
            if d >= str(START) and prev > c.MIN_PRICE and daily[k][2] >= prev * 1.03:
                months[d[:7]][d] = (prev, np.mean([x[5] for x in daily[k - 20:k]]))
        for month, wanted in months.items():
            first = date.fromisoformat(month + "-01")
            last = min(END, (first + timedelta(days=32)).replace(day=1) - timedelta(days=1))
            by_day = defaultdict(list)
            for b in candles(key, "minutes", 1, max(first, START), last):
                by_day[b[0][:10]].append(b)
            for d, (prev, avg_vol) in wanted.items():
                if by_day.get(d):
                    rows.extend(cases(sym, d, by_day[d], prev, avg_vol))
        if n % 200 == 0:
            print(f"{n}/{len(universe)}", flush=True)
    return pd.DataFrame(rows)

def stat(x):
    if not len(x):
        return "no cases"
    return f"{len(x)} cases, fell {100*x.fell.mean():.0f}%, UC {100*x.uc.mean():.1f}%, P&L {x.pnl.mean():+.2f}%"

def combos(x):
    """Every 1-, 2- and 3-trait combination with 80+ cases."""
    feats = [f for f in x.columns if f.startswith("candle")]
    out = []
    for size in (1, 2, 3):
        for group in itertools.combinations(feats, size):
            g = x.groupby(list(group)).agg(n=("fell", "size"), fell=("fell", "mean"), pnl=("pnl", "mean"))
            for values, r in g[g.n >= 80].iterrows():
                values = values if isinstance(values, tuple) else (values,)
                out.append((dict(zip(group, values)), r.n, r.fell, r.pnl))
    return out

def pick(x, rule):
    for f, v in rule.items():
        x = x[x[f] == v]
    return x

def main():
    a = collect()
    a.to_csv("after_first_candle.csv", index=False)
    lines = [f"After first big candle, {START} to {END}", "Entry after candle 2. Traits chosen on first 4 months.", ""]
    for tf in TFS:
        x = a[a.tf == tf]
        train, test = x[x.date < SPLIT], x[x.date >= SPLIT]
        lines += [f"== {tf} MIN ==", f"All, last 2m: {stat(test)}"]
        found = combos(train)
        if found:
            worst = max(found, key=lambda r: (r[2], -r[3]))
            best = max(found, key=lambda r: r[3])
            for label, (rule, n, fell, pnl) in (("FALLS most", worst), ("BEST", best)):
                lines += [f"{label}: " + ", ".join(f"{k} = {v}" for k, v in rule.items()),
                          f"  first 4m: {n:.0f} cases, fell {100*fell:.0f}%, P&L {pnl:+.2f}%",
                          f"  last 2m: {stat(pick(test, rule))}"]
        lines.append("")
    lines.append(f"Failed requests: {len(FAILED)}")
    c.send_telegram("\n".join(lines))
    send_file("after_first_candle.csv")

if __name__ == "__main__":
    try:
        main()
    except BaseException as e:
        c.send_telegram(f"After-candle study failed: {e}")
        raise
