"""Big first 5-min candle: which stocks reach UC / near UC, and what do the fallers share?"""
from collections import defaultdict
from datetime import date, timedelta
import numpy as np, pandas as pd
import chartink_925_sniper as c
from uc_full_backtest import candles, FAILED
from uc_pattern_finder import send_file

END = date.today() - timedelta(days=1)
START = END - timedelta(days=183)
SPLIT = str(START + timedelta(days=122))
BIG = 3.0          # first 5-min candle closes this % above previous close, and is green
COST = 0.25

def event(sym, day, bars, prev, hist):
    """Features known at 9:30 (first three 5-min candles) plus what happened afterwards."""
    if len(bars) < 6 or [b[0][11:16] for b in bars[:3]] != ["09:15", "09:20", "09:25"]:
        return None
    o, h, l, cl, v = bars[0][1:6]
    if not (cl > o and (cl / prev - 1) * 100 >= BIG):
        return None
    three, rest = bars[:3], bars[3:]
    entry = rest[0][1]
    if prev * 1.2 / entry - 1 < 0.03:          # too close to UC to buy
        return None
    rng = max(h - l, 0.01)
    vol3 = sum(b[5] for b in three)
    vwap = sum((b[2] + b[3] + b[4]) / 3 * b[5] for b in three) / max(vol3, 1)
    avg_vol = np.mean([d[5] for d in hist[-20:]]) or 1
    stop, stopped, pnl = entry * 0.975, False, None
    for b in rest:
        if b[3] <= stop:
            stopped, pnl = True, (min(b[1], stop) / entry - 1) * 100
            break
    day_close = bars[-1][4]
    uc = max(b[2] for b in rest) >= prev * 1.199
    return {
        "date": day, "symbol": sym,
        "gap_%": (o / prev - 1) * 100,
        "candle1_move_%": (cl / o - 1) * 100,
        "candle1_upper_shadow": (h - cl) / rng,
        "candle1_body": (cl - o) / rng,
        "candle1_volume_x_day_avg": v / avg_vol,
        "candle2_3_volume_vs_candle1": (bars[1][5] + bars[2][5]) / 2 / max(v, 1),
        "price_930_vs_candle1_high_%": (bars[2][4] / h - 1) * 100,
        "lowest_vs_candle1_low_%": (min(bars[1][3], bars[2][3]) / l - 1) * 100,
        "price_930_vs_vwap_%": (bars[2][4] / vwap - 1) * 100,
        "gain_930_%": (bars[2][4] / prev - 1) * 100,
        "turnover_930_cr": vwap * vol3 / 1e7,
        "avg_20d_turnover_cr": avg_vol * prev / 1e7,
        "return_prev_5d_%": (prev / hist[-6][4] - 1) * 100,
        "vs_20d_high_%": (prev / max(d[2] for d in hist[-20:]) - 1) * 100,
        "winner": uc or day_close >= prev * 1.15,
        "uc": uc,
        "fell": day_close < entry,
        "stopped": stopped,
        "pnl_stop_%": (pnl if stopped else (day_close / entry - 1) * 100) - COST,
    }

def collect():
    rows = []
    universe = c.load_mid_smallcap_universe()
    for n, (sym, info) in enumerate(universe.items(), 1):
        key = info["instrument_key"]
        daily = candles(key, "days", 1, START - timedelta(days=60), END)
        months = defaultdict(dict)
        for k in range(20, len(daily)):
            d, prev = daily[k][0][:10], daily[k - 1][4]
            if d >= str(START) and prev > c.MIN_PRICE and daily[k][2] >= prev * (1 + BIG / 100):
                months[d[:7]][d] = (prev, daily[:k])
        for month, wanted in months.items():
            first = date.fromisoformat(month + "-01")
            last = min(END, (first + timedelta(days=32)).replace(day=1) - timedelta(days=1))
            by_day = defaultdict(list)
            for b in candles(key, "minutes", 5, max(first, START), last):
                by_day[b[0][:10]].append(b)
            for d, (prev, hist) in wanted.items():
                e = event(sym, d, by_day.get(d, []), prev, hist)
                if e:
                    rows.append(e)
        if n % 200 == 0:
            print(f"{n}/{len(universe)}", flush=True)
    return pd.DataFrame(rows)

def summary(x):
    if not len(x):
        return "no trades"
    return (f"{len(x)} stocks, UC {100*x.uc.mean():.1f}%, winner {100*x.winner.mean():.1f}%, "
            f"fell {100*x.fell.mean():.0f}%, avg P&L {x['pnl_stop_%'].mean():+.2f}%")

def find_rules(train, features):
    """Greedy reject rules: drop many fallers while losing at most 10% of all winners."""
    keep = pd.Series(True, index=train.index)
    winners, rules = max(train.winner.sum(), 1), []
    for _ in range(4):
        best = None
        for f in features:
            for q in np.arange(0.1, 0.91, 0.1):
                t = train[f].quantile(q)
                for op in ("<", ">"):
                    drop = keep & (train[f] < t if op == "<" else train[f] > t)
                    lost = (train.winner & (~keep | drop)).sum() / winners
                    n_win = (drop & train.winner).sum()
                    n_bad = (drop & ~train.winner).sum()
                    gain = n_bad / len(train) - n_win / winners     # fallers removed vs winners lost
                    if lost <= 0.10 and n_bad >= 30 and gain > 0 and (best is None or gain > best[0]):
                        best = (gain, f, op, t, drop)
        if not best:
            break
        rules.append(best[1:4])
        keep &= ~best[4]
    return rules

def apply(x, rules):
    for f, op, t in rules:
        x = x[~(x[f] < t)] if op == "<" else x[~(x[f] > t)]
    return x

def main():
    a = collect()
    a.to_csv("first_candle_events.csv", index=False)
    features = list(a.columns[2:-5])
    train, test = a[a.date < SPLIT], a[a.date >= SPLIT]
    rules = find_rules(train, features)
    lines = [f"Big first candle study {START} to {END}",
             f"{len(a)} cases, {a.date.nunique()} days. Entry at 9:30, -2.5% stop or exit at close.",
             "Winner = reached UC or closed 15%+ up.", "",
             "Middle value, winners vs others (first 4 months):"]
    w, o = train[train.winner], train[~train.winner]
    spread = train[features].std().replace(0, 1)
    top = ((w[features].median() - o[features].median()) / spread).abs().sort_values(ascending=False).head(6)
    lines += [f"- {f}: {w[f].median():.2f} vs {o[f].median():.2f}" for f in top.index]
    lines += ["", "REJECT the stock if:"]
    lines += [f"- {f} {op} {t:.2f}" for f, op, t in rules] or ["- no useful rule found"]
    lines += ["", f"First 4 months, all: {summary(train)}", f"First 4 months, after rules: {summary(apply(train, rules))}",
              f"Last 2 months, all: {summary(test)}", f"Last 2 months, after rules: {summary(apply(test, rules))}",
              "", f"Failed requests: {len(FAILED)}"]
    c.send_telegram("\n".join(lines))
    send_file("first_candle_events.csv")

if __name__ == "__main__":
    try:
        main()
    except BaseException as e:
        c.send_telegram(f"First candle study failed: {e}")
        raise
