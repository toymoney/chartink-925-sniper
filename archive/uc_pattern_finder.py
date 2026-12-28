"""Compare the 20 days before a UC with all other stock-days (mid/small cap, daily candles)."""
import itertools, os
from datetime import date, timedelta
import numpy as np, pandas as pd, requests
import chartink_925_sniper as c
from uc_full_backtest import candles, FAILED

END = date.today() - timedelta(days=1)
START = END - timedelta(days=183)
SPLIT = str(START + timedelta(days=122))

def build(daily, sym):
    """One row per day: did the 20 PREVIOUS days show each pattern, and did this day hit UC."""
    x = pd.DataFrame([r[:6] for r in daily], columns=["ts", "o", "h", "l", "c", "v"])
    if len(x) < 41:
        return None
    r = (x.h - x.l).replace(0, np.nan)
    vr = x.v / x.v.shift(1).rolling(20).median()     # volume vs its own past only
    body = (x.c - x.o).abs() / r
    up = (x.h - x[["o", "c"]].max(axis=1)) / r
    low = (x[["o", "c"]].min(axis=1) - x.l) / r
    rng = (x.h - x.l) / x.c * 100
    chg = x.c.pct_change() * 100
    day = {}
    for k in (.2, .35, .5): day[f"body<{k}"] = body < k
    for k in (.3, .4, .5, .6):
        day[f"upper shadow>{k}"] = up > k
        day[f"lower shadow>{k}"] = low > k
    for k in (1.5, 2, 3, 5): day[f"volume>{k}x"] = vr > k
    for k in (.3, .5): day[f"volume<{k}x"] = vr < k
    for k in (3, 5): day[f"up>{k}%"] = chg > k
    for k in (1, 2): day[f"range<{k}%"] = rng < k
    for b, v in itertools.product((.2, .35, .5), (1.5, 2, 3)):
        day[f"small candle(body<{b}) + volume>{v}x"] = (body < b) & (vr > v)
    for s, v in itertools.product((.4, .6), (1.5, 2, 3)):
        day[f"upper shadow>{s} + volume>{v}x"] = (up > s) & (vr > v)
        day[f"lower shadow>{s} + volume>{v}x"] = (low > s) & (vr > v)
    out = {}
    for name, m in day.items():
        for w in (1, 3, 10, 20):
            label = "last day" if w == 1 else f"in last {w} days"
            out[f"{name}, {label}"] = m.astype(float).shift(1).rolling(w).max().eq(1)
    out = pd.DataFrame(out)
    out["_day"] = x.ts.str[:10]
    out["_sym"] = sym
    out["_uc"] = x.h >= x.c.shift(1) * 1.199
    keep = (out._day >= str(START)) & (x.c.shift(1) > c.MIN_PRICE) & (x.index >= 40)
    return out[keep]

def send_file(path):
    token, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if token and chat:
        with open(path, "rb") as f:
            requests.post(f"https://api.telegram.org/bot{token}/sendDocument",
                          data={"chat_id": chat}, files={"document": f}, timeout=60).raise_for_status()

def main():
    frames = []
    universe = c.load_mid_smallcap_universe()
    for n, (sym, info) in enumerate(universe.items(), 1):
        t = build(candles(info["instrument_key"], "days", 1, START - timedelta(days=120), END), sym)
        if t is not None and len(t):
            frames.append(t)
        if n % 200 == 0:
            print(f"{n}/{len(universe)}", flush=True)
    a = pd.concat(frames, ignore_index=True)
    names = [k for k in a.columns if not k.startswith("_")]
    M = a[names].to_numpy(bool)
    uc = a._uc.to_numpy(bool)
    old = (a._day < SPLIT).to_numpy()

    def measure(mask, part):
        hits, shown = (mask & uc & part).sum(), (mask & part).sum()
        total = (uc & part).sum()
        return (100 * hits / total if total else 0, 100 * shown / part.sum(), 100 * hits / shown if shown else 0)

    def row(label, mask):
        r = {"pattern": label}
        for tag, part in (("first4m", old), ("last2m", ~old)):
            r[f"{tag}_UC_covered_%"], r[f"{tag}_all_days_%"], r[f"{tag}_UC_chance_%"] = measure(mask, part)
        return r

    singles = [row(k, M[:, i]) for i, k in enumerate(names)]
    # pairs of the 60 patterns with the best UC chance that still cover 20%+ of UCs
    good = sorted((i for i, r in enumerate(singles) if r["first4m_UC_covered_%"] >= 20),
                  key=lambda i: -singles[i]["first4m_UC_chance_%"])[:60]
    pairs = [row(f"{names[i]} AND {names[j]}", M[:, i] & M[:, j]) for i, j in itertools.combinations(good, 2)]
    res = pd.DataFrame(singles + pairs)
    res.to_csv("uc_pattern_results.csv", index=False)

    base = 100 * uc.mean()
    lines = [f"UC pattern search {START} to {END}", f"Stock-days {len(a)}, UC days {uc.sum()} ({base:.2f}%)", "",
             "Patterns in 100% of UCs (with % of ALL days showing them):"]
    full = res[(res["first4m_UC_covered_%"] == 100) & (res["last2m_UC_covered_%"] == 100)]
    full = full.sort_values("first4m_all_days_%").head(5)
    lines += [f"- {r.pattern}: {r['first4m_all_days_%']:.0f}%" for _, r in full.iterrows()] or ["- none"]
    lines += ["", "Highest UC chance (chosen on first 4 months):"]
    top = res[res["first4m_UC_covered_%"] >= 20].sort_values("first4m_UC_chance_%", ascending=False).head(5)
    lines += [f"- {r.pattern}: chance {r['first4m_UC_chance_%']:.1f}% then {r['last2m_UC_chance_%']:.1f}% in last 2m, "
              f"covers {r['last2m_UC_covered_%']:.0f}% of UCs" for _, r in top.iterrows()]
    lines += ["", f"Failed requests: {len(FAILED)}"]
    c.send_telegram("\n".join(lines))
    send_file("uc_pattern_results.csv")

if __name__ == "__main__":
    try:
        main()
    except BaseException as e:
        c.send_telegram(f"Pattern search failed: {e}")
        raise
