"""Backtest of the bot's 4h signal states against forward returns.
Data: OKX public history candles (4H). Not investment advice.
Usage: python signal_backtest.py candles.json
candles.json: {"BTC-USDT": [[ts, open, high, low, close], ...], ...}
"""
import json, math, statistics, sys

FORWARD = 6            # 6 x 4h = 24h holding period
ROUND_TRIP_FEE = 0.2   # percent: 0.1% taker fee per side, assumed

def ema_series(vals, p):
    k = 2 / (p + 1); out = []; e = None
    for v in vals:
        e = v if e is None else v * k + e * (1 - k)
        out.append(e)
    return out

def rsi_series(vals, p=14):
    out = [None] * len(vals)
    if len(vals) <= p: return out
    gains = [max(vals[i] - vals[i - 1], 0) for i in range(1, len(vals))]
    losses = [max(vals[i - 1] - vals[i], 0) for i in range(1, len(vals))]
    ag = sum(gains[:p]) / p; al = sum(losses[:p]) / p
    for i in range(p, len(vals)):
        if i > p:
            ag = (ag * (p - 1) + gains[i - 1]) / p
            al = (al * (p - 1) + losses[i - 1]) / p
        out[i] = 100 if al == 0 else 100 - 100 / (1 + ag / al)
    return out

def states(closes):
    e20, e50, rs = ema_series(closes, 20), ema_series(closes, 50), rsi_series(closes)
    e12, e26 = ema_series(closes, 12), ema_series(closes, 26)
    line = [a - b for a, b in zip(e12, e26)]
    sig = ema_series(line, 9)
    hist = [m - s for m, s in zip(line, sig)]
    out = {}
    for i in range(60, len(closes) - FORWARD):
        if rs[i] is None: continue
        last = closes[i]
        if last > e20[i] > e50[i] and hist[i] > 0 and 45 <= rs[i] <= 68: s = "ijobiy"
        elif last < e50[i] or rs[i] >= 75 or rs[i] <= 25: s = "ehtiyotkor"
        else: s = "kuzatish"
        out[i] = s
    return out

def summarize(values):
    n = len(values)
    if n < 2: return None
    mean = statistics.mean(values); sd = statistics.stdev(values)
    t = mean / (sd / math.sqrt(n)) if sd else 0.0
    return {"n": n, "mean": mean, "median": statistics.median(values),
            "up_share": sum(1 for v in values if v > 0) / n, "t": t}

def run(candles_by_pair):
    per_state = {}
    base_all = []
    for pair, rows in candles_by_pair.items():
        closes = [r[4] for r in rows]
        st = states(closes)
        for i, s in st.items():
            gross = (closes[i + FORWARD] / closes[i] - 1) * 100
            net = gross - ROUND_TRIP_FEE if s == "ijobiy" else gross
            # sample every FORWARD candles to reduce overlap between samples
            if (i - 60) % FORWARD == 0:
                per_state.setdefault(s, []).append(net)
                base_all.append(gross)
    return per_state, base_all

if __name__ == "__main__":
    data = json.load(open(sys.argv[1] if len(sys.argv) > 1 else "candles.json"))
    per_state, base = run(data)
    print("Base (gross, non-overlapping):", summarize(base))
    for s, v in per_state.items():
        print(s, summarize(v))
