"""Educational historical indicator backtest for AI Sharia Crypto Analyst.

This standalone script evaluates a simple EMA20/EMA50 + RSI14 + MACD
histogram consensus against the next closed candle. It does not place trades
or produce personal trading instructions. Results are historical and not
predictive. Uses OKX public spot market data.
"""
import argparse
import statistics
import time
import requests

BASE = "https://www.okx.com/api/v5"
BAR_MS = {"15m": 900_000, "1H": 3_600_000, "4H": 14_400_000, "1D": 86_400_000}


def get_candles(symbol, bar, days):
    if bar not in BAR_MS:
        raise ValueError("Unsupported bar. Choose 15m, 1H, 4H, or 1D.")
    inst = symbol.upper().replace("USDT", "-USDT")
    since_ms = int((time.time() - days * 86400) * 1000)
    rows_by_ts = {}
    cursor = None
    session = requests.Session()
    while True:
        params = {"instId": inst, "bar": bar, "limit": "300"}
        if cursor is not None:
            params["after"] = str(cursor)
        response = session.get(BASE + "/market/history-candles", params=params, timeout=15)
        response.raise_for_status()
        payload = response.json()
        if payload.get("code") != "0":
            raise RuntimeError("OKX API error: " + str(payload.get("msg", "unknown")))
        batch = payload.get("data", [])
        if not batch:
            break
        oldest = min(int(r[0]) for r in batch)
        for r in batch:
            if len(r) > 8 and r[8] == "1" and int(r[0]) >= since_ms:
                rows_by_ts[int(r[0])] = {
                    "ts": int(r[0]), "open": float(r[1]), "high": float(r[2]),
                    "low": float(r[3]), "close": float(r[4]), "volume": float(r[7])
                }
        if oldest <= since_ms:
            break
        next_cursor = oldest
        if cursor == next_cursor:
            break
        cursor = next_cursor
        time.sleep(0.12)
    rows = [rows_by_ts[k] for k in sorted(rows_by_ts)]
    if len(rows) < 60:
        raise RuntimeError(f"Not enough closed candles: {len(rows)}")
    return rows


def ema(values, period):
    if len(values) < period:
        return [None] * len(values)
    alpha = 2 / (period + 1)
    seed = sum(values[:period]) / period
    out = [None] * (period - 1) + [seed]
    value = seed
    for x in values[period:]:
        value = alpha * x + (1 - alpha) * value
        out.append(value)
    return out


def rsi(values, period=14):
    out = [None] * len(values)
    if len(values) <= period:
        return out
    gains = [max(values[i] - values[i-1], 0) for i in range(1, len(values))]
    losses = [max(values[i-1] - values[i], 0) for i in range(1, len(values))]
    avg_g = sum(gains[:period]) / period
    avg_l = sum(losses[:period]) / period
    out[period] = 100.0 if avg_l == 0 else 100 - 100 / (1 + avg_g / avg_l)
    for i in range(period + 1, len(values)):
        avg_g = (avg_g * (period - 1) + gains[i-1]) / period
        avg_l = (avg_l * (period - 1) + losses[i-1]) / period
        out[i] = 100.0 if avg_l == 0 else 100 - 100 / (1 + avg_g / avg_l)
    return out


FEE_PCT = 0.2  # round-trip fee in percent, applied to bullish-signal trades

def run_backtest(rows):
    closes = [r["close"] for r in rows]
    e20, e50, e12, e26 = (ema(closes, p) for p in (20, 50, 12, 26))
    macd_line = [None if e12[i] is None or e26[i] is None else e12[i] - e26[i] for i in range(len(rows))]
    valid_macd = [x for x in macd_line if x is not None]
    signal_valid = ema(valid_macd, 9)
    signal_line = [None] * (len(rows) - len(signal_valid)) + signal_valid
    hist = [None if macd_line[i] is None or signal_line[i] is None else macd_line[i] - signal_line[i] for i in range(len(rows))]
    rs = rsi(closes)
    evaluated = correct = bullish = bearish = neutral = 0
    bull_gross, bull_net, all_moves = [], [], []
    for i in range(1, len(rows) - 1):
        if any(x[i] is None for x in (e20, e50, hist, rs)):
            continue
        move = (closes[i + 1] / closes[i] - 1) * 100
        all_moves.append(move)
        score = (1 if e20[i] > e50[i] else -1)
        score += 1 if closes[i] > e20[i] else -1
        score += 1 if hist[i] > 0 else -1
        score += 1 if rs[i] > 50 else -1
        if score >= 2:
            predicted = 1
            bullish += 1
            bull_gross.append(move)
            bull_net.append(move - FEE_PCT)
        elif score <= -2:
            predicted = -1
            bearish += 1
        else:
            neutral += 1
            continue
        actual = 1 if closes[i + 1] > closes[i] else -1
        evaluated += 1
        if predicted == actual:
            correct += 1
    accuracy = (100 * correct / evaluated) if evaluated else None
    return {
        "candles": len(rows), "evaluated": evaluated, "bullish": bullish,
        "bearish": bearish, "neutral": neutral, "correct": correct,
        "directional_accuracy_pct": accuracy,
        "bull_avg_gross_pct": statistics.mean(bull_gross) if bull_gross else None,
        "bull_avg_net_pct": statistics.mean(bull_net) if bull_net else None,
        "all_avg_pct": statistics.mean(all_moves) if all_moves else None,
    }


def main():
    parser = argparse.ArgumentParser(description="Educational OKX indicator backtest")
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--bar", choices=tuple(BAR_MS), default="4H")
    parser.add_argument("--days", type=int, default=30)
    args = parser.parse_args()
    if not 1 <= args.days <= 365:
        parser.error("--days must be between 1 and 365")
    rows = get_candles(args.symbol, args.bar, args.days)
    result = run_backtest(rows)
    print(f"Educational backtest: {args.symbol.upper()} | {args.bar} | last {args.days} days")
    print(f"Closed candles: {result['candles']}")
    print(f"Directional evaluations: {result['evaluated']}")
    print(f"Bullish labels: {result['bullish']} | bearish labels: {result['bearish']} | neutral skipped: {result['neutral']}")
    if result["directional_accuracy_pct"] is None:
        print("Directional accuracy: unavailable (no evaluated signals)")
    else:
        print(f"Directional accuracy: {result['directional_accuracy_pct']:.2f}% ({result['correct']}/{result['evaluated']})")
    print("Caveat: next-candle direction only; excludes fees, slippage, execution, and risk. Not a forecast.")


if __name__ == "__main__":
    main()
