"""Broad Binance Spot market scanner with early and confirmed educational signals."""
from datetime import datetime, timezone, timedelta
from time import monotonic, sleep
import logging
import math
import os
import re
import threading

import requests

logger = logging.getLogger(__name__)
BASE = "https://data-api.binance.vision"
REQUEST_INTERVAL = 0.13
_request_lock = threading.Lock()
_last_request = [0.0]
_cache_lock = threading.Lock()
_cache = {}

EXCLUDED_BASES = {
    "USDC", "FDUSD", "TUSD", "DAI", "USDE", "PYUSD", "USD1", "EUR", "EURT",
    "USDP", "BUSD", "UST", "USTC", "USDS", "EURC", "EURI",
}
LEVERAGED_ENDINGS = ("UP", "DOWN", "BULL", "BEAR", "3L", "3S", "5L", "5S")
WIDTHS = {"15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
STALE_MS = {"15m": 30 * 60_000, "1h": 2 * 3_600_000, "4h": 8 * 3_600_000, "1d": 36 * 3_600_000}


def _cached(key, ttl, fetch):
    now = monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fetch()
    with _cache_lock:
        _cache[key] = (monotonic(), value)
    return value


def _get(path, params=None):
    with _request_lock:
        for attempt in range(4):
            wait = REQUEST_INTERVAL - (monotonic() - _last_request[0])
            if wait > 0:
                sleep(wait)
            response = requests.get(BASE + path, params=params or {}, timeout=18)
            _last_request[0] = monotonic()
            if response.status_code in (418, 429) and attempt < 3:
                try:
                    delay = float(response.headers.get("Retry-After", 2 ** (attempt + 1)))
                except (TypeError, ValueError):
                    delay = 2 ** (attempt + 1)
                sleep(min(max(delay, 1.0), 15.0))
                continue
            response.raise_for_status()
            return response.json()
    raise RuntimeError("Binance market scanner retry limit reached")


def market_universe():
    """All active USDT spot pairs above the configurable 24h quote-volume floor."""
    minimum_volume = float(os.getenv("MARKET_MIN_QUOTE_VOLUME_USD", "2000000"))
    if not math.isfinite(minimum_volume) or minimum_volume < 0:
        minimum_volume = 2_000_000.0

    def fetch():
        info = _get("/api/v3/exchangeInfo")
        tickers = _get("/api/v3/ticker/24hr")
        if not isinstance(info, dict) or not isinstance(tickers, list):
            raise ValueError("Binance exchange universe response has an invalid format")
        active = set()
        for item in info.get("symbols", []):
            if not isinstance(item, dict):
                continue
            symbol = str(item.get("symbol", "")).upper()
            base = str(item.get("baseAsset", "")).upper()
            if (item.get("status") != "TRADING" or str(item.get("quoteAsset", "")).upper() != "USDT"
                    or item.get("isSpotTradingAllowed") is not True
                    or not re.fullmatch(r"[A-Z0-9]{3,18}USDT", symbol)
                    or symbol != base + "USDT"
                    or base in EXCLUDED_BASES
                    or base.endswith(LEVERAGED_ENDINGS)):
                continue
            active.add(symbol)
        volume_by_symbol = {}
        for item in tickers:
            if not isinstance(item, dict):
                continue
            symbol = str(item.get("symbol", "")).upper()
            if symbol not in active:
                continue
            try:
                volume = float(item.get("quoteVolume") or 0)
            except (TypeError, ValueError):
                continue
            if math.isfinite(volume) and volume >= minimum_volume:
                volume_by_symbol[symbol] = volume
        return sorted(volume_by_symbol.items(), key=lambda pair: pair[1], reverse=True)

    return _cached(("universe", minimum_volume), 300, fetch)


def _ema_series(values, period):
    if len(values) < period:
        return []
    alpha = 2.0 / (period + 1)
    current = sum(values[:period]) / period
    output = [current]
    for value in values[period:]:
        current = alpha * value + (1.0 - alpha) * current
        output.append(current)
    return output


def _rsi(values, period=14):
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    if len(changes) < period:
        raise ValueError("RSI history is too short")
    gains = [max(value, 0.0) for value in changes]
    losses = [max(-value, 0.0) for value in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for index in range(period, len(changes)):
        avg_gain = (avg_gain * (period - 1) + gains[index]) / period
        avg_loss = (avg_loss * (period - 1) + losses[index]) / period
    if avg_loss == 0:
        return 100.0
    if avg_gain == 0:
        return 0.0
    return 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)


def _candles(symbol, interval):
    width = WIDTHS[interval]

    def fetch():
        raw = _get("/api/v3/klines", {
            "symbol": symbol, "interval": interval, "limit": "90"
        })
        if not isinstance(raw, list):
            raise ValueError("Binance kline response is not a list")
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        rows = []
        for item in raw:
            if not isinstance(item, list) or len(item) < 8:
                continue
            try:
                opened, closed = int(item[0]), int(item[6])
                if closed != opened + width - 1 or closed >= now_ms:
                    continue
                opened_price, high, low, close, quote_volume = map(
                    float, (item[1], item[2], item[3], item[4], item[7])
                )
            except (TypeError, ValueError, IndexError):
                continue
            values = (opened_price, high, low, close, quote_volume)
            if not all(math.isfinite(value) for value in values):
                continue
            if min(opened_price, high, low, close) <= 0 or quote_volume < 0:
                continue
            if high < max(opened_price, close, low) or low > min(opened_price, close, high):
                continue
            rows.append((opened, opened_price, high, low, close, quote_volume))
        rows.sort(key=lambda row: row[0])
        if len(rows) < 55:
            raise ValueError(f"{interval}: only {len(rows)} valid closed candles")
        rows = rows[-55:]
        for previous, current in zip(rows, rows[1:]):
            if current[0] - previous[0] != width:
                raise ValueError(f"{interval}: candle gap detected")
        close_ms = rows[-1][0] + width
        age_ms = now_ms - close_ms
        if age_ms < 0 or age_ms > STALE_MS[interval]:
            raise ValueError(f"{interval}: stale candle data")
        return rows, close_ms

    return _cached(("klines", symbol, interval), 60, fetch)


def _timeframe_metrics(symbol, interval):
    rows, close_ms = _candles(symbol, interval)
    closes = [row[4] for row in rows]
    volumes = [row[5] for row in rows]
    e20 = _ema_series(closes, 20)[-1]
    e50 = _ema_series(closes, 50)[-1]
    rsi_value = _rsi(closes)
    fast = _ema_series(closes, 12)
    slow = _ema_series(closes, 26)
    macd_line = [fast[index + 14] - slow[index] for index in range(len(slow))]
    signal_line = _ema_series(macd_line, 9)
    histogram = macd_line[-1] - signal_line[-1]
    average_volume = sum(volumes[-21:-1]) / 20
    volume_ratio = volumes[-1] / average_volume if average_volume > 0 else None
    metrics = {
        "close": closes[-1], "ema20": e20, "ema50": e50,
        "rsi": rsi_value, "macd_hist": histogram, "volume_ratio": volume_ratio,
    }
    values = [metrics[key] for key in ("close", "ema20", "ema50", "rsi", "macd_hist")]
    if not all(math.isfinite(value) for value in values):
        raise ValueError(f"{interval}: non-finite indicator")
    if not 0 <= rsi_value <= 100:
        raise ValueError(f"{interval}: RSI outside 0..100")
    score = 0
    score += 1 if e20 > e50 else -1
    score += 1 if closes[-1] > e20 else -1
    score += 1 if histogram > 0 else -1
    score += 1 if rsi_value > 50 else -1
    if volume_ratio is not None:
        score += 1 if volume_ratio >= 1.2 else (-1 if volume_ratio < 0.8 else 0)
    return {"score": score, "metrics": metrics, "close_ms": close_ms}


def scan_market(allowed_symbols=None):
    """Scan eligible Binance USDT spot pairs, optionally restricted to reviewed assets."""
    universe = market_universe()
    if allowed_symbols is not None:
        allowed = {str(symbol).upper() for symbol in allowed_symbols}
        universe = [(symbol, volume) for symbol, volume in universe if symbol in allowed]
    early = []
    confirmed = []
    failed = 0
    for symbol, quote_volume in universe:
        try:
            short = _timeframe_metrics(symbol, "15m")
            hourly = _timeframe_metrics(symbol, "1h")
            sm = short["metrics"]
            # Early = 15m momentum plus at least neutral-to-positive 1h context.
            early_match = (
                short["score"] >= 3 and hourly["score"] >= 0
                and sm["close"] > sm["ema20"] and sm["macd_hist"] > 0
            )
            if not early_match:
                continue
            candidate = {
                "symbol": symbol, "quote_volume": quote_volume,
                "price": sm["close"], "score_15m": short["score"],
                "score_1h": hourly["score"], "candle_15m": short["close_ms"],
            }
            try:
                four_hour = _timeframe_metrics(symbol, "4h")
                daily = _timeframe_metrics(symbol, "1d")
                weighted = (
                    short["score"] * 1 + hourly["score"] * 2
                    + four_hour["score"] * 3 + daily["score"] * 4
                )
                candidate.update({
                    "score_4h": four_hour["score"], "score_1d": daily["score"],
                    "consensus": weighted,
                    "candle_4h": four_hour["close_ms"],
                })
                if four_hour["score"] >= 2 and daily["score"] >= 1 and weighted >= 15:
                    confirmed.append(candidate)
                else:
                    early.append(candidate)
            except (requests.RequestException, ValueError, KeyError, IndexError, TypeError):
                # Keep the valid short-term candidate as early, never upgrade it.
                early.append(candidate)
        except (requests.RequestException, ValueError, KeyError, IndexError, TypeError, RuntimeError):
            failed += 1
            continue

    rank = lambda item: (item.get("consensus", item["score_15m"] + item["score_1h"]), item["quote_volume"])
    early.sort(key=rank, reverse=True)
    confirmed.sort(key=rank, reverse=True)
    return {
        "eligible": len(universe), "scanned": len(universe) - failed,
        "failed": failed, "early": early, "confirmed": confirmed,
        "minimum_volume": float(os.getenv("MARKET_MIN_QUOTE_VOLUME_USD", "2000000")),
    }
