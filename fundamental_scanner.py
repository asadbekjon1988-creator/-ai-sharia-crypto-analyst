"""Conservative fundamental snapshot for Binance Spot scanner candidates.

Uses CoinGecko public coin metadata and market statistics only. It does not
produce buy/sell recommendations or claim Sharia compliance.
"""
from collections import defaultdict
from time import monotonic
import logging
import threading

import requests

BASE = "https://api.coingecko.com/api/v3"
TIMEOUT = 20
_lock = threading.Lock()
_cache = {}


def _cached(key, ttl, fetch):
    now = monotonic()
    with _lock:
        item = _cache.get(key)
        if item and now - item[0] < ttl:
            return item[1]
    value = fetch()
    with _lock:
        _cache[key] = (monotonic(), value)
    return value


def _get(path, params=None):
    response = requests.get(BASE + path, params=params or {}, timeout=TIMEOUT)
    response.raise_for_status()
    data = response.json()
    if data is None:
        raise ValueError("CoinGecko returned empty data")
    return data


def _coin_index():
    def fetch():
        rows = _get("/coins/list", {"include_platform": "false"})
        if not isinstance(rows, list):
            raise ValueError("CoinGecko coin list format is invalid")
        index = defaultdict(list)
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = str(row.get("symbol", "")).upper()
            coin_id = row.get("id")
            if symbol and coin_id:
                index[symbol].append(str(coin_id))
        return dict(index)
    return _cached("coin_index", 24 * 3600, fetch)


def analyze_symbols(symbols):
    """Return factual market/tokenomics snapshots keyed by base symbol.

    Ambiguous symbol matches are resolved using CoinGecko market-cap rank from
    one batched markets request. Missing/ambiguous data is explicitly marked.
    """
    requested = sorted({str(s).upper().removesuffix("USDT") for s in symbols if s})
    if not requested:
        return {}
    try:
        index = _coin_index()
        ids_by_symbol = {s: index.get(s, []) for s in requested}
        ids = sorted({coin_id for values in ids_by_symbol.values() for coin_id in values})
        if not ids:
            return {s: {"status": "CoinGecko mos loyihani topmadi"} for s in requested}
        # Limit the batch to a safe API URL size; scanner alert batches are normally small.
        ids = ids[:180]
        rows = _cached(
            ("markets", tuple(ids)),
            300,
            lambda: _get("/coins/markets", {
                "vs_currency": "usd",
                "ids": ",".join(ids),
                "order": "market_cap_desc",
                "per_page": 250,
                "page": 1,
                "sparkline": "false",
                "price_change_percentage": "24h",
            }),
        )
        if not isinstance(rows, list):
            raise ValueError("CoinGecko markets format is invalid")
        by_id = {str(row.get("id")): row for row in rows if isinstance(row, dict) and row.get("id")}
        result = {}
        for symbol in requested:
            matches = [by_id[cid] for cid in ids_by_symbol.get(symbol, []) if cid in by_id]
            if not matches:
                result[symbol] = {"status": "CoinGecko bozor ma'lumoti topilmadi"}
                continue
            # CoinGecko symbol collisions are resolved transparently by the strongest market-cap rank.
            matches.sort(key=lambda x: (x.get("market_cap_rank") is None, x.get("market_cap_rank") or 10**9))
            row = matches[0]
            market_cap = row.get("market_cap")
            fdv = row.get("fully_diluted_valuation")
            ratio = (fdv / market_cap) if isinstance(fdv, (int, float)) and isinstance(market_cap, (int, float)) and market_cap > 0 else None
            flags = []
            if ratio is not None and ratio >= 2:
                flags.append("FDV/Market Cap yuqori (2x yoki ko'p): kelajakdagi suyulish xavfi tekshirilsin")
            if row.get("max_supply") is None:
                flags.append("maksimal supply ko'rsatilmagan")
            if row.get("total_supply") is not None and row.get("circulating_supply") is not None and row["total_supply"] > 0:
                circulating_pct = row["circulating_supply"] / row["total_supply"] * 100
            else:
                circulating_pct = None
            result[symbol] = {
                "status": "ok",
                "name": row.get("name"),
                "market_cap": market_cap,
                "fdv": fdv,
                "fdv_mc_ratio": ratio,
                "rank": row.get("market_cap_rank"),
                "volume_24h": row.get("total_volume"),
                "change_24h": row.get("price_change_percentage_24h"),
                "circulating_supply": row.get("circulating_supply"),
                "total_supply": row.get("total_supply"),
                "max_supply": row.get("max_supply"),
                "circulating_pct": circulating_pct,
                "flags": flags,
                "updated_at": row.get("last_updated"),
            }
        return result
    except (requests.RequestException, ValueError, TypeError, KeyError, ZeroDivisionError):
        logging.getLogger(__name__).exception("Fundamental snapshot unavailable")
        return {s: {"status": "Fundamental manba vaqtincha ishlamadi"} for s in requested}


def format_snapshot(symbol, item):
    if not item or item.get("status") != "ok":
        return f"• {symbol}: {item.get('status', 'ma’lumot mavjud emas') if item else 'ma’lumot mavjud emas'}"
    def money(value):
        return "—" if value is None else (f"${value:,.0f}" if abs(value) >= 1 else f"${value:.6g}")
    rank = f"#{item['rank']}" if item.get("rank") is not None else "reyting yo'q"
    ratio = f"{item['fdv_mc_ratio']:.2f}x" if item.get("fdv_mc_ratio") is not None else "—"
    circ = f"{item['circulating_pct']:.1f}%" if item.get("circulating_pct") is not None else "—"
    change = f"{item['change_24h']:+.2f}%" if item.get("change_24h") is not None else "—"
    flags = "; ".join(item.get("flags") or []) or "aniq tokenomics ogohlantirishi yo'q"
    return (
        f"• {symbol} ({item.get('name') or 'nomi yo‘q'}): MC {money(item.get('market_cap'))}; "
        f"FDV {money(item.get('fdv'))}; FDV/MC {ratio}; rank {rank}; "
        f"muomaladagi supply {circ}; 24h hajm {money(item.get('volume_24h'))}; "
        f"24h o'zgarish {change}.\n  Tekshiruv: {flags}"
    )
