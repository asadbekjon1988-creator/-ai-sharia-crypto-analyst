"""Conservative fundamental snapshot for Binance Spot scanner candidates.

Uses CoinGecko public coin metadata and market statistics only. It does not
produce buy/sell recommendations or claim Sharia compliance.
"""
from collections import defaultdict
from datetime import datetime, timezone
from time import monotonic, sleep
import logging
import threading

import requests

BASE = "https://api.coingecko.com/api/v3"
TIMEOUT = 20
MARKETS_TTL = 3600          # 1 soat: bozor ma'lumoti shu vaqt ichida qayta so'ralmaydi
BATCH_SIZE = 25             # bir so'rovda ko'pi bilan 25 ta coin
PAUSE_BETWEEN_BATCHES = 3   # bo'laklar orasida kutish (sekund)
MAX_RETRY_WAIT = 60         # 429 da kutish chegarasi (sekund)
_lock = threading.Lock()
_cache = {}
_market_cache = {}          # coin_id -> (monotonic time, row)
_batch_failed_at = {}       # batch key -> monotonic time of last failure
BATCH_BACKOFF = 900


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
    for attempt in range(2):
        response = requests.get(BASE + path, params=params or {}, timeout=TIMEOUT)
        if response.status_code == 429 and attempt == 0:
            try:
                wait = int(response.headers.get("Retry-After", "30"))
            except ValueError:
                wait = 30
            sleep(min(max(wait, 1), MAX_RETRY_WAIT))
            continue
        response.raise_for_status()
        data = response.json()
        if data is None:
            raise ValueError("CoinGecko returned empty data")
        return data
    raise requests.RequestException("CoinGecko rate limit: retry failed")


_coin_index_failed_at = [0.0]
COIN_INDEX_BACKOFF = 3600


def _coin_index():
    if _coin_index_failed_at[0] > 0 and monotonic() - _coin_index_failed_at[0] < COIN_INDEX_BACKOFF:
        raise requests.RequestException("CoinGecko coin list backoff")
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
    try:
        return _cached("coin_index", 24 * 3600, fetch)
    except (requests.RequestException, ValueError, TypeError):
        _coin_index_failed_at[0] = monotonic()
        raise


def _market_rows(ids):
    """Return (rows_by_id, stale_ids, failed_ids).

    Fresh cache is used first. Only missing coins are requested, in small
    batches. If a batch fails, the last known row is used and marked stale.
    """
    now = monotonic()
    rows, stale, failed = {}, set(), set()
    missing = []
    with _lock:
        for cid in ids:
            item = _market_cache.get(cid)
            if item and now - item[0] < MARKETS_TTL:
                rows[cid] = item[1]
            else:
                missing.append(cid)

    batches = [missing[i:i + BATCH_SIZE] for i in range(0, len(missing), BATCH_SIZE)]
    for n, batch in enumerate(batches):
        batch_key = tuple(batch)
        if monotonic() - _batch_failed_at.get(batch_key, -BATCH_BACKOFF) < BATCH_BACKOFF:
            for cid in batch:
                with _lock:
                    old = _market_cache.get(cid)
                if old:
                    rows[cid] = old[1]
                    stale.add(cid)
                else:
                    failed.add(cid)
            continue
        try:
            data = _get("/coins/markets", {
                "vs_currency": "usd",
                "ids": ",".join(batch),
                "order": "market_cap_desc",
                "per_page": BATCH_SIZE,
                "page": 1,
                "sparkline": "false",
                "price_change_percentage": "24h",
            })
            if not isinstance(data, list):
                raise ValueError("CoinGecko markets format is invalid")
            with _lock:
                for row in data:
                    if isinstance(row, dict) and row.get("id"):
                        cid = str(row["id"])
                        _market_cache[cid] = (monotonic(), row)
                        rows[cid] = row
        except (requests.RequestException, ValueError, TypeError):
            _batch_failed_at[batch_key] = monotonic()
            logging.getLogger(__name__).warning("CoinGecko batch %d failed", n + 1)
            for cid in batch:
                with _lock:
                    old = _market_cache.get(cid)
                if old:
                    rows[cid] = old[1]
                    stale.add(cid)
                else:
                    failed.add(cid)
        if n < len(batches) - 1:
            sleep(PAUSE_BETWEEN_BATCHES)
    return rows, stale, failed


def analyze_symbols(symbols):
    """Return factual market/tokenomics snapshots keyed by base symbol.

    Ambiguous symbol matches are resolved using CoinGecko market-cap rank.
    Missing, stale or failed data is explicitly marked.
    """
    requested = sorted({str(s).upper().removesuffix("USDT") for s in symbols if s})
    if not requested:
        return {}
    try:
        index = _coin_index()
        # Exact IDs avoid ticker collisions; every configured ID is checked
        # against CoinGecko's current active coin list before it is used.
        exact_ids = {
            "BTC": "bitcoin", "ETH": "ethereum", "BNB": "binancecoin",
            "SOL": "solana", "XRP": "ripple", "ADA": "cardano",
            "DOGE": "dogecoin", "AVAX": "avalanche-2",
            "LINK": "chainlink", "LTC": "litecoin",
            "PAXG": "pax-gold", "XAUT": "tether-gold",
            "TRUMP": "official-trump",
        }
        known_ids = {coin_id for values in index.values() for coin_id in values}
        ids_by_symbol = {
            s: ([exact_ids[s]] if s in exact_ids and exact_ids[s] in known_ids
                else ([] if s in exact_ids else index.get(s, [])))
            for s in requested
        }
        ids = sorted({coin_id for values in ids_by_symbol.values() for coin_id in values})
        if not ids:
            return {s: {"status": "CoinGecko mos loyihani topmadi"} for s in requested}
        by_id, stale_ids, failed_ids = _market_rows(ids)
        result = {}
        for symbol in requested:
            candidate_ids = ids_by_symbol.get(symbol, [])
            matches = [by_id[cid] for cid in candidate_ids if cid in by_id]
            if not matches:
                if any(cid in failed_ids for cid in candidate_ids):
                    result[symbol] = {"status": "Fundamental manba vaqtincha ishlamadi"}
                else:
                    result[symbol] = {"status": "CoinGecko bozor ma'lumoti topilmadi"}
                continue
            # Ticker collisions are not guessed: a wrong CoinGecko project match can corrupt the fundamental check.
            if len(matches) > 1:
                result[symbol] = {
                    "status": "Ticker bir nechta CoinGecko loyihasiga mos; aniq identifikatsiya kerak",
                    "ambiguous": True,
                    "candidate_names": [str(x.get("name") or x.get("id")) for x in matches[:5]],
                }
                continue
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
            updated_at = row.get("last_updated")
            updated_age_hours = None
            if updated_at:
                try:
                    parsed = datetime.fromisoformat(str(updated_at).replace("Z", "+00:00"))
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=timezone.utc)
                    updated_age_hours = max(0.0, (datetime.now(timezone.utc) - parsed).total_seconds() / 3600)
                except (TypeError, ValueError):
                    updated_age_hours = None
            market_data_stale = (
                str(row.get("id")) in stale_ids
                or updated_age_hours is None
                or updated_age_hours > 24
            )
            name_lower = str(row.get("name") or "").lower()
            coin_id_lower = str(row.get("id") or "").lower()
            if str(row.get("id") or "") in ("pax-gold", "tether-gold"):
                asset_type = "gold_backed_token"
            elif any(
                marker in name_lower or marker in coin_id_lower
                for marker in ("tokenized stock", "tokenised stock", "bstocks", "xstock")
            ):
                asset_type = "tokenized_stock"
            else:
                asset_type = "crypto"
            result[symbol] = {
                "status": "ok",
                "stale": market_data_stale,
                "updated_age_hours": updated_age_hours,
                "asset_type": asset_type,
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


def evaluate_candidate(item):
    """Conservative gate: stale/unknown fundamentals and tokenized stocks cannot be crypto-confirmed."""
    if not item or item.get("status") != "ok":
        return {"eligible_early": False, "eligible_confirmed": False, "eligible_gold": False,
                "reason": (item or {}).get("status", "fundamental ma'lumot yo'q")}
    if item.get("asset_type") == "tokenized_stock":
        return {"eligible_early": False, "eligible_confirmed": False, "eligible_gold": False,
                "reason": "tokenlashtirilgan aksiya; kripto signalidan alohida"}
    if item.get("stale"):
        age = item.get("updated_age_hours")
        age_text = f"{age:.1f} soat" if isinstance(age, (int, float)) else "noma'lum vaqt"
        return {"eligible_early": False, "eligible_confirmed": False, "eligible_gold": False,
                "reason": f"fundamental ma'lumot eskirgan ({age_text})"}
    if item.get("asset_type") == "gold_backed_token":
        return {"eligible_early": False, "eligible_confirmed": False, "eligible_gold": True,
                "reason": "oltin bilan ta'minlangan token; alohida kuzatuv toifasi"}
    reasons = []
    ratio = item.get("fdv_mc_ratio")
    circ = item.get("circulating_pct")
    change = item.get("change_24h")
    if isinstance(ratio, (int, float)) and ratio >= 2:
        reasons.append("FDV/MC 2x yoki yuqori")
    if isinstance(circ, (int, float)) and circ < 30:
        reasons.append("muomaladagi supply 30% dan kam")
    if isinstance(change, (int, float)) and abs(change) >= 100:
        reasons.append("24 soatlik o'zgarish juda keskin (100% yoki ko'p)")
    # Missing max supply is shown as a caveat, not treated as proof of a bad project.
    return {
        "eligible_early": True,
        "eligible_confirmed": not reasons,
        "eligible_gold": False,
        "reason": "; ".join(reasons) if reasons else "asosiy fundamental sifat filtri o'tdi",
    }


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
    stale = " (eskirgan ma'lumot)" if item.get("stale") else ""
    return (
        f"• {symbol} ({item.get('name') or 'nomi yo‘q'}){stale}: MC {money(item.get('market_cap'))}; "
        f"FDV {money(item.get('fdv'))}; FDV/MC {ratio}; rank {rank}; "
        f"muomaladagi supply {circ}; 24h hajm {money(item.get('volume_24h'))}; "
        f"24h o'zgarish {change}.\n  Tekshiruv: {flags}"
    )
