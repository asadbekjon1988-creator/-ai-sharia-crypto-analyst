from datetime import datetime, time, timezone, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo
from time import monotonic, sleep
import asyncio
import json, logging, math, os, re, threading
import requests
import market_scanner
import fundamental_scanner
import signal_tracker
import sharia_filter
import psycopg
from telegram import Update, ReplyKeyboardMarkup
from telegram.ext import Application, CommandHandler, ContextTypes, MessageHandler, filters

logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)
COINGECKO_BASE = "https://api.coingecko.com/api/v3"
COIN_IDS = {
    "BTCUSDT": "bitcoin", "ETHUSDT": "ethereum", "BNBUSDT": "binancecoin",
    "SOLUSDT": "solana", "XRPUSDT": "ripple", "ADAUSDT": "cardano",
    "DOGEUSDT": "dogecoin", "AVAXUSDT": "avalanche-2"
}
WATCHLIST_FILE = Path(__file__).with_name("market_watchlist.json")
SYMBOL_RE = re.compile(r"^[A-Z0-9]{5,20}$")
TASHKENT = ZoneInfo("Asia/Tashkent")
PRICE_CACHE_SECONDS = 600
OHLC_CACHE_SECONDS = 3600

OWNER_CHAT_ID = int(os.getenv("OWNER_CHAT_ID", "0"))
if not OWNER_CHAT_ID:
    raise RuntimeError("OWNER_CHAT_ID environment variable is required")
DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL environment variable is required")

_cache = {}
_cache_lock = threading.Lock()

# OKX umumiy rate-limit himoyasi: parallel vazifalar so'rovlarni bir vaqtda yubormasin.
_OKX_REQUEST_INTERVAL = 0.20
_okx_request_lock = threading.Lock()
_okx_last_request_at = [0.0]

def cached_get(key, ttl, fetch):
    """Natijani ttl soniyagacha saqlaydi. Xato bo'lsa hech narsa saqlanmaydi."""
    now = monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fetch()
    with _cache_lock:
        _cache[key] = (monotonic(), value)
    return value

def _flipped(old_a, old_b, new_a, new_b):
    if None in (old_a, old_b, new_a, new_b):
        return None
    return (old_a > old_b) != (new_a > new_b)

def explain_change(old, new):
    """4 soatlik ko'rsatkichlardagi o'zgarishdan sababni qisqa matnda qaytaradi."""
    if not old or not new:
        return ["sabab aniqlanmadi (oldingi ko'rsatkich yo'q)"]
    reasons = []
    if _flipped(old["close"], old["ema20"], new["close"], new["ema20"]):
        reasons.append("narx EMA20 ni kesib o'tdi")
    if _flipped(old["ema20"], old["ema50"], new["ema20"], new["ema50"]):
        reasons.append("EMA20 EMA50 ni kesib o'tdi")
    if _flipped(old["macd_hist"], 0, new["macd_hist"], 0):
        reasons.append("MACD gistogrammasi ishorasini o'zgartirdi")
    for level in (30, 50, 70):
        if _flipped(old["rsi"], level, new["rsi"], level):
            reasons.append(f"RSI {level} ni kesib o'tdi")
    return reasons or ["aniq omil yo'q (ko'rsatkichlar kichik o'zgardi)"]

def owner_only(handler):
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        chat = update.effective_chat
        if not chat or chat.id != OWNER_CHAT_ID:
            logger.warning("Rejected command from unknown chat %s", chat.id if chat else None)
            return
        return await handler(update, context)
    return wrapper

# ---------- PostgreSQL ----------

def db():
    return psycopg.connect(DATABASE_URL, autocommit=True)

def load_seed_watchlist():
    try:
        data = json.loads(WATCHLIST_FILE.read_text(encoding="utf-8"))
        symbols = data.get("symbols", []) if isinstance(data, dict) else []
        return sorted({item.upper() for item in symbols if isinstance(item, str) and item.upper() in COIN_IDS and sharia_filter.is_reviewed_pair(item.upper())})
    except (OSError, json.JSONDecodeError, TypeError) as exc:
        logger.error("Seed watchlist load failed: %s", exc)
        return []

def init_db():
    with db() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS watchlist (symbol TEXT PRIMARY KEY)")
        conn.execute("""CREATE TABLE IF NOT EXISTS alerts (
            id SERIAL PRIMARY KEY, symbol TEXT NOT NULL,
            target DOUBLE PRECISION NOT NULL CHECK (target > 0),
            direction TEXT NOT NULL CHECK (direction IN ('above', 'below')),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
        conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS journal (id SERIAL PRIMARY KEY, symbol TEXT, note TEXT NOT NULL CHECK (char_length(note) <= 1000), created_at TIMESTAMPTZ NOT NULL DEFAULT now())")
        if conn.execute("SELECT COUNT(*) FROM watchlist").fetchone()[0] == 0:
            for symbol in load_seed_watchlist():
                conn.execute("INSERT INTO watchlist (symbol) VALUES (%s) ON CONFLICT DO NOTHING", (symbol,))

    signal_tracker.init_db(DATABASE_URL)

def get_watchlist():
    with db() as conn:
        rows = conn.execute("SELECT symbol FROM watchlist ORDER BY symbol").fetchall()
    return [row[0] for row in rows if sharia_filter.is_reviewed_pair(row[0])]

def add_watchlist(symbol):
    if not sharia_filter.is_reviewed_pair(symbol):
        raise ValueError('Aktiv Sharia tekshiruvidan o‘tgan ro‘yxatda yo‘q')
    with db() as conn:
        conn.execute("INSERT INTO watchlist (symbol) VALUES (%s) ON CONFLICT DO NOTHING", (symbol,))

def remove_watchlist(symbol):
    with db() as conn:
        cur = conn.execute("DELETE FROM watchlist WHERE symbol = %s", (symbol,))
        return cur.rowcount > 0

def add_alert(symbol, target, direction):
    with db() as conn:
        row = conn.execute(
            "INSERT INTO alerts (symbol, target, direction) VALUES (%s, %s, %s) RETURNING id",
            (symbol, target, direction)).fetchone()
    return row[0]

def list_alerts():
    with db() as conn:
        rows = conn.execute("SELECT id, symbol, target, direction FROM alerts ORDER BY id").fetchall()
    return [
        {"id": r[0], "symbol": r[1], "target": r[2], "direction": r[3]}
        for r in rows if sharia_filter.is_reviewed_pair(r[1])
    ]

def delete_alert(alert_id):
    with db() as conn:
        cur = conn.execute("DELETE FROM alerts WHERE id = %s", (alert_id,))
        return cur.rowcount > 0

def get_setting(key, default):
    with db() as conn:
        row = conn.execute("SELECT value FROM settings WHERE key = %s", (key,)).fetchone()
    return row[0] if row else default

def set_setting(key, value):
    with db() as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (%s, %s) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (key, value))

def add_journal(symbol, note):
    with db() as conn:
        row = conn.execute("INSERT INTO journal (symbol, note) VALUES (%s, %s) RETURNING id", (symbol, note)).fetchone()
    return row[0]

def list_journal(limit):
    with db() as conn:
        rows = conn.execute(
            "SELECT id, symbol, note, to_char(created_at AT TIME ZONE 'Asia/Tashkent', 'YYYY-MM-DD HH24:MI') "
            "FROM journal ORDER BY id DESC LIMIT %s", (limit,)).fetchall()
    return [{"id": r[0], "symbol": r[1], "note": r[2], "created_at": r[3]} for r in rows]

def load_allowlist():
    """Legacy seed-file reader; runtime watchlist is in PostgreSQL."""
    try:
        data = json.loads(WATCHLIST_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict): return {}
        symbols = data.get("symbols", [])
        if not isinstance(symbols, list): return {}
        valid = {x.upper() for x in symbols if isinstance(x, str) and x.upper() in COIN_IDS and sharia_filter.is_reviewed_pair(x.upper())}
        return {x: {"symbol": x} for x in valid}
    except (OSError, json.JSONDecodeError, TypeError) as exc:
        logger.error("Seed watchlist load failed: %s", exc)
        return {}

def load_watchlist():
    return get_watchlist()

def _coingecko_headers():
    api_key = os.getenv('COINGECKO_API_KEY')
    if not api_key:
        raise RuntimeError('COINGECKO_API_KEY Render Environment da topilmadi')
    return {'x-cg-demo-api-key': api_key}

def _fetch_spot(coin_id):
    response = requests.get(
        f"{COINGECKO_BASE}/simple/price",
        params={"ids": coin_id, "vs_currencies": "usd", "include_last_updated_at": "true"},
        headers=_coingecko_headers(), timeout=20,
    )
    response.raise_for_status()
    item = response.json().get(coin_id, {})
    price, updated = item.get("usd"), item.get("last_updated_at")
    if not isinstance(price, (int, float)) or not isinstance(updated, (int, float)):
        raise ValueError("CoinGecko narx yoki yangilanish vaqtini qaytarmadi")
    return float(price), int(updated)

def get_spot_price(symbol):
    symbol = symbol.upper()
    if not sharia_filter.is_reviewed_pair(symbol):
        raise ValueError("Aktiv amaldagi Sharia tekshiruvi ro'yxatida yo'q")
    coin_id = COIN_IDS.get(symbol)
    if not coin_id:
        raise ValueError("CoinGecko xaritasida aktiv topilmadi")
    price, updated = cached_get(("price", symbol), PRICE_CACHE_SECONDS, lambda: _fetch_spot(coin_id))
    age = max(0, int(datetime.now(timezone.utc).timestamp() - updated))
    return price, updated, age

def _fetch_ohlc_raw(coin_id, days):
    response = requests.get(
        f"{COINGECKO_BASE}/coins/{coin_id}/ohlc",
        params={"vs_currency": "usd", "days": days},
        headers=_coingecko_headers(), timeout=20,
    )
    response.raise_for_status()
    return response.json()

def get_klines(symbol, interval, limit=120):
    coin_id = COIN_IDS.get(symbol.upper())
    if not coin_id: raise ValueError('CoinGecko xaritasida aktiv topilmadi')
    if interval == '4h':
        days, candle_ms, max_age_ms = '30', 4 * 60 * 60 * 1000, 8 * 60 * 60 * 1000
    elif interval == '4d':
        # CoinGecko Demo OHLC: 31 kundan katta davrlar 4 kunlik sham qaytaradi.
        days, candle_ms, max_age_ms = '365', 4 * 24 * 60 * 60 * 1000, 5 * 24 * 60 * 60 * 1000
    else: raise ValueError('Qo‘llab-quvvatlanmaydigan vaqt oralig‘i')
    raw = cached_get(
        ("ohlc", symbol.upper(), interval), OHLC_CACHE_SECONDS,
        lambda: _fetch_ohlc_raw(coin_id, days),
    )
    if not isinstance(raw, list): raise ValueError('CoinGecko OHLC javobi noto‘g‘ri formatda')
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    candles = []
    for item in raw:
        if not isinstance(item, list) or len(item) < 5: continue
        ts = int(item[0])
        if ts + candle_ms > now: continue
        o, h, low, close = map(float, item[1:5])
        if min(o, h, low, close) <= 0 or h < max(o, close, low) or low > min(o, close, h): continue
        candles.append([ts, o, h, low, close, None])
    candles.sort(key=lambda row: row[0])
    candles = candles[-limit:]
    if len(candles) < 55:
        raise ValueError(f'{interval} uchun yopilgan OHLC shamlar yetarli emas: {len(candles)} ta')
    candle_start_ms = candles[-1][0]
    candle_close_ms = candle_start_ms + candle_ms
    candle_age_ms = now - candle_close_ms
    logger.info(
        'CoinGecko OHLC %s %s: candles=%s, start=%s, close=%s, close_age_hours=%.2f',
        symbol, interval, len(candles), candle_start_ms, candle_close_ms,
        candle_age_ms / 3600000
    )
    if candle_age_ms < 0:
        raise ValueError(f'{interval} sham hali yopilmagan; tahlilga qo‘shilmadi')
    if candle_age_ms > max_age_ms:
        raise ValueError(
            f'{interval} sham ma’lumoti eskirgan: oxirgi sham yopilganiga '
            f'{candle_age_ms // 3600000} soat bo‘lgan'
        )
    logger.info('CoinGecko OHLC candles fetched for %s (%s): %s', symbol, interval, len(candles))
    return candles
def ema(values, period):
    if len(values) < period: return None
    alpha = 2 / (period + 1)
    value = sum(values[:period]) / period
    for x in values[period:]: value = alpha * x + (1 - alpha) * value
    return value

def rsi(values, period=14):
    if len(values) <= period: return None
    changes = [values[i] - values[i-1] for i in range(1, len(values))]
    gains, losses = [max(x, 0) for x in changes], [max(-x, 0) for x in changes]
    ag, al = sum(gains[:period])/period, sum(losses[:period])/period
    for i in range(period, len(gains)):
        ag = (ag*(period-1)+gains[i])/period
        al = (al*(period-1)+losses[i])/period
    if al == 0: return 100.0
    if ag == 0: return 0.0
    return 100 - 100/(1 + ag/al)

def ema_series(values, period):
    """O(n) EMA seriyasi — MACD hisobini tezlashtiradi."""
    if len(values) < period:
        return []
    alpha = 2 / (period + 1)
    value = sum(values[:period]) / period
    out = [value]
    for x in values[period:]:
        value = alpha * x + (1 - alpha) * value
        out.append(value)
    return out

def macd(values):
    if len(values) < 35:
        return None, None, None
    e12 = ema_series(values, 12)
    e26 = ema_series(values, 26)
    offset = 26 - 12
    line = [e12[i + offset] - e26[i] for i in range(len(e26))]
    signal_series = ema_series(line, 9)
    if not signal_series:
        return None, None, None
    signal = signal_series[-1]
    return line[-1], signal, line[-1] - signal

def fmt(x): return "N/A" if x is None else f"{x:,.6g}"

def get_okx_klines(symbol, interval, limit=100):
    inst = okx_symbol(symbol)
    bar_map = {'15m': '15m', '1h': '1H', '4h': '4H', '1d': '1D'}
    bar = bar_map.get(interval)
    if not inst or not bar: raise ValueError('OKX interval yoki juftlik noto‘g‘ri')
    raw = cached_get(('okx_analysis_candles', symbol, bar), PRICE_CACHE_SECONDS,
                     lambda: _okx_get('/market/candles', {'instId': inst, 'bar': bar, 'limit': str(limit)}))
    confirmed = [row for row in raw if isinstance(row, list) and len(row) > 8 and row[8] == '1']
    confirmed.sort(key=lambda row: int(row[0]))
    candles = [[int(row[0]), float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[7])] for row in confirmed]
    if len(candles) < 55: raise ValueError(f'{interval} uchun OKX yopilgan shamlar yetarli emas: {len(candles)} ta')
    return candles[-limit:]



# Binance public Spot market data (API key is not required).
BINANCE_BASE = "https://data-api.binance.vision"
_BINANCE_REQUEST_INTERVAL = 0.12
_binance_request_lock = threading.Lock()
_binance_last_request_at = [0.0]

def _binance_get(path, params):
    """Binance public market-data request with global pacing and 429/418 backoff."""
    with _binance_request_lock:
        for attempt in range(4):
            wait_for_slot = _BINANCE_REQUEST_INTERVAL - (monotonic() - _binance_last_request_at[0])
            if wait_for_slot > 0:
                sleep(wait_for_slot)
            response = requests.get(BINANCE_BASE + path, params=params, timeout=15)
            _binance_last_request_at[0] = monotonic()
            if response.status_code in (418, 429) and attempt < 3:
                retry_after = response.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else 2 ** (attempt + 1)
                except (TypeError, ValueError):
                    delay = 2 ** (attempt + 1)
                delay = min(max(delay, 1.0), 15.0)
                logger.warning("Binance rate limit (%s); retry %s/3 in %.1fs: %s",
                               response.status_code, attempt + 1, delay, path)
                sleep(delay)
                continue
            response.raise_for_status()
            return response.json()
    raise RuntimeError("Binance so'rovining qayta urinishlari tugadi")


def get_binance_spot_price(symbol):
    """Binance 24h ticker last price and last-trade timestamp."""
    symbol = symbol.upper()
    if symbol not in COIN_IDS:
        raise ValueError("Binance kuzatuv ro'yxatida juftlik topilmadi")
    def fetch():
        body = _binance_get("/api/v3/ticker/24hr", {"symbol": symbol})
        price = float(body.get("lastPrice") or 0)
        close_time = int(body.get("closeTime") or 0)
        if price <= 0 or close_time <= 0:
            raise ValueError("Binance ticker narxi yoki vaqti noto'g'ri")
        return price, close_time
    price, updated_ms = cached_get(("binance_spot", symbol), 30, fetch)
    age = max(0, int(datetime.now(timezone.utc).timestamp() * 1000) - updated_ms) // 1000
    return price, age


def get_binance_klines(symbol, interval, limit=120):
    """Return only fully closed Binance Spot candles in [ts, O, H, L, C, quote volume] form."""
    symbol = symbol.upper()
    if symbol not in COIN_IDS:
        raise ValueError("Binance kuzatuv ro'yxatida juftlik topilmadi")
    widths = {"15m": 900000, "1h": 3600000, "4h": 14400000, "1d": 86400000}
    if interval not in widths:
        raise ValueError("Binance interval noto'g'ri")
    raw = cached_get(
        ("binance_klines", symbol, interval, limit), 60,
        lambda: _binance_get("/api/v3/klines", {
            "symbol": symbol, "interval": interval, "limit": str(min(max(limit, 55), 1000))
        })
    )
    if not isinstance(raw, list):
        raise ValueError("Binance Kline javobi noto'g'ri formatda")
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    candles = []
    for row in raw:
        if not isinstance(row, list) or len(row) < 8:
            continue
        try:
            open_ms, close_ms = int(row[0]), int(row[6])
            # Binance closeTime inclusive bo'ladi: openTime + interval - 1 ms.
            # Exchange qaytargan yopilish vaqti kutilgan chegaraga mos bo'lmasa,
            # shamni qabul qilmaymiz; hali yopilmagan sham ham chiqarib tashlanadi.
            expected_close_ms = open_ms + widths[interval] - 1
            if close_ms != expected_close_ms or close_ms >= now_ms:                continue
            o, high, low, close, quote_volume = map(float, (row[1], row[2], row[3], row[4], row[7]))
        except (TypeError, ValueError, IndexError):
            continue
        if min(o, high, low, close) <= 0 or high < max(o, close, low) or low > min(o, close, high):
            continue
        candles.append([open_ms, o, high, low, close, quote_volume])
    candles.sort(key=lambda item: item[0])
    candles = candles[-limit:]
    if len(candles) < 55:
        raise ValueError(f"{interval} uchun Binance yopilgan shamlar yetarli emas: {len(candles)} ta")
    candle_close_ms = candles[-1][0] + widths[interval]
    age_ms = now_ms - candle_close_ms
    max_age_ms = widths[interval] + 5 * 60 * 1000
    if age_ms < 0 or age_ms > max_age_ms:
        raise ValueError(f"{interval} Binance sham ma'lumoti eskirgan yoki hali yopilmagan")
    logger.info("Binance Spot klines %s %s: candles=%s close_age_seconds=%s",
                symbol, interval, len(candles), age_ms // 1000)
    return candles



# ============================================================
# MULTI-TIMEFRAME CONSENSUS — ta'limiy yo'nalish kelishuvi
# ============================================================

CONSENSUS_WEIGHTS = {"15m": 1, "1h": 2, "4h": 3, "1d": 4}
STALE_LIMITS = {
    "15m": timedelta(minutes=30),
    "1h": timedelta(hours=2),
    "4h": timedelta(hours=8),
    "1d": timedelta(hours=36),
}


def calculate_timeframe_score(tf_data):
    """Bitta timeframe uchun -5..+5 ball; yetishmagan qiymat xato qaytaradi."""
    required = ("ema20", "ema50", "close", "macd_hist", "rsi")
    for key in required:
        value = tf_data.get(key)
        if value is None:
            return None, f"'{key}' yetishmaydi"
        if not isinstance(value, (int, float)) or not math.isfinite(value):
            return None, f"'{key}' sonli yoki chekli qiymat emas"
    if min(tf_data["ema20"], tf_data["ema50"], tf_data["close"]) <= 0:
        return None, "EMA yoki yopilish narxi musbat emas"
    if not 0 <= tf_data["rsi"] <= 100:
        return None, "RSI 0..100 oralig'ida emas"
    volume_ratio = tf_data.get("volume_ratio")
    if volume_ratio is not None and (
        not isinstance(volume_ratio, (int, float))
        or not math.isfinite(volume_ratio) or volume_ratio < 0
    ):
        return None, "hajm nisbati noto'g'ri"

    score = 0
    score += 1 if tf_data["ema20"] > tf_data["ema50"] else -1
    score += 1 if tf_data["close"] > tf_data["ema20"] else -1
    score += 1 if tf_data["macd_hist"] > 0 else -1
    score += 1 if tf_data["rsi"] > 50 else -1

    # Hajm nisbati bo'lmasa, uni salbiy signal deb hisoblamaymiz.
    if volume_ratio is not None:
        if volume_ratio >= 1.2:
            score += 1
        elif volume_ratio < 0.8:
            score -= 1

    return score, None


def timeframe_state(score):
    if score is None:
        return "⚠️ Ma'lumot yo'q"
    if score >= 3:
        return "Ko'tarilish"
    if score <= -3:
        return "Pasayish"
    return "Aralash / noaniq"


def is_stale(tf, last_candle_close_utc):
    """Yopilgan shamning UTC vaqti bo'yicha eskirishni tekshiradi."""
    if tf not in STALE_LIMITS or last_candle_close_utc is None:
        return True
    if last_candle_close_utc.tzinfo is None:
        return True
    age = datetime.now(timezone.utc) - last_candle_close_utc.astimezone(timezone.utc)
    return age > STALE_LIMITS[tf] or age < timedelta(minutes=-5)


def consensus_label(normalized):
    if normalized >= 25:
        return "Kuchli ko'tarilish kelishuvi"
    if normalized >= 10:
        return "Ko'tarilish tomonga kelishuv"
    if normalized > -10:
        return "Aralash / noaniq"
    if normalized > -25:
        return "Pasayish tomonga kelishuv"
    return "Kuchli pasayish kelishuvi"


def calculate_consensus(timeframes_data):
    """Faqat yangi va to'liq metrikali timeframe'larni hisobga oladi."""
    details = {}
    weighted_sum = 0
    valid_weight_sum = 0
    valid_count = 0

    for tf, weight in CONSENSUS_WEIGHTS.items():
        entry = timeframes_data.get(tf)
        if entry is None:
            details[tf] = {"state": "⚠️ Ma'lumot yo'q", "score": None}
            continue
        if is_stale(tf, entry.get("last_close_utc")):
            details[tf] = {"state": "⚠️ Eskirgan", "score": None}
            continue

        score, error = calculate_timeframe_score(entry.get("data") or {})
        if score is None:
            details[tf] = {"state": f"⚠️ {error}", "score": None}
            continue

        details[tf] = {"state": timeframe_state(score), "score": score}
        weighted_sum += score * weight
        valid_weight_sum += weight
        valid_count += 1

    if valid_count < 3 or valid_weight_sum == 0:
        return {
            "details": details,
            "normalized": None,
            "consensus": "Umumiy xulosa yo'q — ma'lumot yetarli emas",
            "quality": "past — ma'lumot yetarli emas",
            "valid_count": valid_count,
        }

    normalized = (weighted_sum / (5 * valid_weight_sum)) * 50
    quality = "to'liq" if valid_count == 4 else "cheklangan"
    return {
        "details": details,
        "normalized": round(normalized, 2),
        "consensus": consensus_label(normalized),
        "quality": quality,
        "valid_count": valid_count,
    }


def format_consensus_report(symbol, result, market_type="spot"):
    lines = [f"🧭 {symbol} — timeframe'lar kelishuvi"]
    for tf in ("15m", "1h", "4h", "1d"):
        item = result["details"].get(tf, {})
        score = item.get("score")
        score_text = f" | ball: {score:+d}" if score is not None else ""
        lines.append(f"• {tf}: {item.get('state', '—')}{score_text}")

    lines.append(f"Umumiy xulosa: {result['consensus']}")
    lines.append(f"Tahlil sifati: {result['quality']} ({result['valid_count']}/4 TF)")
    if result.get("normalized") is not None:
        lines.append(f"Normallashtirilgan ball: {result['normalized']:+.2f} / 50")
    lines.extend([
        f"Bozor turi: {market_type}",
        "Shariatga muvofiqlik: avtomatik tasdiqlanmagan.",
        "Yakuniy xulosa uchun mustaqil tekshiruv zarur.",
        "Izoh: bu ko'rsatkich kelajakdagi narx yoki foyda kafolati emas.",
    ])
    return "\n".join(lines)


def validate_candle_series(rows, interval):
    """Oxirgi 55 shamning vaqt ketma-ketligi va OHLCV qiymatlarini tekshiradi."""
    widths = {"15m": 900000, "1h": 3600000, "4h": 14400000, "1d": 86400000}
    width = widths.get(interval)
    if width is None or len(rows) < 55:
        raise ValueError(f"{interval}: shamlar soni yoki timeframe noto'g'ri")
    recent = rows[-55:]
    previous_ts = None
    for index, row in enumerate(recent):
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            raise ValueError(f"{interval}: {index + 1}-sham formati noto'g'ri")
        ts, o, high, low, close, volume = row[:6]
        values = (o, high, low, close, volume)
        if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in values):
            raise ValueError(f"{interval}: shamda sonli bo'lmagan yoki cheksiz qiymat bor")
        if min(o, high, low, close) <= 0 or volume < 0:
            raise ValueError(f"{interval}: OHLC yoki hajm qiymati chegaradan tashqarida")
        if high < max(o, close, low) or low > min(o, close, high):
            raise ValueError(f"{interval}: High/Low mantiqiy tekshiruvdan o'tmadi")
        if not isinstance(ts, int) or ts % width != 0:
            raise ValueError(f"{interval}: sham ochilish vaqti timeframe chegarasiga mos emas")
        if previous_ts is not None and ts - previous_ts != width:
            raise ValueError(f"{interval}: oxirgi 55 sham orasida vaqt uzilishi yoki takror bor")
        previous_ts = ts
    return True


def analyze_timeframe(symbol, interval, label):
    rows = get_binance_klines(symbol, interval)
    validate_candle_series(rows, interval)
    closes = [float(row[4]) for row in rows]
    highs, lows = [float(row[2]) for row in rows], [float(row[3]) for row in rows]
    volumes = [float(row[5]) for row in rows]
    last = closes[-1]
    e20, e50, r = ema(closes, 20), ema(closes, 50), rsi(closes)
    ml, ms, mh = macd(closes)
    indicator_values = (e20, e50, r, ml, ms, mh)
    if any(v is None or not isinstance(v, (int, float)) or not math.isfinite(v)
           for v in indicator_values):
        raise ValueError(f"{interval}: EMA/RSI/MACD qiymatlari to'liq yoki chekli emas")
    if e20 <= 0 or e50 <= 0 or not 0 <= r <= 100:
        raise ValueError(f"{interval}: EMA yoki RSI qiymati mantiqiy chegaradan tashqarida")
    if not math.isclose(mh, ml - ms, rel_tol=1e-8, abs_tol=1e-10):
        raise ValueError(f"{interval}: MACD histogram = MACD - Signal tekshiruvi bajarilmadi")
    recent_low, recent_high = min(lows[-20:]), max(highs[-20:])
    avg_volume = sum(volumes[-21:-1]) / 20
    volume_ratio = volumes[-1] / avg_volume if avg_volume > 0 else None
    if volume_ratio is not None and (not math.isfinite(volume_ratio) or volume_ratio < 0):
        raise ValueError(f"{interval}: hajm nisbati noto'g'ri")
    if e20 is not None and e50 is not None and last > e20 > e50: trend = 'Ko‘tarilish yo‘nalishi'
    elif e20 is not None and e50 is not None and last < e20 < e50: trend = 'Pasayish yo‘nalishi'
    else: trend = 'Aralash / yonlama'
    if r is None: status = 'Noaniq'
    elif last > e20 and mh is not None and mh > 0 and 45 <= r <= 68: status = 'Momentum belgilari kuzatilmoqda (tasdiqlanmagan)'
    elif (e50 is not None and last < e50) or r >= 75 or r <= 25: status = 'Ehtiyotkor kuzatish'
    else: status = 'Kuzatish'
    width_ms = {'15m': 900000, '1h': 3600000, '4h': 14400000, '1d': 86400000}[interval]
    candle_start = datetime.fromtimestamp(rows[-1][0] / 1000, tz=timezone.utc).astimezone(TASHKENT)
    last_close_utc = datetime.fromtimestamp((rows[-1][0] + width_ms) / 1000, tz=timezone.utc)
    candle_close = last_close_utc.astimezone(TASHKENT)
    piv_lows, piv_highs = [], []
    w = 2
    for i in range(w, len(rows) - w):
        if lows[i] == min(lows[i-w:i+w+1]): piv_lows.append(lows[i])
        if highs[i] == max(highs[i-w:i+w+1]): piv_highs.append(highs[i])
    def zones(levels):
        groups = []
        for price in sorted(levels):
            if groups and abs(price - groups[-1][-1]) / groups[-1][-1] <= 0.01: groups[-1].append(price)
            else: groups.append([price])
        return [(sum(group) / len(group), len(group)) for group in groups]
    support = [(z, n) for z, n in zones(piv_lows) if z < last]
    resistance = [(z, n) for z, n in zones(piv_highs) if z > last]
    nearest_support = max(support, key=lambda item: item[0]) if support else None
    nearest_resistance = min(resistance, key=lambda item: item[0]) if resistance else None
    support_text = (f'${nearest_support[0]:,.6g} ({(last-nearest_support[0])/last:.2%} pastda; {nearest_support[1]} teginish)' if nearest_support else 'topilmadi')
    resistance_text = (f'${nearest_resistance[0]:,.6g} ({(nearest_resistance[0]-last)/last:.2%} yuqorida; {nearest_resistance[1]} teginish)' if nearest_resistance else 'topilmadi')
    details = (
        f'{label} ({interval}, Binance Spot):\n'
        f'• Oxirgi yopilgan sham vaqti (Toshkent): {candle_start.strftime("%Y-%m-%d %H:%M")} – {candle_close.strftime("%Y-%m-%d %H:%M")}\n'
        f'• Sham yopilish narxi (USD): {fmt(last)}\n'
        f'• Trend: {trend} | EMA20: {fmt(e20)} | EMA50: {fmt(e50)}\n'
        f'• RSI14: {fmt(r)}\n'
        f'• MACD: {fmt(ml)} | Signal: {fmt(ms)} | Histogram: {fmt(mh)}\n'
        f'• Oxirgi 20 sham High/Low (USD): {fmt(recent_low)} – {fmt(recent_high)}\n'
        + (f'• Quote hajm: oxirgi sham / 20 sham o‘rtachasi = {volume_ratio:.2f}x\n' if volume_ratio is not None else '• Quote hajm: ma’lumot yetarli emas; ballga qo‘shilmadi\n')
        + f'• Taxminiy support: {support_text}\n'
        f'• Taxminiy resistance: {resistance_text}\n'
        f'• Holat: {status}'
    )
    return {
        'status': status, 'details': details,
        'interval': interval, 'label': label,
        'last_close_utc': last_close_utc,
        'metrics': {
            'ema20': e20, 'ema50': e50, 'close': last,
            'macd_hist': mh, 'rsi': r, 'volume_ratio': volume_ratio,
        },
    }
OKX_BASE = "https://www.okx.com/api/v5"

def okx_symbol(symbol):
    return symbol[:-4] + "-USDT" if symbol.endswith("USDT") and len(symbol) > 4 else None

def _okx_get(path, params):
    """OKX so'rovlarini navbatlaydi va HTTP 429 bo'lsa ehtiyotkor qayta urinadi."""
    with _okx_request_lock:
        for attempt in range(4):
            wait_for_slot = _OKX_REQUEST_INTERVAL - (monotonic() - _okx_last_request_at[0])
            if wait_for_slot > 0:
                sleep(wait_for_slot)
            response = requests.get(OKX_BASE + path, params=params, timeout=15)
            _okx_last_request_at[0] = monotonic()
            if response.status_code == 429 and attempt < 3:
                retry_after = response.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else 2 ** attempt
                except (TypeError, ValueError):
                    delay = 2 ** attempt
                delay = min(max(delay, 1.0), 10.0)
                logger.warning("OKX rate limit (429); retry %s/3 in %.1fs: %s", attempt + 1, delay, path)
                sleep(delay)
                continue
            response.raise_for_status()
            body = response.json()
            if body.get("code") != "0":
                raise ValueError("OKX javobi: " + str(body.get("msg")))
            return body.get("data", [])
    raise RuntimeError("OKX so'rovining qayta urinishlari tugadi")

def okx_volume_context(symbol, bar="4H"):
    inst = okx_symbol(symbol)
    rows = cached_get(("okx_candles", symbol, bar), PRICE_CACHE_SECONDS,
                      lambda: _okx_get("/market/candles", {"instId": inst, "bar": bar, "limit": "41"}))
    confirmed = [r for r in rows if len(r) > 8 and r[8] == "1"]  # newest first
    if len(confirmed) < 21:
        raise ValueError("OKX shamlari yetarli emas")
    last = confirmed[0]
    vol_last = float(last[7])
    avg = sum(float(r[7]) for r in confirmed[1:21]) / 20
    ratio = vol_last / avg if avg else 0
    move = "ko'tarildi" if float(last[4]) >= float(last[1]) else "tushdi"
    return f"Hajm ({bar}): oxirgi yopilgan shamda narx {move}, hajm 20 shamlik o'rtachaning {ratio:.2f} barobari (${vol_last:,.0f})."

def okx_orderbook_context(symbol, depth=20):
    inst = okx_symbol(symbol)
    data = cached_get(("okx_book", symbol), 60,
                      lambda: _okx_get("/market/books", {"instId": inst, "sz": str(depth)}))
    book = data[0]
    bid_q = sum(float(p) * float(q) for p, q, *_ in book["bids"])
    ask_q = sum(float(p) * float(q) for p, q, *_ in book["asks"])
    imb = (bid_q - ask_q) / (bid_q + ask_q) if (bid_q + ask_q) else 0
    side = "xaridor tomoni kuchliroq" if imb > 0.1 else "sotuvchi tomoni kuchliroq" if imb < -0.1 else "muvozanatli"
    return f"Order book ({depth} daraja, snapshot): {side} (imbalans {imb:+.0%}). Bu vaqtinchalik ko'rinish, barqaror signal emas."

def support_resistance_context(symbol, last_price):
    rows = get_klines(symbol, '4h')
    highs = [float(r[2]) for r in rows]
    lows = [float(r[3]) for r in rows]
    w = 3
    piv_lows, piv_highs = [], []
    for i in range(w, len(rows) - w):
        if lows[i] == min(lows[i - w:i + w + 1]): piv_lows.append(lows[i])
        if highs[i] == max(highs[i - w:i + w + 1]): piv_highs.append(highs[i])
    def cluster(levels):
        groups = []
        for p in sorted(levels):
            if groups and abs(p - groups[-1][-1]) / groups[-1][-1] <= 0.01: groups[-1].append(p)
            else: groups.append([p])
        return [sum(g) / len(g) for g in groups]
    sups = [z for z in cluster(piv_lows) if z < last_price]
    ress = [z for z in cluster(piv_highs) if z > last_price]
    parts = []
    if sups: parts.append(f"eng yaqin qo'llab-quvvatlash ~${max(sups):,.6g}")
    if ress: parts.append(f"eng yaqin qarshilik ~${min(ress):,.6g}")
    if not parts: return "Support/resistance (4 soatlik): aniq zona topilmadi."
    return ("Support/resistance (4 soatlik, taxminiy): " + "; ".join(parts) +
            ". Bu tarixiy narxlardan hisoblangan zonalar, kirish yoki stop-loss nuqtasi emas.")

def build_extra_context(symbol, last_price):
    checks = [
        lambda: okx_volume_context(symbol),
        lambda: okx_orderbook_context(symbol),
        lambda: support_resistance_context(symbol, last_price),
    ]
    out = []
    for check in checks:
        try:
            out.append(check())
        except Exception:
            logger.exception("Extra context failed for %s", symbol)
            out.append("Qo'shimcha ma'lumotning bir qismi vaqtincha olinmadi.")
    return "\n".join(out)

COINBASE_BASE = "https://api.exchange.coinbase.com"

def coinbase_product(symbol):
    base = symbol.upper()
    if base.endswith("USDT"):
        base = base[:-4]
    return base + "-USD"

def get_coinbase_spot_price(symbol):
    """Coinbase ommaviy ticker (AQSh birjasi, kalit talab qilmaydi)."""
    product = coinbase_product(symbol)
    def fetch():
        response = requests.get(
            COINBASE_BASE + "/products/" + product + "/ticker",
            headers={"User-Agent": "sharia-crypto-analyst"},
            timeout=15,
        )
        response.raise_for_status()
        body = response.json()
        price = float(body.get("price") or 0)
        if price <= 0:
            raise ValueError("Coinbase ticker narxi noto'g'ri")
        return price, int(datetime.now(timezone.utc).timestamp())
    price, fetched_at = cached_get(("coinbase_spot", product), 60, fetch)
    age = max(0, int(datetime.now(timezone.utc).timestamp()) - fetched_at)
    return price, age


def validate_market_inputs(symbol, spot, spot_age, consensus_result):
    """CoinGecko va Binance narxlarini solishtiradi; OKX/Coinbase qo'shimcha tekshiruv."""
    issues = []
    warnings = []
    discrepancies = {}
    binance_price = None
    okx_price = None
    coinbase_price = None
    if spot_age is None or spot_age > 15 * 60:
        issues.append("CoinGecko joriy narxi eskirgan")
    # Binance Spot is the primary candle source and a mandatory live-price cross-check.
    try:
        binance_price, binance_age = get_binance_spot_price(symbol)
        if binance_age > 120:
            issues.append(f"Binance ticker eskirgan ({binance_age} soniya)")
        discrepancies["CoinGecko/Binance"] = abs(spot - binance_price) / ((spot + binance_price) / 2) * 100
        if discrepancies["CoinGecko/Binance"] > 1.0:
            issues.append(f"CoinGecko/Binance narx farqi {discrepancies['CoinGecko/Binance']:.2f}% (chegara 1.00%)")
    except Exception as exc:
        issues.append(f"Binance Spot narxini tasdiqlab bo'lmadi: {exc}")

    # OKX remains an independent optional comparison; its rate limit must not block Binance analysis.
    try:
        ticker = cached_get(("okx_ticker", symbol), 30,
                           lambda: _okx_get("/market/ticker", {"instId": okx_symbol(symbol)}))
        if not ticker or not isinstance(ticker[0], dict):
            raise ValueError("OKX ticker javobi bo'sh")
        okx_price = float(ticker[0].get("last") or 0)
        okx_ts = int(ticker[0].get("ts") or 0)
        ticker_age = max(0, int(datetime.now(timezone.utc).timestamp() * 1000) - okx_ts)
        if okx_price <= 0 or okx_ts <= 0:
            raise ValueError("OKX ticker narxi yoki vaqti noto'g'ri")
        if ticker_age > 120_000:
            warnings.append(f"OKX ticker eskirgan ({ticker_age // 1000} soniya)")
        if binance_price is not None:
            discrepancies["Binance/OKX"] = abs(binance_price - okx_price) / ((binance_price + okx_price) / 2) * 100
            if discrepancies["Binance/OKX"] > 1.0:
                issues.append(f"Binance/OKX narx farqi {discrepancies['Binance/OKX']:.2f}% (chegara 1.00%)")
    except Exception as exc:
        warnings.append(f"OKX qo'shimcha narx tekshiruvi bajarilmadi: {exc}")

    # Coinbase remains optional; compare only when it returns a fresh valid ticker.
    try:
        coinbase_price, coinbase_age = get_coinbase_spot_price(symbol)
        if coinbase_age > 120:
            warnings.append(f"Coinbase ticker cache eskirgan ({coinbase_age} soniya)")
        if binance_price is not None:
            discrepancies["Binance/Coinbase"] = abs(binance_price - coinbase_price) / ((binance_price + coinbase_price) / 2) * 100
            if discrepancies["Binance/Coinbase"] > 1.0:
                warnings.append(f"Binance/Coinbase narx farqi {discrepancies['Binance/Coinbase']:.2f}%")
    except Exception as exc:
        warnings.append(f"Coinbase qo'shimcha narx tekshiruvi bajarilmadi: {exc}")

    details = consensus_result.get("details", {})
    valid = [details.get(tf, {}).get("score") for tf in ("15m", "1h", "4h", "1d")]
    if consensus_result.get("valid_count") != 4 or any(v is None for v in valid):
        issues.append("4 timeframe to'liq va yangi emas")
        alignment = "Aniqlanmadi"
    else:
        bullish = sum(v >= 3 for v in valid)
        bearish = sum(v <= -3 for v in valid)
        if bullish >= 3 and bearish == 0:
            alignment = "Ko'tarilish tomonga mos (kamida 3/4)"
        elif bearish >= 3 and bullish == 0:
            alignment = "Pasayish tomonga mos (kamida 3/4)"
        else:
            alignment = "Timeframe'lar o'zaro qarama-qarshi yoki yetarlicha mos emas"
            issues.append(alignment)

    return {
        "valid": not issues,
        "issues": issues,
        "alignment": alignment,
        "binance_price": binance_price,
        "okx_price": okx_price,
        "discrepancies": discrepancies,
        "coinbase_price": coinbase_price,
        "warnings": warnings,
    }

def analyze(symbol, include_extra=True):
    symbol = symbol.upper()
    if not sharia_filter.is_reviewed_pair(symbol):
        return (f'{symbol}: shariat tekshiruvi tasdiqlanmagan yoki muddati tugagan. Tahlil bekor qilindi.'), None
    allowed = get_watchlist()
    if symbol not in allowed:
        return (f'{symbol} kuzatuv ro‘yxatida yo‘q. Avval /add {symbol} buyrug‘idan foydalaning.'), None
    spot, updated, age = get_spot_price(symbol)
    if age > 15 * 60: raise ValueError(f'CoinGecko joriy narx ma’lumoti eskirgan: {age // 60} daqiqa')
    updated_text = datetime.fromtimestamp(updated, tz=timezone.utc).astimezone(TASHKENT).strftime('%Y-%m-%d %H:%M:%S')
    age_text = f'{age // 60} daqiqa {age % 60} soniya'
    timeframe_specs = [
        ('15m', 'Juda qisqa muddat'),
        ('1h', 'Qisqa muddat'),
        ('4h', 'O‘rta muddat'),
        ('1d', 'Kunlik yo‘nalish'),
    ]
    timeframes = []
    consensus_data = {}
    for interval, label in timeframe_specs:
        try:
            item = analyze_timeframe(symbol, interval, label)
            timeframes.append(item)
            consensus_data[interval] = {
                'data': item['metrics'],
                'last_close_utc': item['last_close_utc'],
            }
        except Exception as exc:
            logger.warning("Timeframe analysis failed for %s %s: %s", symbol, interval, exc)
            timeframes.append({
                'status': "Ma'lumot yo'q",
                'details': f"{label} ({interval}, Binance Spot):\n• ⚠️ Ma'lumot olinmadi: {exc}",
                'interval': interval,
                'label': label,
            })

    consensus_result = calculate_consensus(consensus_data)
    validation = validate_market_inputs(symbol, spot, age, consensus_result)
    consensus_text = format_consensus_report(symbol, consensus_result, market_type="spot")
    validation_text = (
        "\n🛡 Ma'lumot tekshiruvi: " + ("O'TDI" if validation["valid"] else "O'TMADI — ssenariy bekor qilinadi")
        + "\n• Timeframe mosligi: " + validation["alignment"]
        + ("\n• Tekshiruv izohi: " + "; ".join(i for i in validation["issues"] if i != validation["alignment"]) if any(i != validation["alignment"] for i in validation["issues"]) else "")
        + ("\n• Ogohlantirish: " + "; ".join(validation.get("warnings", [])) if validation.get("warnings") else "")
    )
    binance_p = validation.get("binance_price")
    binance_text = "$" + fmt(binance_p) if binance_p is not None else "aniqlanmadi"
    okx_p = validation.get("okx_price")
    okx_text = "$" + fmt(okx_p) if okx_p is not None else "aniqlanmadi"
    cb_p = validation.get("coinbase_price")
    cb_text = "$" + fmt(cb_p) if cb_p is not None else "aniqlanmadi"
    disc = validation.get("discrepancies") or {}
    disc_text = ", ".join(f"{name} {value:.3f}%" for name, value in disc.items())
    report = (
        f'📊 {symbol} — spot bozorining ta’limiy kuzatuvi\n\n'
        f'💵 CoinGecko joriy narxi: ${fmt(spot)}\n'
        f'💵 Binance spot narxi: {binance_text} | OKX spot narxi: {okx_text} | Coinbase spot narxi: {cb_text}\n'
        + (f'📏 Narx farqlari: {disc_text}\n' if disc else '')
        + f'🕒 Manba yangilangan vaqt (Toshkent): {updated_text}\n'
        f'⌛ Ma’lumot yoshi: {age_text}\n\n'
        + '\n\n'.join(item['details'] for item in timeframes) + '\n\n'
        + consensus_text + validation_text + '\n\n'
        'Ro‘yxat: foydalanuvchi kiritgan ta’limiy kuzatuv juftligi; shariatga muvofiqlik mustaqil tasdiqlanmagan.\n\n'
        'Indikatorlar va tarixiy zonalar xato bo‘lishi mumkin. Bu moliyaviy maslahat, fatvo yoki shaxsiy savdo ko‘rsatmasi emas.'
    )
    if include_extra:
        extra = build_extra_context(symbol, spot)
        marker = 'Ro\u2018yxat:'
        report = report.replace(marker, '📎 Qo\'shimcha ma\'lumot (OKX, taxminiy):\n' + extra + '\n\n' + marker, 1)
    return report, {'timeframes': timeframes, 'consensus': consensus_result['consensus'], 'price': spot, 'normalized': consensus_result.get('normalized'), 'valid_count': consensus_result.get('valid_count'), 'updated': updated, 'age': age, 'validation': validation}
@owner_only
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = ReplyKeyboardMarkup([["📌 Tavsiya"], ["📊 Tahlil", "📋 Ro‘yxat"]], resize_keyboard=True)
    await update.message.reply_text("Assalomu alaykum! AI Sharia Crypto Analyst. Bot spot bozorini ta’limiy tahlil qiladi, savdo bajarmaydi. Tugmalardan foydalaning yoki /help buyrug‘ini yuboring.", reply_markup=keyboard)

@owner_only
async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "/list — kuzatuv ro'yxati\n"
        "/add ETHUSDT — ro'yxatga qo'shish\n"
        "/remove DOGEUSDT — ro'yxatdan olib tashlash\n"
        "/check BTCUSDT — bitta juftlik hisoboti\n"
        "/compare BTCUSDT ETHUSDT — ikki juftlikni solishtirish\n"
        "/whitelist — tasdiqlangan Sharia ro'yxati\n"
        "/scan — ro'yxatdagi barcha juftliklar\n"
        "/marketscan — Binance Spot bozorini to'liq skanerlash\n"
        "/alert BTCUSDT 60000 [above|below] — narx ogohlantirishi\n"
        "/alerts — faol ogohlantirishlar\n"
        "/cancel 2 — ogohlantirishni bekor qilish\n"
        "/time 09:30 — kunlik hisobot vaqtini belgilash\n"
        "/data BTCUSDT — narx va manba ma'lumoti\n"
        "/journal [SYMBOL] izoh — qaror jurnali (oxirgi 10 ta: /journal)\n"
        "/learn — indikatorlar haqida qisqa qo'llanma\n"
        "📌 Tavsiya — tugma: kuzatuv ro'yxati uchun ta'limiy virtual ssenariy (trend, support/resistance; real savdo tavsiyasi emas)\n"
        "📊 Tahlil — tugma: batafsil tahlilni boshlash\n"
        "📋 Ro'yxat — tugma: kuzatuv ro'yxatini ko'rsatish\n"
        "/help — yordam"
    )

def calculate_virtual_outcomes(entry, stop, tp1, tp2, trend, capital=100.0):
    """Ta'limiy virtual hisob; real order bajarilmaydi. Komissiya round-trip."""
    rate = float(os.getenv("VIRTUAL_COMMISSION_RATE", "0.001"))
    if rate < 0 or rate > 0.05:
        raise ValueError("VIRTUAL_COMMISSION_RATE 0..0.05 oralig'ida bo'lishi kerak")
    if entry <= 0 or capital <= 0:
        raise ValueError("Virtual kapital va kirish narxi musbat bo'lishi kerak")
    direction = 1.0  # spot rejim: faqat long
    quantity = capital / entry

    def outcome(exit_price):
        if exit_price is None or exit_price <= 0:
            return None
        gross = (exit_price - entry) * quantity * direction
        entry_fee = capital * rate
        exit_fee = quantity * exit_price * rate
        fees = entry_fee + exit_fee
        net = gross - fees
        return {
            "gross": gross, "fees": fees, "net": net,
            "final_no_fee": capital + gross,
            "final_with_fee": capital + net,
            "fee_rate": rate,
        }

    return {
        "capital": capital,
        "tp1": outcome(tp1),
        "tp2": outcome(tp2),
        "sl": outcome(stop),
        "quantity": quantity,
        "risk_reward": (abs(tp2 - entry) / abs(stop - entry)
                        if stop is not None and tp2 is not None and stop != entry else None),
    }


def format_virtual_money(value):
    return f"{value:+.2f} $" if value is not None else "—"


def format_virtual_results(results):
    """Ixcham va o'qilishi oson virtual PnL hisoboti."""
    if not results or any(results.get(k) is None for k in ("tp1", "tp2", "sl")):
        return "\n💵 VIRTUAL NATIJA: hisoblanmadi — darajalar to'liq emas."
    rate_pct = results["tp1"]["fee_rate"] * 100
    capital = results["capital"]
    lines = ["\n━━━━━━━━━━━━━━━━━━", "💵 VIRTUAL HISOB-KITOB",
             f"Boshlang'ich kapital: USD {capital:.2f}",
             f"Komissiya: {rate_pct:.3f}% kirish + {rate_pct:.3f}% chiqish",
             "", "Natija | Sof PnL | Yakuniy kapital"]
    for label, key in (("🎯 TP1", "tp1"), ("🏁 TP2", "tp2"), ("🛑 SL", "sl")):
        item = results[key]
        pnl_pct = item["net"] / capital * 100
        lines.append(f"{label} | {format_virtual_money(item['net'])} ({pnl_pct:+.2f}%) | USD {item['final_with_fee']:.2f}")
        lines.append(f"   Komissiya: USD {item['fees']:.2f}")
    rr = results.get("risk_reward")
    lines.extend(["", f"Risk/Foyda (TP2): 1:{rr:.2f}" if rr is not None else "Risk/Foyda: —",
                  "ℹ️ Nazariy hisob: spread/slippage/ijro farqi kiritilmagan.",
                  "Real savdo emas; foyda kafolati yoki shaxsiy tavsiya emas.", "━━━━━━━━━━━━━━━━━━"])
    return "\n".join(lines)

def timeframe_explanation(data):
    """Mavjud indikatorlardan daliliy qisqa izoh; AI uydirmasi yo'q."""
    out = []
    for item in data.get("timeframes") or []:
        m = item.get("metrics") or {}; tf = item.get("interval", "?")
        close, e20, e50, rsi_v, hist = (m.get(k) for k in ("close", "ema20", "ema50", "rsi", "macd_hist"))
        if None in (close, e20, e50, rsi_v, hist):
            out.append(f"• {tf}: indikatorlar to'liq emas"); continue
        trend = "narx EMA20/50 dan yuqori" if close > e20 and close > e50 else ("narx EMA20/50 dan past" if close < e20 and close < e50 else "narx EMA chiziqlari oralig'ida/aralash")
        ema = "EMA20 > EMA50" if e20 > e50 else ("EMA20 < EMA50" if e20 < e50 else "EMA20 = EMA50")
        macd = "MACD histogram musbat" if hist > 0 else ("MACD histogram manfiy" if hist < 0 else "MACD histogram nol")
        rsi = "RSI 70+ yuqori zona" if rsi_v >= 70 else ("RSI 30− past zona" if rsi_v <= 30 else f"RSI {rsi_v:.1f} — neytral oralig'")
        out.append(f"• {tf}: {trend}; {ema}; {macd}; {rsi}.")
    return "\n".join(out) if out else "• Izoh uchun indikatorlar yetarli emas."

def format_tavsiya_scenario(symbol, data):
    """Ta'limiy ssenariy: qisqa, o'qilishi oson hisobot. Hisoblash mantiqi o'zgarmagan."""
    price = data.get("price")
    score = data.get("normalized")
    age = data.get("age")
    validation = data.get("validation") or {"valid": False, "issues": ["Majburiy ma'lumot tekshiruvi mavjud emas"], "alignment": "Aniqlanmadi"}
    age_min = age // 60 if age is not None else "?"
    if (not validation.get("valid") or price is None or score is None
            or data.get("valid_count", 0) != 4 or age is None or age > 900):
        lines = [
            f"📌 {symbol} — TAHLIL (ta’limiy)",
            "",
            f"💰 Narx: {'$' + fmt(price) if price is not None else 'aniqlanmadi'}",
            "🧭 Holat: KUTISH — tekshiruvdan o'tmadi",
            f"🛡 Tasdiq: {validation.get('alignment', 'Aniqlanmadi')}",
        ]
        reasons = [i for i in validation.get("issues", []) if i != validation.get("alignment")]
        if reasons:
            lines.append("⚠️ Sabab: " + "; ".join(reasons))
        lines += ["", f"⌛ Ma’lumot yoshi: {age_min} daqiqa", "",
                  "Ta’limiy ssenariy bekor qilindi; darajalar chiqarilmadi."]
        return "\n".join(lines)

    # Entry/SL/TP faqat Binance Spot yopilgan 4h shamlaridan hisoblanadi.
    rows = get_binance_klines(symbol, "4h")
    highs = [float(row[2]) for row in rows]
    lows = [float(row[3]) for row in rows]
    w = 3
    pivot_lows, pivot_highs = [], []
    for i in range(w, len(rows) - w):
        if lows[i] == min(lows[i-w:i+w+1]): pivot_lows.append(lows[i])
        if highs[i] == max(highs[i-w:i+w+1]): pivot_highs.append(highs[i])
    supports = [v for v in pivot_lows if v < price]
    resistances = [v for v in pivot_highs if v > price]
    support = max(supports) if supports else None
    resistance = min(resistances) if resistances else None
    trend = "O‘sish" if score >= 10 else ("Pasayish" if score <= -10 else "Aralash")
    strength = "Kuchli" if abs(score) >= 25 else ("O‘rtacha" if abs(score) >= 10 else "Zaif")
    virtual_entry = price
    # Spot faqat yuqoriga yo'naltirilgan ssenariy: pasayishda short yo'q.
    # Darajalar faqat to'liq 4 TF tekshiruvi, yaqin support va 2R maqsadni
    # qoplaydigan resistance mavjud bo'lsa chiqariladi.
    if (trend == "O‘sish" and support is not None and resistance is not None
            and price > support and resistance > price):
        risk = price - support
        stop = support
        tp1, tp2 = price + risk, price + 2*risk
        if risk > 0 and resistance >= tp2:
            status = "KUTISH — ijobiy spot ssenariy; tasdiqni kuting"
        else:
            risk = None
            stop = tp1 = tp2 = None
            status = "KUTISH — resistance 1:2 maqsadni tasdiqlamaydi"
    else:
        risk = None
        stop = tp1 = tp2 = None
        status = ("KUTISH — pasayish trend: spot rejimida short signal chiqarilmaydi"
                  if trend == "Pasayish" else "KUTISH — support/resistance darajalari yetarli emas")

    def money(v):
        return "$" + fmt(v) if v is not None else "—"

    lines = [
        f"📌 {symbol} — {'SPOT SENARIY' if risk is not None else 'SPOT TAHLIL'} (ta’limiy)",
        "",
        f"💰 Narx: {money(price)}",
        f"📈 Trend: {trend} · kuchi: {strength}",
        f"🧭 Holat: {status}",
        f"🛡 Tasdiq: {validation.get('alignment', 'Aniqlanmadi')}",
        "",
    ]
    if risk is not None:
        lines += [
            "🎯 Spot darajalari (faqat ta’limiy ssenariy)",
            f"• Kirish: {money(virtual_entry)}",
            f"• Stop-Loss: {money(stop)}",
            f"• TP1: {money(tp1)}",
            f"• TP2: {money(tp2)}",
            "• Risk/Foyda: 1:2 (TP2)",
            "",
        ]
    lines += [
        f"📊 Support: {money(support)} · Resistance: {money(resistance)}",
        "",
        "🧩 Indikatorlar",
        timeframe_explanation(data),
        "",
    ]
    if risk is not None:
        virtual = calculate_virtual_outcomes(virtual_entry, stop, tp1, tp2, trend, 100.0)
        lines.append("💵 Virtual hisob (100 USD, komissiya bilan)")
        for label, key in (("TP1", "tp1"), ("TP2", "tp2"), ("SL", "sl")):
            item = virtual[key]
            lines.append(f"• {label}: {item['net']:+.2f}$ → ${item['final_with_fee']:.2f}")
        lines += ["ℹ️ Spred va slippage hisobga olinmagan.", ""]
    lines += [
        f"⌛ Ma’lumot yoshi: {age // 60} daqiqa",
        "",
        "⚠️ Ta’limiy kuzatuv. Real savdo tavsiyasi emas; shariat mosligi mustaqil tekshiriladi.",
    ]
    return "\n".join(lines)

@owner_only
async def tavsiya_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    symbols = await asyncio.to_thread(get_watchlist)
    if not symbols:
        await update.message.reply_text("Kuzatuv ro‘yxati bo‘sh. Avval /add BTCUSDT kabi juftlik qo‘shing.")
        return
    selected = symbols[:8]
    await update.message.reply_text(
        "⏳ Ta’limiy senariylar hisoblanmoqda: " + ", ".join(selected) +
        "\nQo‘shimcha orderbook so‘rovlari o‘tkazib yuboriladi — natija tezroq kelishi uchun."
    )
    completed = 0
    for symbol in selected:
        try:
            _, data = await asyncio.to_thread(analyze, symbol, False)
            if data:
                report = await asyncio.to_thread(format_tavsiya_scenario, symbol, data)
                # Himoya: formatter kelajakda async bo‘lib qolsa ham Telegram'ga coroutine yuborilmasin.
                if asyncio.iscoroutine(report):
                    report = await report
                if not isinstance(report, str):
                    report = str(report)
                await update.message.reply_text(report)
                completed += 1
            else:
                await update.message.reply_text(f"{symbol}: KUTISH — kuzatuv ro‘yxatida yo‘q.")
        except Exception:
            logger.exception("Tavsiya button analysis failed for %s", symbol)
            await update.message.reply_text(f"{symbol}: KUTISH — ma’lumot olinmadi. Keyingi juftlik tekshiriladi.")
    await update.message.reply_text(f"✅ Tavsiya hisoboti yakunlandi: {completed}/{len(selected)} ta juftlik.")


@owner_only
async def tahlil_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    symbols = await asyncio.to_thread(get_watchlist)
    if not symbols:
        await update.message.reply_text("Kuzatuv ro‘yxati bo‘sh. Avval /add BTCUSDT kabi juftlik qo‘shing.")
        return
    symbol = "BTCUSDT" if "BTCUSDT" in symbols else symbols[0]
    await update.message.reply_text(f"⏳ {symbol} bo‘yicha batafsil spot tahlil olinmoqda...")
    try:
        report, _ = await asyncio.to_thread(analyze, symbol)
        await update.message.reply_text(report)
    except requests.RequestException:
        logger.exception("Tahlil button market API request failed for %s", symbol)
        await update.message.reply_text("Bozor ma’lumotlari vaqtincha olinmadi. Texnik sabab logga yozildi.")
    except Exception:
        logger.exception("Tahlil button analysis failed for %s", symbol)
        await update.message.reply_text("Tahlilni hisoblashda xatolik yuz berdi. Keyingi urinishda qayta tekshiring.")

@owner_only
async def ro_yxat_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await list_command(update, context)

@owner_only
async def add_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Foydalanish: /add ETHUSDT"); return
    symbol = context.args[0].upper()
    if symbol not in COIN_IDS:
        await update.message.reply_text("Qo'llab-quvvatlanadigan juftliklar: " + ", ".join(COIN_IDS)); return
    if not sharia_filter.is_reviewed_pair(symbol):
        await update.message.reply_text(f"{symbol} Sharia tekshiruvidan o'tgan ro'yxatda yo'q yoki tekshiruv muddati tugagan. Qo'shilmadi."); return
    if symbol in get_watchlist():
        await update.message.reply_text(f"{symbol} allaqachon ro'yxatda."); return
    add_watchlist(symbol)
    await update.message.reply_text(f"{symbol} PostgreSQL ro'yxatiga qo'shildi.")
@owner_only
async def remove_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Foydalanish: /remove DOGEUSDT"); return
    symbol = context.args[0].upper()
    if remove_watchlist(symbol):
        await update.message.reply_text(f"{symbol} PostgreSQL ro'yxatidan olib tashlandi.")
    else:
        await update.message.reply_text(f"{symbol} ro'yxatda yo'q.")

@owner_only
async def alert_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if len(context.args) not in (2, 3):
        await update.message.reply_text("Foydalanish: /alert BTCUSDT 60000 [above|below]"); return
    symbol = context.args[0].upper()
    if symbol not in COIN_IDS or not sharia_filter.is_reviewed_pair(symbol):
        await update.message.reply_text("Bu juftlik qo'llab-quvvatlanmaydi yoki Sharia tekshiruvidan o'tmagan."); return
    try:
        target = float(context.args[1].replace(",", ""))
    except ValueError:
        await update.message.reply_text("Narx noto'g'ri. Masalan: /alert BTCUSDT 60000"); return
    if not (target > 0 and target < float("inf")):
        await update.message.reply_text("Narx musbat va haqiqiy son bo'lishi kerak."); return
    try:
        price, _, _ = await asyncio.to_thread(get_spot_price, symbol)
    except (requests.RequestException, ValueError, RuntimeError):
        await update.message.reply_text("Joriy narx olinmadi, ogohlantirish saqlanmadi."); return
    if len(context.args) == 3:
        direction = context.args[2].lower()
        if direction not in ("above", "below"):
            await update.message.reply_text("Yo'nalish above yoki below bo'lishi kerak."); return
    else:
        direction = "above" if target > price else "below"
    alert_id = add_alert(symbol, target, direction)
    side = "yuqoriga" if direction == "above" else "pastga"
    await update.message.reply_text(
        f"Saqlandi (#{alert_id}): {symbol} ${target:,.6g} dan {side} o'tganda xabar beraman. "
        "Ogohlantirish PostgreSQL'da saqlanadi; bu savdo ko'rsatmasi emas."
    )

@owner_only
async def alerts_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    items = list_alerts()
    if not items:
        await update.message.reply_text("Faol ogohlantirish yo'q."); return
    lines = [
        f"#{a['id']}: {a['symbol']} ${a['target']:,.6g} {'yuqoriga' if a['direction'] == 'above' else 'pastga'}"
        for a in items
    ]
    await update.message.reply_text("Faol ogohlantirishlar:\n" + "\n".join(lines))

@owner_only
async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args or not context.args[0].isdigit():
        await update.message.reply_text("Foydalanish: /cancel 2"); return
    alert_id = int(context.args[0])
    if delete_alert(alert_id):
        await update.message.reply_text(f"#{alert_id} ogohlantirish bekor qilindi.")
    else:
        await update.message.reply_text(f"#{alert_id} faol ogohlantirish topilmadi.")

@owner_only
async def time_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args or not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", context.args[0]):
        current = get_setting("daily_report_time", "08:00")
        await update.message.reply_text(f"Hozirgi kunlik hisobot vaqti: {current} (Toshkent). O'zgartirish: /time 09:30")
        return
    set_setting("daily_report_time", context.args[0])
    if context.application.job_queue:
        schedule_daily_report(context.application.job_queue, context.args[0])
    await update.message.reply_text(
        f"Kunlik hisobot vaqti {context.args[0]} (Toshkent) qilib saqlandi va darhol qo'llandi."
    )

@owner_only
async def list_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    items = get_watchlist()
    await update.message.reply_text(
        "Sharia tekshiruvidan o'tgan aktivlar asosidagi kuzatuv ro'yxati hozircha bo'sh." if not items
        else "Sharia tekshiruvidan o'tgan kuzatuv juftliklari: " + ", ".join(items)
    )

@owner_only
async def check_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Foydalanish: /check BTCUSDT"); return
    symbol = context.args[0].upper()
    if not SYMBOL_RE.fullmatch(symbol):
        await update.message.reply_text("Juftlik belgisi noto'g'ri."); return
    await update.message.reply_text("Bozor ma'lumotlari olinmoqda...")
    try:
        report, _ = await asyncio.to_thread(analyze, symbol)
        await update.message.reply_text(report)
    except requests.RequestException as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        logger.exception("Market API request failed for %s; HTTP=%s", symbol, status)
        await update.message.reply_text("Bozor ma'lumotlari vaqtincha olinmadi. Texnik sabab logga yozildi.")
    except (ValueError, KeyError, IndexError, RuntimeError):
        logger.exception("Analysis failed for %s", symbol)
        await update.message.reply_text("Tahlilni hisoblashda xatolik yuz berdi.")

@owner_only
async def scan_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    symbols = get_watchlist()
    if not symbols:
        await update.message.reply_text("Kuzatuv ro'yxati bo'sh. Tekshirilgan aktiv yo'q."); return
    selected = symbols[:10]
    await update.message.reply_text(f"{len(selected)} ta juftlik tekshirilmoqda...")
    lines = ["📋 Kuzatuv ro'yxati xulosasi (ta'limiy, savdo signali emas)"]
    for symbol in selected:
        try:
            _, data = await asyncio.to_thread(analyze, symbol, False)
            if data is None:
                lines.append(f"• {symbol}: ro'yxatda yo'q")
                continue
            if not data.get("validation", {}).get("valid"):
                lines.append(f"• {symbol}: TAHLIL BEKOR QILINDI — 4 timeframe/manba tekshiruvi o'tmadi")
                continue
            four_h = data["timeframes"][2]["status"]
            lines.append(f"• {symbol}: {data['consensus']} | 4h: {four_h}")
        except (requests.RequestException, ValueError, KeyError, IndexError, RuntimeError, TypeError):
            logger.exception("Scan analysis failed for %s", symbol)
            lines.append(f"• {symbol}: ma'lumot olinmadi")
    lines.append("Batafsil: /check SYMBOL")
    await update.message.reply_text("\n".join(lines))

@owner_only
async def compare_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    args = [a.upper() for a in (context.args or [])]
    if len(args) != 2 or not all(SYMBOL_RE.fullmatch(a) for a in args):
        await update.message.reply_text("Foydalanish: /compare BTCUSDT ETHUSDT"); return
    if args[0] == args[1]:
        await update.message.reply_text("Ikki xil juftlik kiriting."); return
    await update.message.reply_text("⏳ Solishtirilmoqda...")
    lines = ["⚖️ Ta'limiy solishtirish (savdo signali emas)"]
    for symbol in args:
        try:
            _, data = await asyncio.to_thread(analyze, symbol, False)
            if data is None:
                lines.append(f"• {symbol}: kuzatuv ro'yxatida yo'q")
                continue
            if not data.get("validation", {}).get("valid"):
                lines.append(f"• {symbol}: TAHLIL BEKOR QILINDI — 4 timeframe/manba tekshiruvi o'tmadi")
                continue
            lines.append(
                f"• {symbol}: ${fmt(data['price'])} | {data['consensus']} | "
                f"4h: {data['timeframes'][2]['status']}"
            )
        except (requests.RequestException, ValueError, KeyError, IndexError, RuntimeError, TypeError):
            logger.exception("Compare failed for %s", symbol)
            lines.append(f"• {symbol}: ma'lumot olinmadi")
    lines.append("Batafsil: /check SYMBOL")
    await update.message.reply_text("\n".join(lines))

WHITELIST_FILE = Path(__file__).with_name("sharia_whitelist.json")

@owner_only
async def whitelist_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    assets = sharia_filter.load_reviewed_assets()
    if not assets:
        await update.message.reply_text(
            "📜 Amaldagi Sharia tekshiruvidan o'tgan coinlar ro'yxati bo'sh.\n"
            "Bot barcha coinlarni skanerdan chiqarib turibdi. Ro'yxatga faqat tekshiruv manbasi, tekshiruvchi, sana va amal qilish muddati ko'rsatilgan aktiv kiritiladi."
        ); return
    lines = ["📜 Amaldagi Sharia tekshiruvi qayd etilgan aktivlar:"]
    for symbol, a in sorted(assets.items()):
        lines.append(
            f"• {symbol} | tekshiruvchi: {a['reviewer']} | sana: {a['review_date']} | "
            f"amal qiladi: {a['valid_until']} | manba: {a['source']}"
        )
    lines.append("Eslatma: bot tekshiruvni mustaqil fatvo sifatida bermaydi; manba va qarorni foydalanuvchi mustaqil tekshiradi.")
    await update.message.reply_text("\n".join(lines))

@owner_only
async def learn_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📘 Qisqa qo'llanma\n• RSI — narx harakati tezligini o'lchaydi; yakka holda qaror bermaydi.\n"
        "• MACD — EMA farqlari orqali momentumni ko'rsatadi.\n• EMA20/EMA50 — trendni silliqlab ko'rsatadi.\n"
        "• Support/resistance — oldingi narxlardan hisoblangan taxminiy zonalar.\n"
        "• Limit order — belgilangan narx yoki qulayroq narxda bajarilishini so'raydi, ammo bajarilishi kafolatlanmaydi.\n"
        "• Risk — narx o'zgarishi, likvidlik va ma'lumot xatolari ehtimoli.\n\n"
        "📘 Indikatorlar (qisqa)\n"
        "• RSI (14): narx o'zgarishlarining tezligi va kuchini 0 dan 100 gacha o'lchaydi. 70 dan yuqori bo'lsa ortiqcha sotib olingan, 30 dan past bo'lsa ortiqcha sotilgan bo'lishi mumkin. Bu qat'iy signal emas: kuchli trendda RSI uzoq vaqt 70 dan yuqori turishi mumkin.\n\n"
        "• MACD: ikki EMA (odatda 12 va 26) orasidagi farqni ko'rsatadi. MACD chizig'i signal chizig'ini yuqoridan kessa, momentum kuchayayotganiga belgi bo'lishi mumkin; pastdan kessa, susayayotganiga belgi bo'lishi mumkin.\n\n"
        "• EMA20 / EMA50: so'nggi 20 va 50 davr narxlarining eksponensial o'rtacha qiymati. Qisqa EMA uzun EMA ustida bo'lsa, ko'tarilish trendiga, pastda bo'lsa pasayish trendiga ishora qilishi mumkin. Bu kesishuv ko'pincha kechikib signal beradi.\n\n"
        "Muhim: ko'rsatkichlar o'tmish narx ma'lumotlariga asoslanadi va kelajakdagi harakatni kafolatlamaydi. Ularni boshqa omillar bilan birga, bitta manba sifatida ko'ring.\n\n"
        "Bot shaxsiy kirish narxi, stop-loss, take-profit yoki savdo miqdorini tavsiya qilmaydi."
    )

@owner_only
async def data_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Foydalanish: /data BTCUSDT"); return
    symbol = context.args[0].upper()
    if not SYMBOL_RE.fullmatch(symbol):
        await update.message.reply_text("Juftlik belgisi noto'g'ri."); return
    watchlist = await asyncio.to_thread(get_watchlist)
    if symbol not in watchlist:
        await update.message.reply_text(f"{symbol} kuzatuv ro'yxatida yo'q. Avval /add {symbol} ishlating."); return
    try:
        price, updated, age = await asyncio.to_thread(get_spot_price, symbol)
    except requests.RequestException:
        logger.exception("Price fetch failed for %s", symbol)
        await update.message.reply_text("Narx ma'lumoti vaqtincha olinmadi. Texnik sabab logga yozildi."); return
    except (ValueError, KeyError, RuntimeError):
        logger.exception("Price data error for %s", symbol)
        await update.message.reply_text("Narx ma'lumotini olishda xatolik yuz berdi."); return
    updated_text = datetime.fromtimestamp(updated, tz=timezone.utc).astimezone(TASHKENT).strftime('%Y-%m-%d %H:%M:%S')
    stale = "\n⚠️ Ma'lumot eskirgan bo'lishi mumkin." if age > 15 * 60 else ""
    await update.message.reply_text(
        f"📋 {symbol} — ma'lumot\n"
        f"💵 CoinGecko narxi: ${fmt(price)}\n"
        f"🕒 Manba vaqti (Toshkent): {updated_text}\n"
        f"⌛ Ma'lumot yoshi: {age // 60} daqiqa {age % 60} soniya{stale}\n\n"
        "Bu faqat narx ma'lumoti, tavsiya emas. Qarorni o'zingiz qabul qiling."
    )

@owner_only
async def journal_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        entries = await asyncio.to_thread(list_journal, 10)
        if not entries:
            await update.message.reply_text("Jurnal bo'sh. Foydalanish: /journal BTCUSDT sizning izohingiz"); return
        text = "\n".join(f"#{e['id']} {e['created_at']} {e['symbol'] or '-'}: {e['note']}" for e in entries)
        await update.message.reply_text(text); return
    first = context.args[0].upper()
    if first in COIN_IDS:
        symbol, note = first, " ".join(context.args[1:]).strip()
    else:
        symbol, note = None, " ".join(context.args).strip()
    if not note:
        await update.message.reply_text("Izoh kiriting: /journal BTCUSDT sizning izohingiz"); return
    if len(note) > 1000:
        await update.message.reply_text("Izoh 1000 belgidan oshmasin."); return
    entry_id = await asyncio.to_thread(add_journal, symbol, note)
    await update.message.reply_text(f"Saqlandi (#{entry_id}). Jurnalni ko'rish: /journal")


async def market_scan(context: ContextTypes.DEFAULT_TYPE):
    """Faqat Sharia tekshiruvidan o'tgan aktivlarni Binance Spot'da skanerlaydi."""
    approved_pairs = sorted(sharia_filter.reviewed_pairs())
    if not approved_pairs:
        logger.info("Sharia-filtered market scan skipped: no currently approved assets")
        return
    try:
        result = await asyncio.to_thread(market_scanner.scan_market, approved_pairs)
    except Exception:
        logger.exception("Binance full-market scan failed")
        return

    state = context.application.bot_data.setdefault("market_signal_state", {})
    fresh_early = []
    fresh_confirmed = []
    for item in result.get("confirmed", []):
        key = "confirmed:" + item["symbol"]
        if state.get(key) != item.get("candle_4h"):
            state[key] = item.get("candle_4h")
            fresh_confirmed.append(item)
    for item in result.get("early", []):
        key = "early:" + item["symbol"]
        if state.get(key) != item.get("candle_15m"):
            state[key] = item.get("candle_15m")
            fresh_early.append(item)

    # Fundamental snapshot faqat yangi signal chiqqan coinlar uchun olinadi.
    original_candidates = list(fresh_confirmed) + list(fresh_early)
    fundamental_symbols = [item["symbol"] for item in original_candidates]
    fundamentals = await asyncio.to_thread(fundamental_scanner.analyze_symbols, fundamental_symbols) if fundamental_symbols else {}

    # 3-bosqich: fundamental yangiligi, aktiv turi va tokenomics xavflari.
    quality_excluded = []
    checked_early = []
    checked_confirmed = []
    gold_tokens = []
    for item in original_candidates:
        base_symbol = item["symbol"].removesuffix("USDT")
        snapshot = fundamentals.get(base_symbol, {})
        gate = fundamental_scanner.evaluate_candidate(snapshot)
        if gate.get("eligible_gold"):
            item["quality_note"] = gate["reason"]
            gold_tokens.append(item)
        elif gate["eligible_confirmed"] and item in fresh_confirmed:
            checked_confirmed.append(item)
        elif gate["eligible_early"]:
            item["quality_note"] = gate["reason"]
            checked_early.append(item)
        else:
            quality_excluded.append((item["symbol"], gate["reason"]))
    fresh_confirmed = checked_confirmed
    fresh_early = checked_early

    # Persist early candidates so 4h/1d confirmation is checked after later candle closes.
    if fresh_early:
        try:
            await asyncio.to_thread(signal_tracker.add_candidates, DATABASE_URL, fresh_early)
        except Exception:
            logger.exception("Could not persist early signal candidates")


    if not fresh_early and not fresh_confirmed and not quality_excluded and not gold_tokens:
        logger.info(
            "Binance full-market scan complete: eligible=%s scanned=%s failed=%s early=%s confirmed=%s; no new alerts",
            result.get("eligible"), result.get("scanned"), result.get("failed"),
            len(result.get("early", [])), len(result.get("confirmed", []))
        )
        return

    lines = [
        "🔎 BINANCE SPOT — KENG BOZOR SKANERI",
        f"Tekshirilgan juftliklar: {result.get('scanned', 0)}/{result.get('eligible', 0)}",
        f"Ma'lumot olinmagan juftliklar: {result.get('failed', 0)}",
        f"24 soatlik minimal quote hajm: {result.get('minimum_volume', 0):,.0f} USD",
        "",
    ]
    if fresh_confirmed:
        lines.append("✅ TASDIQLANGAN TEXNIK SIGNAL")
        for item in fresh_confirmed[:12]:
            lines.append(
                f"• {item['symbol']} | {item['price']:,.8g} USD | "
                f"15m/1h/4h/1d: {item['score_15m']:+d}/{item['score_1h']:+d}/"
                f"{item['score_4h']:+d}/{item['score_1d']:+d} | kelishuv: {item['consensus']:+d}"
            )
        if len(fresh_confirmed) > 12:
            lines.append(f"• Yana {len(fresh_confirmed) - 12} ta tasdiqlangan juftlik topildi.")
        lines.append("")
    if fresh_early:
        lines.append("🟡 ERTA SIGNAL — hali yuqori timeframe tasdig'i yo'q")
        for item in fresh_early[:12]:
            lines.append(
                f"• {item['symbol']} | {item['price']:,.8g} USD | "
                f"15m: {item['score_15m']:+d} | 1h: {item['score_1h']:+d}"
                + (f" | fundamental: {item['quality_note']}" if item.get("quality_note") else "")
            )
        if len(fresh_early) > 12:
            lines.append(f"• Yana {len(fresh_early) - 12} ta erta signal topildi.")
        lines.append("")
    if gold_tokens:
        lines.append("🟨 OLTIN BILAN TA'MINLANGAN TOKENLAR — ALOHIDA KUZATUV")
        for item in gold_tokens[:8]:
            lines.append(
                f"• {item['symbol']} | {item['price']:,.8g} USD | "
                f"15m: {item['score_15m']:+d} | 1h: {item['score_1h']:+d} | "
                "oltin tokeni; oddiy kripto signali hisoblanmaydi"
            )
        if len(gold_tokens) > 8:
            lines.append(f"• Yana {len(gold_tokens) - 8} ta oltin tokeni alohida kuzatuvda.")
        lines.append("")

    fundamental_items = []
    seen_fundamental = set()
    for item in fresh_confirmed + fresh_early + gold_tokens:
        symbol = item["symbol"].removesuffix("USDT")
        if symbol not in seen_fundamental:
            seen_fundamental.add(symbol)
            fundamental_items.append((item["symbol"], fundamentals.get(symbol, {})))
    if quality_excluded:
        lines.append("⛔ FUNDAMENTAL FILTRDAN O'TMAGAN — signal bo'limiga kiritilmadi")
        for symbol, reason in quality_excluded[:8]:
            lines.append(f"• {symbol}: {reason}")
        if len(quality_excluded) > 8:
            lines.append(f"• Yana {len(quality_excluded) - 8} ta aktiv filtrdan o'tmadi.")
        lines.append("")
    if fundamental_items:
        lines.append("📚 FUNDAMENTAL TEKSHIRUV (CoinGecko)")
        for symbol, snapshot in fundamental_items[:8]:
            lines.append(fundamental_scanner.format_snapshot(symbol, snapshot))
        if len(fundamental_items) > 8:
            lines.append(f"• Yana {len(fundamental_items) - 8} ta coin bo'yicha fundamental ma'lumot ichki tekshirildi.")
        lines.append("Fundamental ma'lumot — bozor statistikasi; loyiha sifati yoki shariat hukmi bo'yicha yakuniy xulosa emas.")

    lines.extend([
        "Filtr: faqat amaldagi Sharia tekshiruvi qayd etilgan Binance USDT Spot juftliklari; stablecoin va leverage tokenlar chiqarilgan.",
        "1-bosqich: 15m/1h momentum; 2-bosqich: 4 timeframe trend kelishuvi.",
        "3-bosqich: fundamental yangiligi, aktiv turi va tokenomics filtri; eskirgan/noaniq ma'lumot signal bo'limidan chiqariladi.",
        "4-bosqich: keyingi yopilgan shamda qayta kuzatish; signal avtomatik order emas.",
        "Bu avtomatik savdo emas, order/entry/stop ko'rsatmasi emas va foyda kafolati bermaydi.",
        "Shariatga muvofiqlik mustaqil tekshiriladi."
    ])
    message = "\n".join(lines)
    try:
        await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=message)
    except Exception:
        logger.exception("Full-market scanner notification failed")


@owner_only
async def market_scan_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not sharia_filter.reviewed_pairs():
        await update.message.reply_text(
            "Sharia tekshiruvidan o'tgan coinlar ro'yxati bo'sh. /whitelist orqali holatni ko'ring. "
            "Ro'yxat to'ldirilmaguncha bozor skaneri ishlamaydi."
        )
        return
    await update.message.reply_text(
        "⏳ Faqat Sharia tekshiruvidan o'tgan Binance Spot USDT juftliklari skanerlanmoqda. "
        "Hajm filtri va sham ma'lumotlari tekshiriladi; biroz vaqt olishi mumkin."
    )
    await market_scan(context)
    await update.message.reply_text(
        "✅ Skaner bajarildi. Yangi erta yoki tasdiqlangan signal bo'lsa, alohida xabar yuborildi. "
        "Oldin yuborilgan ayni sham signali takrorlanmaydi."
    )


def _check_persisted_early_candidate(candidate):
    """Recheck only currently approved assets using fully closed Binance Spot candles."""
    symbol = candidate["symbol"]
    if not sharia_filter.is_reviewed_pair(symbol):
        return None
    metrics = {
        interval: market_scanner._timeframe_metrics(symbol, interval)
        for interval in ("15m", "1h", "4h", "1d")
    }
    short = metrics["15m"]
    hourly = metrics["1h"]
    four_hour = metrics["4h"]
    daily = metrics["1d"]
    if short["close_ms"] <= candidate["last_15m_close"]:
        return None

    # Persist progress only after all four timeframes were fetched and validated.
    signal_tracker.update_progress(
        DATABASE_URL, symbol, short["close_ms"], four_hour["close_ms"], daily["close_ms"]
    )
    sm = short["metrics"]
    early_still_valid = (
        short["score"] >= 3 and hourly["score"] >= 0
        and sm["close"] > sm["ema20"] and sm["macd_hist"] > 0
    )
    weighted = (
        short["score"] + hourly["score"] * 2
        + four_hour["score"] * 3 + daily["score"] * 4
    )
    technical_confirmed = (
        early_still_valid and four_hour["score"] >= 2
        and daily["score"] >= 1 and weighted >= 15
    )
    if not technical_confirmed:
        return {
            "symbol": symbol, "technical_confirmed": False,
            "score_15m": short["score"], "score_1h": hourly["score"],
            "score_4h": four_hour["score"], "score_1d": daily["score"],
            "consensus": weighted, "price": sm["close"],
        }

    base_symbol = symbol.removesuffix("USDT")
    snapshot = fundamental_scanner.analyze_symbols([symbol]).get(base_symbol, {})
    gate = fundamental_scanner.evaluate_candidate(snapshot)
    return {
        "symbol": symbol, "technical_confirmed": bool(gate.get("eligible_confirmed")),
        "fundamental_reason": gate.get("reason"),
        "score_15m": short["score"], "score_1h": hourly["score"],
        "score_4h": four_hour["score"], "score_1d": daily["score"],
        "consensus": weighted, "price": sm["close"],
        "candle_4h": four_hour["close_ms"], "candle_1d": daily["close_ms"],
    }


async def monitor_early_signals(context: ContextTypes.DEFAULT_TYPE):
    """Promote persisted early candidates only after fresh 4-TF and fundamental confirmation."""
    try:
        pending = await asyncio.to_thread(signal_tracker.list_pending, DATABASE_URL, 30)
        expired = await asyncio.to_thread(signal_tracker.expire_old, DATABASE_URL)
        if expired:
            logger.info("Expired %s early-signal candidates after 72 hours", expired)
    except Exception:
        logger.exception("Could not load persistent early-signal candidates")
        return

    for candidate in pending:
        symbol = candidate["symbol"]
        try:
            checked = await asyncio.to_thread(_check_persisted_early_candidate, candidate)
            if not checked:
                continue
            if not checked.get("technical_confirmed"):
                continue
            message = (
                "✅ TASDIQLANGAN SPOT SIGNAL — kuzatuv tasdig'i\n"
                f"• Juftlik: {symbol}\n"
                f"• Binance Spot narxi: {checked['price']:,.8g} USD\n"
                f"• 15m / 1h / 4h / 1d: "
                f"{checked['score_15m']:+d} / {checked['score_1h']:+d} / "
                f"{checked['score_4h']:+d} / {checked['score_1d']:+d}\n"
                f"• Vaznli kelishuv: {checked['consensus']:+d}\n"
                "• Fundamental filtr: tasdiqdan o'tdi\n"
                "• Tasdiq faqat yangi yopilgan shamlar asosida olindi.\n\n"
                "Bu avtomatik order yoki xarid ko'rsatmasi emas; entry/stop/foyda kafolati yo'q. "
                "Shariatga muvofiqlik mustaqil tekshiriladi."
            )
            # Mark first to prevent duplicate notifications if Telegram delivery is retried.
            await asyncio.to_thread(signal_tracker.mark_confirmed, DATABASE_URL, symbol)
            await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=message)
        except Exception:
            logger.exception("Early-signal follow-up failed for %s", symbol)


async def monitor_market(context: ContextTypes.DEFAULT_TYPE):
    old_states = context.application.bot_data.setdefault("last_status", {})
    old_metrics = context.application.bot_data.setdefault("last_metrics", {})
    for symbol in load_watchlist()[:10]:
        try:
            _, data = await asyncio.to_thread(analyze, symbol, False)
            if data is None:
                continue
            validation = data.get("validation") or {}
            if not validation.get("valid"):
                timeframe_details = {
                    item.get("interval", "unknown"): item.get("details", item.get("status", "unknown"))
                    for item in (data.get("timeframes") or [])
                }
                logger.warning(
                    "Monitoring scenario skipped for %s: market validation failed; "
                    "issues=%s; alignment=%s; valid_count=%s; timeframe_details=%s",
                    symbol,
                    validation.get("issues") or ["validation returned invalid without issue details"],
                    validation.get("alignment", "unknown"),
                    data.get("valid_count", "unknown"),
                    timeframe_details,
                )
                continue
            four_h = data["timeframes"][2]
            state = four_h["status"]
            metrics = four_h.get("metrics")
            old = old_states.get(symbol)
            prev_metrics = old_metrics.get(symbol)
            old_states[symbol] = state
            if metrics:
                old_metrics[symbol] = metrics
            if old is not None and old != state:
                reasons = "; ".join(explain_change(prev_metrics, metrics))
                msg = (
                    f"🔔 {symbol}: 4 soatlik kuzatuv holati o'zgardi: "
                    f"{old} → {state}.\nSabab: {reasons}\n"
                    f"Bu savdo signali emas; /check {symbol}"
                )
                await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=msg)
        except (requests.RequestException, ValueError, KeyError, IndexError, RuntimeError, TypeError):
            logger.exception("Monitor could not analyze %s", symbol)

    for alert in list_alerts():
        try:
            price, _, _ = await asyncio.to_thread(get_spot_price, alert["symbol"])
        except Exception:
            logger.exception("Price alert check failed for %s", alert.get("symbol"))
            continue
        hit = price >= alert["target"] if alert["direction"] == "above" else price <= alert["target"]
        if hit:
            try:
                await context.bot.send_message(
                    chat_id=OWNER_CHAT_ID,
                    text=(
                        f"🔔 {alert['symbol']} narxi ${price:,.6g} ga yetdi "
                        f"(belgilangan: ${alert['target']:,.6g}). Bu savdo signali emas."
                    ),
                )
                delete_alert(alert["id"])
            except Exception:
                logger.exception("Alert #%s delivery failed; kept in database", alert["id"])


def build_daily_market_digest():
    """Faktlarga asoslangan kunlik bozor xulosasi; LLM tavsiyasi yoki signal bermaydi."""
    lines = ["☀️ KUNLIK KRIPTO BOZOR XULOSASI (ta'limiy)"]
    try:
        response = requests.get(
            COINGECKO_BASE + "/simple/price",
            params={"ids": "bitcoin,ethereum", "vs_currencies": "usd", "include_24hr_change": "true"},
            headers=_coingecko_headers(), timeout=15,
        )
        response.raise_for_status()
        prices = response.json()
        if not isinstance(prices, dict):
            raise ValueError("CoinGecko prices response is not an object")
        daily_pairs = [s for s in ("BTCUSDT", "ETHUSDT") if sharia_filter.is_reviewed_pair(s)]
        if not daily_pairs:
            lines.append("• BTC/ETH narxlari chiqarilmadi: amaldagi Sharia tekshiruvi ro'yxatida yo'q.")
        for pair in daily_pairs:
            label = pair.removesuffix("USDT")
            coin_id = COIN_IDS.get(pair)
            item = prices.get(coin_id, {}) if coin_id else {}
            if not isinstance(item, dict):
                lines.append(f"• {label}: ma'lumot formati noto'g'ri")
                continue
            price, change = item.get("usd"), item.get("usd_24h_change")
            if price is not None:
                delta = f" ({change:+.2f}% 24 soat)" if change is not None else ""
                lines.append(f"• {label}: ${price:,.2f}{delta}")
            else:
                lines.append(f"• {label}: ma'lumot mavjud emas")
    except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError):
        logger.exception("Daily digest prices unavailable")
        lines.append("• BTC/ETH narxlari vaqtincha olinmadi.")

    try:
        response = requests.get("https://api.alternative.me/fng/", params={"limit": 2}, timeout=15)
        response.raise_for_status()
        fng_body = response.json()
        if not isinstance(fng_body, dict):
            raise ValueError("Fear & Greed response is not an object")
        rows = fng_body.get("data", [])
        if not isinstance(rows, list):
            raise ValueError("Fear & Greed data is not a list")
        if rows and isinstance(rows[0], dict):
            today = rows[0]
            yesterday = rows[1] if len(rows) > 1 and isinstance(rows[1], dict) else {}
            lines.append(
                f"• Fear & Greed: {today.get('value', 'N/A')} ({today.get('value_classification', 'N/A')}); "
                f"kecha: {yesterday.get('value', 'N/A')}"
            )
        else:
            lines.append("• Fear & Greed: ma'lumot mavjud emas")
    except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError):
        logger.exception("Daily digest Fear & Greed unavailable")
        lines.append("• Fear & Greed indeksi vaqtincha olinmadi.")

    try:
        symbols = get_watchlist()
        ids = [COIN_IDS[s] for s in symbols if s in COIN_IDS]
        if ids:
            response = requests.get(
                COINGECKO_BASE + "/simple/price",
                params={"ids": ",".join(ids), "vs_currencies": "usd", "include_24hr_change": "true"},
                headers=_coingecko_headers(), timeout=15,
            )
            response.raise_for_status()
            prices = response.json()
            movers = []
            for symbol in symbols:
                item = prices.get(COIN_IDS.get(symbol, ""), {}) if isinstance(prices, dict) else {}
                change = item.get("usd_24h_change") if isinstance(item, dict) else None
                if isinstance(change, (int, float)):
                    movers.append((symbol, change))
            gainers = sorted([m for m in movers if m[1] > 0], key=lambda x: -x[1])[:2]
            losers = sorted([m for m in movers if m[1] < 0], key=lambda x: x[1])[:2]
            lines.append("")
            lines.append("📈 Kuzatuv ro'yxati (24 soat):")
            for s, c in gainers:
                lines.append(f"• ▲ {s}: {c:+.2f}%")
            for s, c in losers:
                lines.append(f"• ▼ {s}: {c:+.2f}%")
            if not gainers and not losers:
                lines.append("• Kuzatuv ro'yxatida aniq o'zgarish yo'q")
    except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError, RuntimeError):
        logger.exception("Daily digest watchlist movers unavailable")
        lines.append("")
        lines.append("• Kuzatuv ro'yxati o'zgarishi vaqtincha olinmadi.")

    lines.append("")
    lines.append("Bu raqamlar umumiy bozor konteksti; al/sot tavsiyasi yoki shariat tasdig'i emas.")
    return "\n".join(lines)


async def daily_report(context: ContextTypes.DEFAULT_TYPE):
    try:
        digest = await asyncio.to_thread(build_daily_market_digest)
        await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=digest)
    except Exception:
        logger.exception("Daily market digest delivery failed")

    symbols = get_watchlist()
    if not symbols:
        logger.info("Daily technical report skipped: watchlist is empty")
        return

    try:
        await context.bot.send_message(
            chat_id=OWNER_CHAT_ID,
            text="📊 Kuzatuv ro'yxatidagi aktivlar bo'yicha texnik xulosalar quyida. Bu hisobot savdo tavsiyasi emas.",
        )
        for symbol in symbols[:10]:
            try:
                report, _ = await asyncio.to_thread(analyze, symbol, False)
                await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=report)
            except (requests.RequestException, ValueError, KeyError, IndexError):
                logger.exception("Daily report failed for %s", symbol)
    except Exception:
        logger.exception("Daily technical report delivery failed")

class HealthHandler(BaseHTTPRequestHandler):
    def _send_health_response(self):
        body = b"AI Sharia Crypto Analyst is running"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        return body

    def do_GET(self):
        body = self._send_health_response()
        self.wfile.write(body)

    def do_HEAD(self):
        self._send_health_response()

    def log_message(self, format, *args): return

@owner_only
async def backtest_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    import backtest
    args = context.args or []
    symbol = (args[0] if len(args) > 0 else "BTCUSDT").upper()
    bar = args[1] if len(args) > 1 else "4H"
    try:
        days = int(args[2]) if len(args) > 2 else 30
    except ValueError:
        await update.message.reply_text("Format: /backtest BTCUSDT 4H 30")
        return
    if not SYMBOL_RE.match(symbol) or bar not in backtest.BAR_MS or not 1 <= days <= 365:
        await update.message.reply_text(
            "Format: /backtest SYMBOL BAR DAYS\nBAR: 15m, 1H, 4H, 1D | DAYS: 1–365\nMasalan: /backtest BTCUSDT 4H 30"
        )
        return
    if not sharia_filter.is_reviewed_pair(symbol):
        await update.message.reply_text(f"{symbol}: amaldagi Sharia tekshiruvi ro'yxatida yo'q. Backtest bajarilmadi.")
        return
    await update.message.reply_text("⏳ Tarixiy backtest hisoblanmoqda...")
    try:
        rows = await asyncio.to_thread(backtest.get_candles, symbol, bar, days)
        result = await asyncio.to_thread(backtest.run_backtest, rows)
    except Exception as exc:
        logger.exception("Backtest failed")
        await update.message.reply_text(f"❌ Backtest bajarilmadi: {exc}")
        return
    acc = result["directional_accuracy_pct"]
    acc_text = "mavjud emas (signal yo'q)" if acc is None else f"{acc:.2f}% ({result['correct']}/{result['evaluated']})"
    def pct(v, fmt="+.3f"):
        return "yo'q" if v is None else f"{v:{fmt}}%"
    await update.message.reply_text(
        f"📊 Ta'limiy backtest: {symbol} | {bar} | oxirgi {days} kun\n"
        f"• Yopilgan shamlar: {result['candles']}\n"
        f"• Baholangan signallar: {result['evaluated']}\n"
        f"• Bullish: {result['bullish']} | Bearish: {result['bearish']} | Neytral (o'tkazib yuborilgan): {result['neutral']}\n"
        f"• Yo'nalish aniqligi: {acc_text}\n"
        f"• Bullish signal, keyingi sham o'rtacha o'zgarishi: {pct(result['bull_avg_gross_pct'])} (komissiyasiz), "
        f"{pct(result['bull_avg_net_pct'])} (0.2% komissiyadan keyin)\n"
        f"• Barcha shamlar o'rtacha o'zgarishi (taqqoslash uchun): {pct(result['all_avg_pct'])}\n\n"
        "Eslatma: bu o'tmish ma'lumoti, kelajakni bashorat qilmaydi. Bullish o'rtacha sof natijada 0.2% komissiya hisoblangan; slippage, spread, ijro va pozitsiya riski hisobga olinmagan. Moliyaviy maslahat emas."
    )


DAILY_JOB_NAME = "daily-report"

def schedule_daily_report(job_queue, hhmm):
    hour, minute = map(int, hhmm.split(":"))
    for job in job_queue.get_jobs_by_name(DAILY_JOB_NAME):
        job.schedule_removal()
    job_queue.run_daily(daily_report, time=time(hour, minute, tzinfo=TASHKENT), name=DAILY_JOB_NAME)

async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    logger.error("Unhandled bot error", exc_info=context.error)

def main():
    init_db()
    token = os.getenv("BOT_TOKEN")
    if not token: raise RuntimeError("BOT_TOKEN environment variable is required")
    app = Application.builder().token(token).build()
    app.add_error_handler(error_handler)
    for command, handler in [
        ("start", start), ("help", help_command), ("list", list_command), ("check", check_command),
        ("scan", scan_command), ("marketscan", market_scan_command), ("learn", learn_command),
        ("add", add_command), ("remove", remove_command), ("alert", alert_command),
        ("alerts", alerts_command), ("cancel", cancel_command), ("time", time_command),
        ("data", data_command), ("journal", journal_command), ("backtest", backtest_command), ("compare", compare_command), ("whitelist", whitelist_command),
    ]: app.add_handler(CommandHandler(command, handler))
    app.add_handler(MessageHandler(filters.Regex("^📌 Tavsiya$"), tavsiya_button))
    app.add_handler(MessageHandler(filters.Regex("^📊 Tahlil$"), tahlil_button))
    app.add_handler(MessageHandler(filters.Regex("^📋 Ro‘yxat$"), ro_yxat_button))
    if app.job_queue:
        app.job_queue.run_repeating(monitor_market, interval=600, first=60, name="market-monitor")
        _now = datetime.now(timezone.utc)
        _next = _now.replace(second=0, microsecond=0, minute=(_now.minute // 15) * 15) + timedelta(minutes=1)
        if _next <= _now:
            _next += timedelta(minutes=15)
        app.job_queue.run_repeating(market_scan, interval=900, first=max(5, (_next - _now).total_seconds()), name="market-scan")
        app.job_queue.run_repeating(monitor_early_signals, interval=600, first=120, name="early-signal-follow-up")
        schedule_daily_report(app.job_queue, get_setting("daily_report_time", "08:00"))
    else: logger.error("JobQueue unavailable; scheduled reports disabled")
    port = int(os.getenv("PORT", "10000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    logger.info("AI Sharia Crypto Analyst bot is starting in polling mode")
    app.run_polling(drop_pending_updates=True)

if __name__ == "__main__": main()