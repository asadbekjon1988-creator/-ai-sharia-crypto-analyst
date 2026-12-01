from datetime import datetime, time, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo
from time import monotonic
import asyncio
import json, logging, os, re, threading
import requests
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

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

_cache = {}
_cache_lock = threading.Lock()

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

def owner_only(handler):
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        chat = update.effective_chat
        if not chat or chat.id != OWNER_CHAT_ID:
            logger.warning("Rejected command from unknown chat %s", chat.id if chat else None)
            return
        return await handler(update, context)
    return wrapper

def load_allowlist():
    """Foydalanuvchi kiritgan ta'limiy kuzatuv juftliklarini yuklaydi.
    Bu ro'yxat shariatga muvofiqlik tasdig'i hisoblanmaydi.
    """
    try:
        data = json.loads(WATCHLIST_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return {}
        symbols = data.get("symbols", [])
        if not isinstance(symbols, list):
            return {}
        valid = set()
        for item in symbols:
            if isinstance(item, str):
                symbol = item.upper()
                if SYMBOL_RE.fullmatch(symbol):
                    valid.add(symbol)
        return {symbol: {"symbol": symbol} for symbol in valid}
    except (OSError, json.JSONDecodeError, TypeError) as exc:
        logger.error("Watchlist load failed: %s", exc)
        return {}

def load_watchlist():
    """Kuzatuv ro'yxatidagi aktiv belgilarini ro'yxat ko'rinishida qaytaradi."""
    return sorted(load_allowlist())

def save_watchlist(symbols):
    WATCHLIST_FILE.write_text(
        json.dumps({"symbols": sorted(set(symbols))}, indent=2), encoding="utf-8"
    )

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

def analyze_timeframe(symbol, interval, label):
    rows = get_klines(symbol, interval)
    closes = [float(row[4]) for row in rows]
    highs, lows = [float(row[2]) for row in rows], [float(row[3]) for row in rows]
    last = closes[-1]
    e20, e50, r = ema(closes, 20), ema(closes, 50), rsi(closes)
    ml, ms, mh = macd(closes)
    recent_low, recent_high = min(lows[-20:]), max(highs[-20:])
    if e20 is not None and e50 is not None and last > e20 > e50: trend = 'Ko‘tarilish yo‘nalishi'
    elif e20 is not None and e50 is not None and last < e20 < e50: trend = 'Pasayish yo‘nalishi'
    else: trend = 'Aralash / yonlama'
    if r is None: status = 'Noaniq'
    elif last > e20 and mh is not None and mh > 0 and 45 <= r <= 68: status = 'Ijobiy indikatorlar kuzatilmoqda'
    elif (e50 is not None and last < e50) or r >= 75 or r <= 25: status = 'Ehtiyotkor kuzatish'
    else: status = 'Kuzatish'
    candle_start = datetime.fromtimestamp(
        rows[-1][0] / 1000, tz=timezone.utc
    ).astimezone(TASHKENT)
    candle_close = datetime.fromtimestamp(
        (rows[-1][0] + (4 * 60 * 60 * 1000 if interval == '4h' else 4 * 24 * 60 * 60 * 1000)) / 1000,
        tz=timezone.utc
    ).astimezone(TASHKENT)
    candle_start_label = candle_start.strftime('%Y-%m-%d %H:%M')
    candle_close_label = candle_close.strftime('%Y-%m-%d %H:%M')
    details = (
        f'{label} ({interval}):\n'
        f'• Oxirgi yopilgan sham boshlangan vaqt (Toshkent): {candle_start_label}\n'
        f'• Sham yopilgan vaqt (Toshkent): {candle_close_label}\n'
        f'• Sham yopilish narxi (USD): {fmt(last)}\n'
        f'• Trend: {trend}\n'
        f'• EMA20: {fmt(e20)} | EMA50: {fmt(e50)}\n'
        f'• RSI14: {fmt(r)}\n'
        f'• MACD: {fmt(ml)} | Signal: {fmt(ms)} | Histogram: {fmt(mh)}\n'
        f'• Oxirgi 20 shamdagi High/Low oralig‘i (USD): {fmt(recent_low)} – {fmt(recent_high)}\n'
        '• Hajm: CoinGecko OHLC endpointida berilmaydi; hajm tahlili hisoblanmadi.\n'
        f'• Holat: {status}'
    )
    return {'status': status, 'details': details}
def analyze(symbol):
    symbol = symbol.upper()
    allowed = load_allowlist()
    if symbol not in allowed:
        return (f'{symbol} ta’limiy kuzatuv ro‘yxatida yo‘q. Bu ro‘yxat shariatga muvofiqlikni tasdiqlamaydi.'), None
    spot, updated, age = get_spot_price(symbol)
    if age > 15 * 60: raise ValueError(f'CoinGecko joriy narx ma’lumoti eskirgan: {age // 60} daqiqa')
    updated_text = datetime.fromtimestamp(updated, tz=timezone.utc).astimezone(TASHKENT).strftime('%Y-%m-%d %H:%M:%S')
    age_text = f'{age // 60} daqiqa {age % 60} soniya'
    short = analyze_timeframe(symbol, '4h', 'Qisqa muddat')
    medium = analyze_timeframe(symbol, '4d', 'O‘rta muddat (4 kunlik shamlar)')
    report = (
        f'📊 {symbol} — spot bozorining ta’limiy kuzatuvi\n\n'
        f'💵 CoinGecko joriy narxi: ${fmt(spot)}\n'
        f'🕒 Manba yangilangan vaqt (Toshkent): {updated_text}\n'
        f'⌛ Ma’lumot yoshi: {age_text}\n\n'
        f'{short["details"]}\n\n{medium["details"]}\n\n'
        'Ro‘yxat: foydalanuvchi kiritgan ta’limiy kuzatuv juftligi; shariatga muvofiqlik mustaqil tasdiqlanmagan.\n\n'
        'Indikatorlar va tarixiy zonalar xato bo‘lishi mumkin. Bu moliyaviy maslahat, fatvo yoki shaxsiy savdo ko‘rsatmasi emas.'
    )
    return report, {'short': short, 'medium': medium}
@owner_only
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("Assalomu alaykum! AI Sharia Crypto Analyst. Bot spot bozorini ta'limiy tahlil qiladi, savdo bajarmaydi. /help")

@owner_only
async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "/list — ta'limiy kuzatuv ro'yxati\n/check BTCUSDT — indikatorlarni ko'rish\n"
        "/scan — kuzatuv ro'yxatini tahlil qilish\n/learn — indikator va risk qo'llanmasi\n"
        "/add ETHUSDT — juftlik qo'shish\n/remove DOGEUSDT — juftlikni olib tashlash\n"
        "/alert BTCUSDT 60000 — narx ogohlantirishi\n/help — yordam"
    )

@owner_only
async def add_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Foydalanish: /add ETHUSDT")
        return
    symbol = context.args[0].upper()
    if symbol not in COIN_IDS:
        await update.message.reply_text("Qo'llab-quvvatlanadigan juftliklar: " + ", ".join(COIN_IDS))
        return
    items = load_watchlist()
    if symbol in items:
        await update.message.reply_text(f"{symbol} allaqachon ro'yxatda.")
        return
    save_watchlist(items + [symbol])
    await update.message.reply_text(f"{symbol} ro'yxatga qo'shildi.")

@owner_only
async def remove_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Foydalanish: /remove DOGEUSDT")
        return
    symbol = context.args[0].upper()
    items = load_watchlist()
    if symbol not in items:
        await update.message.reply_text(f"{symbol} ro'yxatda yo'q.")
        return
    save_watchlist([item for item in items if item != symbol])
    await update.message.reply_text(f"{symbol} ro'yxatdan olib tashlandi.")

@owner_only
async def alert_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if len(context.args) != 2:
        await update.message.reply_text("Foydalanish: /alert BTCUSDT 60000")
        return
    symbol = context.args[0].upper()
    if symbol not in COIN_IDS:
        await update.message.reply_text("Bu juftlik qo'llab-quvvatlanmaydi.")
        return
    try:
        target = float(context.args[1].replace(",", ""))
    except ValueError:
        await update.message.reply_text("Narx noto'g'ri. Masalan: /alert BTCUSDT 60000")
        return
    if not (target > 0 and target < float("inf")):
        await update.message.reply_text("Narx musbat va haqiqiy son bo'lishi kerak.")
        return
    try:
        price, _, _ = await asyncio.to_thread(get_spot_price, symbol)
    except (requests.RequestException, ValueError, RuntimeError):
        await update.message.reply_text("Joriy narx olinmadi, ogohlantirish saqlanmadi.")
        return
    direction = "above" if target > price else "below"
    alerts = context.application.bot_data.setdefault("alerts", [])
    alerts.append({"symbol": symbol, "target": target, "direction": direction})
    side = "yuqoriga" if direction == "above" else "pastga"
    await update.message.reply_text(
        f"Saqlandi: {symbol} ${target:,.6g} dan {side} o'tganda xabar beraman. "
        "Bu savdo ko'rsatmasi emas."
    )

@owner_only
async def list_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    items = sorted(load_allowlist())
    await update.message.reply_text("Kuzatuv ro'yxati bo'sh." if not items else "Ta'limiy kuzatuv juftliklari (shariat tasdig'i emas): " + ", ".join(items))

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
    except (ValueError, KeyError, IndexError):
        logger.exception("Analysis failed for %s", symbol)
        await update.message.reply_text("Tahlilni hisoblashda xatolik yuz berdi.")

@owner_only
async def scan_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    symbols = sorted(load_allowlist())
    if not symbols:
        await update.message.reply_text("Allowlist bo'sh. Tekshirilgan aktiv yo'q."); return
    await update.message.reply_text(f"{len(symbols)} ta juftlik tekshirilmoqda...")
    for symbol in symbols[:10]:
        try:
            report, _ = await asyncio.to_thread(analyze, symbol)
            await update.message.reply_text(report)
        except (requests.RequestException, ValueError, KeyError, IndexError):
            logger.exception("Scan analysis failed for %s", symbol)
            await update.message.reply_text(f"{symbol}: ma'lumot olinmadi yoki tahlil xatosi.")

@owner_only
async def learn_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📘 Qisqa qo'llanma\n• RSI — narx harakati tezligini o'lchaydi; yakka holda qaror bermaydi.\n"
        "• MACD — EMA farqlari orqali momentumni ko'rsatadi.\n• EMA20/EMA50 — trendni silliqlab ko'rsatadi.\n"
        "• Support/resistance — oldingi narxlardan hisoblangan taxminiy zonalar.\n"
        "• Limit order — belgilangan narx yoki qulayroq narxda bajarilishini so'raydi, ammo bajarilishi kafolatlanmaydi.\n"
        "• Risk — narx o'zgarishi, likvidlik va ma'lumot xatolari ehtimoli.\n"
        "Bot shaxsiy kirish narxi, stop-loss, take-profit yoki savdo miqdorini tavsiya qilmaydi."
    )

async def monitor_market(context: ContextTypes.DEFAULT_TYPE):
    old_states = context.application.bot_data.setdefault("last_status", {})
    for symbol in load_watchlist()[:10]:
        try:
            _, data = await asyncio.to_thread(analyze, symbol)
            state = data["short"]["status"]
            old = old_states.get(symbol)
            old_states[symbol] = state
            if old is not None and old != state:
                msg = (
                    f"🔔 {symbol}: 4 soatlik kuzatuv holati o'zgardi: "
                    f"{old} → {state}. Bu savdo signali emas; /check {symbol}"
                )
                await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=msg)
        except (requests.RequestException, ValueError, KeyError, IndexError):
            logger.exception("Monitor could not analyze %s", symbol)

    alerts = context.application.bot_data.get("alerts", [])
    remaining = []
    for alert in alerts:
        try:
            price, _, _ = await asyncio.to_thread(get_spot_price, alert["symbol"])
        except Exception:
            logger.exception("Price alert check failed for %s", alert.get("symbol"))
            remaining.append(alert)
            continue
        hit = (
            price >= alert["target"]
            if alert["direction"] == "above"
            else price <= alert["target"]
        )
        if hit:
            await context.bot.send_message(
                chat_id=OWNER_CHAT_ID,
                text=(
                    f"🔔 {alert['symbol']} narxi ${price:,.6g} ga yetdi "
                    f"(belgilangan: ${alert['target']:,.6g}). Bu savdo signali emas."
                ),
            )
        else:
            remaining.append(alert)
    context.application.bot_data["alerts"] = remaining

async def daily_report(context: ContextTypes.DEFAULT_TYPE):
    symbols = sorted(load_allowlist())
    if not symbols:
        return
    try:
        await context.bot.send_message(
            chat_id=OWNER_CHAT_ID,
            text="☀️ Kunlik bozor kuzatuvi. Bu hisobot savdo tavsiyasi emas.",
        )
        for symbol in symbols[:10]:
            try:
                report, _ = await asyncio.to_thread(analyze, symbol)
                await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=report)
            except (requests.RequestException, ValueError, KeyError, IndexError):
                logger.exception("Daily report failed for %s", symbol)
    except Exception:
        logger.warning("Daily report delivery failed")

class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers(); self.wfile.write(b"AI Sharia Crypto Analyst is running")
    def log_message(self, format, *args): return

def main():
    token = os.getenv("BOT_TOKEN")
    if not token: raise RuntimeError("BOT_TOKEN environment variable is required")
    app = Application.builder().token(token).build()
    for command, handler in [
        ("start", start), ("help", help_command), ("list", list_command), ("check", check_command),
        ("scan", scan_command), ("learn", learn_command),
        ("add", add_command), ("remove", remove_command), ("alert", alert_command),
    ]: app.add_handler(CommandHandler(command, handler))
    if app.job_queue:
        app.job_queue.run_repeating(monitor_market, interval=600, first=60, name="market-monitor")
        app.job_queue.run_daily(daily_report, time=time(8, 0, tzinfo=TASHKENT), name="daily-report")
    else: logger.error("JobQueue unavailable; scheduled reports disabled")
    port = int(os.getenv("PORT", "10000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    logger.info("AI Sharia Crypto Analyst bot is starting in polling mode")
    app.run_polling(drop_pending_updates=True)

if __name__ == "__main__": main()
