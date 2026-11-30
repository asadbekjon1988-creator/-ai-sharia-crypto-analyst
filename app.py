from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import logging
import os
import re
import threading
from pathlib import Path

import requests
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)

BINANCE_BASE = "https://api.binance.com"
WHITELIST_FILE = Path(__file__).with_name("sharia_whitelist.json")
SYMBOL_RE = re.compile(r"^[A-Z0-9]{5,20}$")


def load_allowlist():
    try:
        data = json.loads(WHITELIST_FILE.read_text(encoding="utf-8"))
        assets = data.get("assets", [])
        return {
            item["symbol"].upper(): item
            for item in assets
            if item.get("reviewed") is True
            and item.get("reviewer")
            and item.get("review_date")
            and item.get("source")
            and isinstance(item.get("symbol"), str)
            and SYMBOL_RE.fullmatch(item["symbol"].upper())
        }
    except (OSError, json.JSONDecodeError, TypeError, KeyError) as exc:
        logger.error("Could not load allowlist: %s", exc)
        return {}


def get_klines(symbol, interval, limit=120):
    response = requests.get(
        f"{BINANCE_BASE}/api/v3/klines",
        params={"symbol": symbol, "interval": interval, "limit": limit},
        timeout=15,
    )
    response.raise_for_status()
    return response.json()


def ema(values, period):
    if len(values) < period:
        return None
    alpha = 2 / (period + 1)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result
    return result


def rsi(values, period=14):
    if len(values) <= period:
        return None
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(change, 0) for change in changes]
    losses = [max(-change, 0) for change in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    return 100 - (100 / (1 + avg_gain / avg_loss))


def fmt(value):
    if value is None:
        return "N/A"
    return f"{value:,.6g}"


def analyze_timeframe(symbol, interval, label):
    rows = get_klines(symbol, interval)
    closes = [float(row[4]) for row in rows]
    highs = [float(row[2]) for row in rows]
    lows = [float(row[3]) for row in rows]
    volumes = [float(row[5]) for row in rows]
    last = closes[-1]
    e20 = ema(closes, 20)
    e50 = ema(closes, 50)
    r = rsi(closes)
    support = min(lows[-20:])
    resistance = max(highs[-20:])
    avg_volume = sum(volumes[-21:-1]) / max(len(volumes[-21:-1]), 1)
    volume_ratio = volumes[-1] / avg_volume if avg_volume else 0

    if e20 is not None and e50 is not None:
        if last > e20 > e50:
            trend = "Ko'tarilish (narx > EMA20 > EMA50)"
        elif last < e20 < e50:
            trend = "Pasayish (narx < EMA20 < EMA50)"
        else:
            trend = "Aralash / yonlama"
    else:
        trend = "Ma'lumot yetarli emas"

    return (
        f"{label} ({interval}):\n"
        f"• Oxirgi yopilish: {fmt(last)}\n"
        f"• Trend: {trend}\n"
        f"• EMA20: {fmt(e20)} | EMA50: {fmt(e50)}\n"
        f"• RSI14: {fmt(r)}\n"
        f"• Taxminiy support (20 sham): {fmt(support)}\n"
        f"• Taxminiy resistance (20 sham): {fmt(resistance)}\n"
        f"• Hajm / 20 sham o'rtachasi: {volume_ratio:.2f}x"
    )


def analyze(symbol):
    symbol = symbol.upper()
    allowed = load_allowlist()
    if symbol not in allowed:
        return (
            f"{symbol} tahlil qilinmadi: u shariat bo'yicha inson tomonidan "
            "tekshirilgan allowlist ro'yxatida yo'q. Avval manba va tekshiruv "
            "ma'lumotlarini inson kiritishi kerak."
        )
    short = analyze_timeframe(symbol, "4h", "Qisqa muddat")
    medium = analyze_timeframe(symbol, "1d", "O'rta muddat")
    record = allowed[symbol]
    return (
        f"📊 {symbol} — spot bozor texnik ko'rinishi\n\n"
        f"{short}\n\n{medium}\n\n"
        f"Shariat tekshiruvi qaydi: {record['review_date']} | "
        f"Tekshirgan: {record['reviewer']} | Manba: {record['source']}\n\n"
        "Eslatma: bu bot shariat hukmi bermaydi; qayd faqat inson kiritgan "
        "tekshiruv ma'lumotidir. Indikatorlar taxminiy, moliyaviy maslahat emas."
    )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Assalomu alaykum! AI Sharia Crypto Analyst botiga xush kelibsiz.\n"
        "Bot faqat inson tomonidan tekshirilib allowlistga kiritilgan juftliklarni "
        "tahlil qiladi. Buyruqlar: /help"
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "/list — ruxsat ro'yxatidagi juftliklar\n"
        "/check BTCUSDT — bitta juftlik tahlili\n"
        "/scan — ro'yxatdagi barcha juftliklar\n"
        "/help — yordam"
    )


async def list_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    allowed = load_allowlist()
    if not allowed:
        await update.message.reply_text(
            "Allowlist hozircha bo'sh. sharia_whitelist.json fayliga "
            "inson tekshirgan aktivlar kiritilmagan."
        )
        return
    await update.message.reply_text("Allowlist: " + ", ".join(sorted(allowed)))


async def check_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Foydalanish: /check BTCUSDT")
        return
    symbol = context.args[0].upper()
    if not SYMBOL_RE.fullmatch(symbol):
        await update.message.reply_text("Juftlik belgisi noto'g'ri.")
        return
    await update.message.reply_text("Bozor ma'lumotlari olinmoqda...")
    try:
        report = analyze(symbol)
        await update.message.reply_text(report)
    except requests.RequestException as exc:
        logger.warning("Market API error: %s", exc)
        await update.message.reply_text(
            "Bozor ma'lumotlarini olishda xatolik. Keyinroq urinib ko'ring."
        )
    except (ValueError, KeyError, IndexError) as exc:
        logger.exception("Analysis error: %s", exc)
        await update.message.reply_text(
            "Tahlilni hisoblashda xatolik yuz berdi."
        )


async def scan_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    symbols = sorted(load_allowlist())
    if not symbols:
        await update.message.reply_text("Allowlist bo'sh. Hozircha skan qilinadigan aktiv yo'q.")
        return
    await update.message.reply_text(f"{len(symbols)} ta juftlik tekshirilmoqda...")
    for symbol in symbols[:5]:
        try:
            await update.message.reply_text(analyze(symbol))
        except requests.RequestException:
            await update.message.reply_text(f"{symbol}: bozor ma'lumotlari vaqtincha olinmadi.")
        except (ValueError, KeyError, IndexError):
            logger.exception("Scan failed for %s", symbol)
            await update.message.reply_text(f"{symbol}: tahlil xatosi.")


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"AI Sharia Crypto Analyst is running")

    def log_message(self, format, *args):
        return


def main():
    token = os.getenv("BOT_TOKEN")
    if not token:
        raise RuntimeError("BOT_TOKEN environment variable is required")

    app = Application.builder().token(token).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("list", list_command))
    app.add_handler(CommandHandler("check", check_command))
    app.add_handler(CommandHandler("scan", scan_command))

    port = int(os.getenv("PORT", "10000"))
    health_server = HTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=health_server.serve_forever, daemon=True).start()

    logger.info("AI Sharia Crypto Analyst bot is starting in polling mode")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
