"""Savdo rejimlari va himoya qoidalari.

Bu fayl hali app.py ga ulanmagan. Hozircha faqat PAPER rejimi va
imzolash funksiyasi bor. Haqiqiy buyurtma yuborilmaydi.
"""
import base64
import hashlib
import hmac
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)

MODES = ("paper", "demo", "live")
LIVE_CONFIRM_PHRASE = "I-ACCEPT-LIVE-TRADING"
WHITELIST_FILE = Path(__file__).with_name("sharia_whitelist.json")
MAX_ORDER_USD = float(os.getenv("MAX_ORDER_USD", "20"))
DAILY_LOSS_LIMIT_USD = float(os.getenv("DAILY_LOSS_LIMIT_USD", "20"))


def get_mode():
    """TRADING_MODE ni o'qiydi. Live rejim uchun ikki alohida tasdiq kerak."""
    mode = os.getenv("TRADING_MODE", "paper").strip().lower()
    if mode not in MODES:
        raise RuntimeError("TRADING_MODE paper, demo yoki live bo'lishi kerak")
    if mode == "live":
        if os.getenv("TRADING_ENABLED", "").lower() != "true":
            raise RuntimeError("Live savdo uchun TRADING_ENABLED=true kerak")
        if os.getenv("LIVE_CONFIRM") != LIVE_CONFIRM_PHRASE:
            raise RuntimeError("Live savdo tasdiqlash so'zi noto'g'ri")
    return mode


def reviewed_symbols():
    """Insoniy ko'rib chiqilgan (reviewed=true) juftliklar to'plami."""
    try:
        data = json.loads(WHITELIST_FILE.read_text(encoding="utf-8"))
        assets = data.get("assets", []) if isinstance(data, dict) else []
    except (OSError, json.JSONDecodeError):
        return set()
    return {
        a["symbol"].upper()
        for a in assets
        if isinstance(a, dict) and a.get("reviewed") is True and isinstance(a.get("symbol"), str)
    }


def check_order(symbol, usd_amount, daily_loss_usd=0.0):
    """Buyurtma o'tishi mumkinmi, sabab bilan qaytaradi."""
    if symbol.upper() not in reviewed_symbols():
        return False, "Juftlik shariat whitelist'da tasdiqlanmagan"
    if not 0 < usd_amount <= MAX_ORDER_USD:
        return False, f"Buyurtma summasi 0 dan {MAX_ORDER_USD} USD gacha bo'lishi kerak"
    if daily_loss_usd >= DAILY_LOSS_LIMIT_USD:
        return False, "Kunlik zarar limiti tugagan"
    return True, "ok"


def paper_order(symbol, side, usd_amount, price):
    """Haqiqiy buyurtma yubormaydi, faqat yozuv qaytaradi va jurnalga yozadi."""
    accepted, reason = check_order(symbol, usd_amount)
    record = {
        "mode": "paper",
        "symbol": symbol.upper(),
        "side": side,
        "usd": usd_amount,
        "price": price,
        "time": datetime.now(timezone.utc).isoformat(),
        "accepted": accepted,
        "reason": reason,
    }
    logger.info("PAPER ORDER: %s", json.dumps(record, ensure_ascii=False))
    return record


def okx_sign(secret, timestamp, method, path, body=""):
    """OKX HMAC-SHA256 imzosi (base64). Hali haqiqiy OKX test vektori bilan tekshirilmagan."""
    message = f"{timestamp}{method.upper()}{path}{body}".encode("utf-8")
    digest = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


def okx_headers(method, path, body="", demo=False):
    """Imzolangan so'rov sarlavhalari. demo=True bo'lsa simulyatsiya sarlavhasi qo'shiladi."""
    key = os.getenv("OKX_API_KEY")
    secret = os.getenv("OKX_API_SECRET")
    passphrase = os.getenv("OKX_API_PASSPHRASE")
    if not (key and secret and passphrase):
        raise RuntimeError("OKX API kalitlari Render environment'da topilmadi")
    now = datetime.now(timezone.utc)
    timestamp = now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"
    headers = {
        "OK-ACCESS-KEY": key,
        "OK-ACCESS-SIGN": okx_sign(secret, timestamp, method, path, body),
        "OK-ACCESS-TIMESTAMP": timestamp,
        "OK-ACCESS-PASSPHRASE": passphrase,
        "Content-Type": "application/json",
    }
    if demo:
        headers["x-simulated-trading"] = "1"
    return headers
