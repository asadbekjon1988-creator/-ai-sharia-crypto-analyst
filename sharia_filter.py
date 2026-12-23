"""Strict allow-list gate for assets with a documented, current Sharia review.

This module records an external review; it does not issue a Sharia ruling.
An asset is enabled only when all required review metadata is present and valid.
"""
from datetime import date
from pathlib import Path
import json
import logging
import re

logger = logging.getLogger(__name__)
WHITELIST_FILE = Path(__file__).with_name("sharia_whitelist.json")
SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,18}$")


def load_reviewed_assets(today=None):
    """Return {BASE: metadata} for explicitly approved, non-expired review records."""
    today = today or date.today()
    try:
        raw = json.loads(WHITELIST_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        logger.exception("Sharia whitelist could not be read; failing closed")
        return {}
    if not isinstance(raw, dict) or not isinstance(raw.get("assets"), list):
        logger.error("Sharia whitelist schema invalid; failing closed")
        return {}

    approved = {}
    for item in raw["assets"]:
        if not isinstance(item, dict) or item.get("reviewed") is not True:
            continue
        if str(item.get("status", "")).strip().lower() != "approved":
            continue
        symbol = str(item.get("symbol", "")).strip().upper()
        reviewer = str(item.get("reviewer", "")).strip()
        source = str(item.get("source", "")).strip()
        review_date = str(item.get("review_date", "")).strip()
        valid_until = str(item.get("valid_until", "")).strip()
        if not SYMBOL_RE.fullmatch(symbol) or not reviewer or not source:
            continue
        try:
            reviewed_on = date.fromisoformat(review_date)
            expires_on = date.fromisoformat(valid_until)
        except ValueError:
            continue
        if reviewed_on > today or expires_on < today or expires_on < reviewed_on:
            continue
        approved[symbol] = {
            "symbol": symbol,
            "reviewer": reviewer,
            "source": source,
            "review_date": review_date,
            "valid_until": valid_until,
            "notes": str(item.get("notes", "")).strip(),
        }
    return approved


def reviewed_symbols():
    return set(load_reviewed_assets())


def reviewed_pairs():
    return {symbol + "USDT" for symbol in reviewed_symbols()}


def is_reviewed_pair(pair):
    value = str(pair or "").strip().upper()
    if not value.endswith("USDT") or len(value) <= 4:
        return False
    # Spot juftligi formati to'g'ri bo'lsa, bot tahlil qiladi; Sharia tekshiruvini egasi o'zi bajaradi.
    return bool(SYMBOL_RE.fullmatch(value[:-4]))


def filter_pairs(pairs):
    return sorted({str(pair).upper() for pair in pairs if is_reviewed_pair(pair)})
