"""Persistent follow-up tracking for early Binance Spot signals."""
from datetime import datetime, timezone, timedelta
import psycopg


def init_db(database_url):
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS early_signal_watch (
                symbol TEXT PRIMARY KEY,
                first_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
                last_15m_close BIGINT NOT NULL,
                last_4h_close BIGINT,
                last_1d_close BIGINT,
                status TEXT NOT NULL DEFAULT 'watching',
                last_checked TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)


def add_candidates(database_url, items):
    if not items:
        return 0
    saved = 0
    with psycopg.connect(database_url, autocommit=True) as conn:
        for item in items[:30]:
            symbol = str(item.get("symbol", "")).upper()
            candle = item.get("candle_15m")
            if not symbol.endswith("USDT") or not isinstance(candle, int):
                continue
            conn.execute("""
                INSERT INTO early_signal_watch
                    (symbol, last_15m_close, status, last_checked)
                VALUES (%s, %s, 'watching', now())
                ON CONFLICT (symbol) DO UPDATE SET
                    last_15m_close = GREATEST(early_signal_watch.last_15m_close, EXCLUDED.last_15m_close),
                    status = CASE WHEN early_signal_watch.status = 'confirmed'
                                  THEN early_signal_watch.status ELSE 'watching' END,
                    last_checked = now()
            """, (symbol, candle))
            saved += 1
    return saved


def list_pending(database_url, limit=30):
    with psycopg.connect(database_url) as conn:
        rows = conn.execute("""
            SELECT symbol, last_15m_close, last_4h_close, last_1d_close, first_seen
            FROM early_signal_watch
            WHERE status = 'watching'
              AND first_seen > now() - interval '72 hours'
            ORDER BY first_seen ASC
            LIMIT %s
        """, (limit,)).fetchall()
    return [
        {"symbol": row[0], "last_15m_close": row[1],
         "last_4h_close": row[2], "last_1d_close": row[3],
         "first_seen": row[4]}
        for row in rows
    ]


def update_progress(database_url, symbol, candle_15m, candle_4h, candle_1d):
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("""
            UPDATE early_signal_watch
            SET last_15m_close = GREATEST(last_15m_close, %s),
                last_4h_close = GREATEST(COALESCE(last_4h_close, 0), %s),
                last_1d_close = GREATEST(COALESCE(last_1d_close, 0), %s),
                last_checked = now()
            WHERE symbol = %s AND status = 'watching'
        """, (candle_15m, candle_4h, candle_1d, symbol))


def mark_confirmed(database_url, symbol):
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("""
            UPDATE early_signal_watch
            SET status = 'confirmed', last_checked = now()
            WHERE symbol = %s AND status = 'watching'
        """, (symbol,))


def expire_old(database_url):
    with psycopg.connect(database_url, autocommit=True) as conn:
        cur = conn.execute("""
            DELETE FROM early_signal_watch
            WHERE status = 'watching'
              AND first_seen <= now() - interval '72 hours'
        """)
        return cur.rowcount
