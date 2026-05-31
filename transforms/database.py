"""
Database layer — all SQL lives here.
Handles raw price inserts, OHLCV upserts, anomaly logging, and stats.
"""

import logging
from datetime import datetime, timezone, timedelta
from sqlalchemy import create_engine, text
from sqlalchemy.pool import QueuePool
from config import DB_URL, OHLCV_WINDOW_MIN

log = logging.getLogger(__name__)


class Database:
    def __init__(self):
        self.engine = create_engine(
            DB_URL,
            poolclass=QueuePool,
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,   # auto-reconnect on stale connections
        )

    def insert_raw_price(self, event: dict):
        sql = text("""
            INSERT INTO raw_prices
                (coin_id, symbol, price_usd, market_cap, volume_24h, change_1h, change_24h, fetched_at)
            VALUES
                (:coin_id, :symbol, :price_usd, :market_cap, :volume_24h, :change_1h, :change_24h, :fetched_at)
        """)
        with self.engine.begin() as conn:
            conn.execute(sql, {
                "coin_id":    event["coin_id"],
                "symbol":     event["symbol"],
                "price_usd":  event["price_usd"],
                "market_cap": event.get("market_cap"),
                "volume_24h": event.get("volume_24h"),
                "change_1h":  event.get("change_1h"),
                "change_24h": event.get("change_24h"),
                "fetched_at": event["fetched_at"],
            })

    def upsert_ohlcv(self, event: dict):
        """
        Compute which 5-minute window this event belongs to,
        then upsert the OHLCV aggregate for that window.
        """
        fetched_at = datetime.fromisoformat(event["fetched_at"])
        # Floor to nearest OHLCV_WINDOW_MIN boundary
        window_min = (fetched_at.minute // OHLCV_WINDOW_MIN) * OHLCV_WINDOW_MIN
        window_start = fetched_at.replace(minute=window_min, second=0, microsecond=0)

        sql = text("""
            INSERT INTO price_ohlcv
                (coin_id, window_start, open_price, high_price, low_price, close_price, avg_price, tick_count)
            VALUES
                (:coin_id, :window_start, :price, :price, :price, :price, :price, 1)
            ON CONFLICT (coin_id, window_start) DO UPDATE SET
                high_price  = GREATEST(price_ohlcv.high_price, EXCLUDED.open_price),
                low_price   = LEAST(price_ohlcv.low_price, EXCLUDED.open_price),
                close_price = EXCLUDED.open_price,
                avg_price   = (price_ohlcv.avg_price * price_ohlcv.tick_count + EXCLUDED.open_price)
                              / (price_ohlcv.tick_count + 1),
                tick_count  = price_ohlcv.tick_count + 1
        """)
        with self.engine.begin() as conn:
            conn.execute(sql, {
                "coin_id":      event["coin_id"],
                "window_start": window_start,
                "price":        event["price_usd"],
            })

    def insert_anomaly(self, event: dict, score: float, is_anomaly: bool):
        sql = text("""
            INSERT INTO anomalies
                (coin_id, price_usd, anomaly_score, is_anomaly, change_1h, volume_24h, detected_at)
            VALUES
                (:coin_id, :price_usd, :score, :is_anomaly, :change_1h, :volume_24h, NOW())
        """)
        with self.engine.begin() as conn:
            conn.execute(sql, {
                "coin_id":    event["coin_id"],
                "price_usd":  event["price_usd"],
                "score":      score,
                "is_anomaly": is_anomaly,
                "change_1h":  event.get("change_1h"),
                "volume_24h": event.get("volume_24h"),
            })

    def update_stats(self, events_delta: int, anomalies_delta: int):
        sql = text("""
            UPDATE pipeline_stats SET
                events_processed = events_processed + :events,
                anomalies_found  = anomalies_found  + :anomalies,
                last_updated     = NOW()
        """)
        with self.engine.begin() as conn:
            conn.execute(sql, {"events": events_delta, "anomalies": anomalies_delta})

    # ── Dashboard queries ──────────────────────────────────────

    def get_latest_prices(self) -> list[dict]:
        sql = text("""
            SELECT DISTINCT ON (coin_id)
                coin_id, symbol, price_usd, change_1h, change_24h, volume_24h, fetched_at
            FROM raw_prices
            ORDER BY coin_id, fetched_at DESC
        """)
        with self.engine.connect() as conn:
            return [dict(row._mapping) for row in conn.execute(sql)]

    def get_price_history(self, coin_id: str, minutes: int = 60) -> list[dict]:
        sql = text("""
            SELECT price_usd, fetched_at
            FROM raw_prices
            WHERE coin_id = :coin AND fetched_at > NOW() - INTERVAL ':mins minutes'
            ORDER BY fetched_at ASC
        """)
        # Use string interpolation for interval (SQLAlchemy limitation)
        sql = text(f"""
            SELECT price_usd, fetched_at
            FROM raw_prices
            WHERE coin_id = :coin AND fetched_at > NOW() - INTERVAL '{minutes} minutes'
            ORDER BY fetched_at ASC
        """)
        with self.engine.connect() as conn:
            return [dict(row._mapping) for row in conn.execute(sql, {"coin": coin_id})]

    def get_recent_anomalies(self, limit: int = 20) -> list[dict]:
        sql = text("""
            SELECT coin_id, price_usd, anomaly_score, is_anomaly, change_1h, detected_at
            FROM anomalies
            WHERE is_anomaly = TRUE
            ORDER BY detected_at DESC
            LIMIT :limit
        """)
        with self.engine.connect() as conn:
            return [dict(row._mapping) for row in conn.execute(sql, {"limit": limit})]

    def get_pipeline_stats(self) -> dict:
        sql = text("SELECT * FROM pipeline_stats ORDER BY id DESC LIMIT 1")
        with self.engine.connect() as conn:
            row = conn.execute(sql).fetchone()
            return dict(row._mapping) if row else {}

    def get_ohlcv(self, coin_id: str, limit: int = 20) -> list[dict]:
        sql = text("""
            SELECT window_start, open_price, high_price, low_price, close_price, tick_count
            FROM price_ohlcv
            WHERE coin_id = :coin
            ORDER BY window_start DESC
            LIMIT :limit
        """)
        with self.engine.connect() as conn:
            return [dict(row._mapping) for row in conn.execute(sql, {"coin": coin_id, "limit": limit})]


# Singleton
db = Database()
