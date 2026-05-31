"""
Central config — change DB/Kafka settings here, nowhere else.
"""
import os

# ── Kafka ──────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC     = "crypto-prices"
KAFKA_GROUP_ID  = "price-consumer-group"

# ── PostgreSQL ─────────────────────────────────────────────────
DB_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://pipeline:pipeline123@127.0.0.1:5433/cryptopipeline"
)

# ── CoinGecko (free, no API key needed) ───────────────────────
COINGECKO_URL   = "https://api.coingecko.com/api/v3/simple/price"
COINS           = ["bitcoin", "ethereum", "solana", "cardano", "dogecoin"]
POLL_INTERVAL   = 10   # seconds between API calls (CoinGecko free: 30 req/min)

# ── Anomaly detection ──────────────────────────────────────────
ANOMALY_THRESHOLD   = 0.7   # River score above this → flagged
OHLCV_WINDOW_MIN    = 5     # minutes per OHLCV bucket
