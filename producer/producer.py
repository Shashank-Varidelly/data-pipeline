"""
Kafka Producer — polls CoinGecko every POLL_INTERVAL seconds,
publishes price events as JSON to the crypto-prices topic.

Run: python -m producer.producer
"""

import json
import time
import logging
import requests
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from config import KAFKA_BOOTSTRAP, KAFKA_TOPIC, COINS, POLL_INTERVAL, COINGECKO_URL

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger(__name__)

FIELDS = "usd,usd_market_cap,usd_24h_vol,usd_1h_change,usd_24h_change"


def fetch_prices() -> dict:
    """Fetch current prices for all coins from CoinGecko (free, no key)."""
    try:
        resp = requests.get(
            COINGECKO_URL,
            params={"ids": ",".join(COINS), "vs_currencies": "usd", "include_market_cap": "true",
                    "include_24hr_vol": "true", "include_1hr_change": "true", "include_24hr_change": "true"},
            timeout=10
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        log.error(f"CoinGecko fetch failed: {e}")
        return {}


def build_events(raw: dict) -> list[dict]:
    """Transform raw CoinGecko response into clean event dicts."""
    events = []
    now = datetime.now(timezone.utc).isoformat()
    symbols = {
        "bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL",
        "cardano": "ADA", "dogecoin": "DOGE"
    }
    for coin_id, data in raw.items():
        events.append({
            "coin_id":    coin_id,
            "symbol":     symbols.get(coin_id, coin_id.upper()[:4]),
            "price_usd":  data.get("usd", 0),
            "market_cap": data.get("usd_market_cap"),
            "volume_24h": data.get("usd_24h_vol"),
            "change_1h":  data.get("usd_1h_change"),
            "change_24h": data.get("usd_24h_change"),
            "fetched_at": now,
        })
    return events


def make_producer(retries=10, delay=3) -> KafkaProducer:
    """Connect to Kafka with retries (Docker takes a moment to start)."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",                 # wait for broker ack
                retries=3,
                compression_type="gzip",
            )
            log.info(f"Connected to Kafka at {KAFKA_BOOTSTRAP}")
            return producer
        except NoBrokersAvailable:
            log.warning(f"Kafka not ready (attempt {attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after retries. Is docker-compose up?")


def run():
    producer = make_producer()
    log.info(f"Polling CoinGecko every {POLL_INTERVAL}s for: {', '.join(COINS)}")
    log.info(f"Publishing to topic: {KAFKA_TOPIC}")

    events_sent = 0
    while True:
        raw = fetch_prices()
        if raw:
            events = build_events(raw)
            for event in events:
                producer.send(
                    KAFKA_TOPIC,
                    key=event["coin_id"],
                    value=event
                )
                events_sent += 1
            producer.flush()
            log.info(f"Published {len(events)} events (total: {events_sent}) | "
                     f"BTC=${raw.get('bitcoin', {}).get('usd', '?'):,}")
        else:
            log.warning("Empty response from CoinGecko, skipping this poll")

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run()
