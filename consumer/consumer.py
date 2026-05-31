"""
Kafka Consumer — reads from crypto-prices topic, runs anomaly detection,
writes raw events + anomaly scores + OHLCV aggregates to PostgreSQL.

Run: python -m consumer.consumer
"""

import json
import time
import logging
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from anomaly.detector import detector
from transforms.database import db
from config import KAFKA_BOOTSTRAP, KAFKA_TOPIC, KAFKA_GROUP_ID

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CONSUMER] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger(__name__)


def make_consumer(retries=10, delay=3) -> KafkaConsumer:
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=KAFKA_GROUP_ID,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=True,
                auto_commit_interval_ms=1000,
                max_poll_records=50,
            )
            log.info(f"Connected to Kafka, subscribed to: {KAFKA_TOPIC}")
            return consumer
        except NoBrokersAvailable:
            log.warning(f"Kafka not ready (attempt {attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka. Is docker-compose up?")


def process_event(event: dict) -> dict:
    db.insert_raw_price(event)
    db.upsert_ohlcv(event)
    score, is_anomaly = detector.score(event)
    db.insert_anomaly(event, score, is_anomaly)
    return {"score": score, "is_anomaly": is_anomaly}


def run():
    consumer = make_consumer()
    log.info("Consumer started. Waiting for events...")

    batch_events = 0
    batch_anomalies = 0
    stats_interval = 10

    for message in consumer:
        event = message.value

        try:
            result = process_event(event)
            batch_events += 1

            price = float(event.get("price_usd") or 0)
            change = float(event.get("change_1h") or 0)
            symbol = event.get("symbol", "?")
            coin = event.get("coin_id", "?").upper()

            if result["is_anomaly"]:
                batch_anomalies += 1
                log.warning(
                    f"ANOMALY DETECTED | {coin} ${price:,.2f} | "
                    f"score={result['score']:.3f} | "
                    f"1h_change={change:.2f}%"
                )
            else:
                log.info(
                    f"OK | {symbol} ${price:,.2f} | "
                    f"score={result['score']:.3f} | "
                    f"1h={change:+.2f}%"
                )

            if batch_events % stats_interval == 0:
                db.update_stats(batch_events, batch_anomalies)
                batch_events = 0
                batch_anomalies = 0

        except Exception as e:
            log.error(f"Failed to process event {event.get('coin_id', '?')}: {e}", exc_info=True)


if __name__ == "__main__":
    run()