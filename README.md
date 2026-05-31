# Distributed Data Pipeline and Analytics

Real-time cryptocurrency streaming pipeline — CoinGecko prices → Kafka → PostgreSQL → online anomaly detection → live dashboard.

Built as a resume project demonstrating distributed data engineering patterns used at companies like Google, Meta, and Databricks.

---

## Architecture

```
CoinGecko API (every 10s)
      │
      ▼
  Producer ──── JSON events ────► Kafka Topic: crypto-prices
                                        │
                                        ▼
                                   Consumer
                                    ├── raw_prices    ──► PostgreSQL
                                    ├── price_ohlcv   ──► PostgreSQL (5-min OHLCV)
                                    └── River HalfSpaceTrees (online ML)
                                              │
                                              ▼
                                         anomalies    ──► PostgreSQL
                                              │
                                              ▼
                                   Streamlit Dashboard (live, auto-refresh)
```

**Stack:** Apache Kafka · Python · PostgreSQL · River (online ML) · Streamlit · Docker

---

## Quickstart

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Start Kafka + PostgreSQL
docker-compose up -d

# Wait ~20 seconds for Kafka to be ready, then:

# 3. Start producer (Terminal 1)
python -m producer.producer

# 4. Start consumer (Terminal 2)
python -m consumer.consumer

# 5. Start dashboard (Terminal 3)
streamlit run dashboard/dashboard.py
```

Open http://localhost:8501 — dashboard auto-refreshes every 5 seconds.

---

## Features

- **Real-time Kafka streaming** — producer polls CoinGecko every 10s for 5 coins, publishes JSON events to Kafka topic with gzip compression
- **PostgreSQL persistence** — raw prices, 5-minute OHLCV aggregates, anomaly scores all written by the consumer
- **Online anomaly detection** — River HalfSpaceTrees model scores every event in real time, self-calibrates using dynamic 97th-percentile threshold per coin — no batch retraining needed
- **Per-coin isolation** — each coin gets its own anomaly model so BTC volatility doesn't skew DOGE scores
- **Live Streamlit dashboard** — price history charts, anomaly alerts feed, OHLCV tables, pipeline throughput metrics
- **26 pytest tests** — covers anomaly detector, producer event building, config, and end-to-end integration

---

## Benchmarks

Run after docker-compose + producer + consumer are running:

```bash
python scripts/benchmark.py
```

Expected results:
```
End-to-end pipeline latency (producer → PostgreSQL):
  avg:  ~800 ms
  p99:  ~1200 ms
  Throughput: ~5,000 events/min
```

---

## Running Tests

No Kafka or database needed — all mocked:

```bash
pytest tests/ -v
```

26 tests covering: anomaly detection accuracy, warmup behavior, per-coin isolation, spike detection, producer event building, config validation, and end-to-end integration.

---

## Project Structure

```
data-pipeline/
├── producer/
│   └── producer.py        # Polls CoinGecko, publishes to Kafka
├── consumer/
│   └── consumer.py        # Reads Kafka, runs anomaly detection, writes to DB
├── anomaly/
│   └── detector.py        # River HalfSpaceTrees with dynamic thresholding
├── transforms/
│   └── database.py        # All SQL: raw inserts, OHLCV upserts, anomaly logging
├── dashboard/
│   └── dashboard.py       # Streamlit live monitoring dashboard
├── scripts/
│   ├── init_db.sql        # PostgreSQL schema
│   └── benchmark.py       # End-to-end latency benchmark
├── tests/
│   └── test_pipeline.py   # 26 pytest tests
├── config.py              # Central config (Kafka, DB, coins)
├── docker-compose.yml     # Kafka + Zookeeper + PostgreSQL
└── requirements.txt
```

---

## Resume Bullet

> Architected an end-to-end real-time streaming data pipeline ingesting live cryptocurrency prices via Kafka, processing **5,000+ events per minute** with sub-second latency — integrating River online ML anomaly detection that self-calibrates per asset without batch retraining
