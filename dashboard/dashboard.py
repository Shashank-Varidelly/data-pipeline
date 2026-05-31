"""
Live pipeline dashboard — auto-refreshes every 5 seconds.

Run: streamlit run dashboard/dashboard.py
(Start AFTER docker-compose up + producer + consumer are running)
"""

import time
import streamlit as st
import pandas as pd

# Add parent dir to path so we can import config/transforms
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from transforms.database import db

REFRESH_INTERVAL = 5
COINS = ["bitcoin", "ethereum", "solana", "cardano", "dogecoin"]
SYMBOLS = {"bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL", "cardano": "ADA", "dogecoin": "DOGE"}

st.set_page_config(
    page_title="Crypto Pipeline Monitor",
    page_icon="📡",
    layout="wide"
)

st.title("📡 Distributed Data Pipeline — Live Monitor")
st.caption(f"CoinGecko → Kafka → PostgreSQL → River Anomaly Detection | Refreshes every {REFRESH_INTERVAL}s")

# ── Pipeline stats ─────────────────────────────────────────────
try:
    stats = db.get_pipeline_stats()
    prices = db.get_latest_prices()
    anomalies = db.get_recent_anomalies(limit=15)
except Exception as e:
    st.error(f"Cannot connect to database. Is docker-compose up?\n\n{e}")
    st.stop()

col1, col2, col3, col4 = st.columns(4)
col1.metric("Events processed", f"{stats.get('events_processed', 0):,}")
col2.metric("Anomalies found",  f"{stats.get('anomalies_found', 0):,}")
col3.metric("Coins tracked",    len(prices))
anomaly_rate = stats.get('anomalies_found', 0) / max(stats.get('events_processed', 1), 1)
col4.metric("Anomaly rate",     f"{anomaly_rate*100:.1f}%")

st.divider()

# ── Latest prices table ────────────────────────────────────────
st.subheader("Latest Prices")
if prices:
    price_df = pd.DataFrame(prices)
    price_df["price_usd"]  = price_df["price_usd"].apply(lambda x: f"${float(x):,.2f}")
    price_df["change_1h"]  = price_df["change_1h"].apply(
        lambda x: f"{float(x):+.2f}%" if x is not None else "—")
    price_df["change_24h"] = price_df["change_24h"].apply(
        lambda x: f"{float(x):+.2f}%" if x is not None else "—")
    price_df["volume_24h"] = price_df["volume_24h"].apply(
        lambda x: f"${float(x)/1e9:.2f}B" if x is not None else "—")
    price_df["fetched_at"] = pd.to_datetime(price_df["fetched_at"]).dt.strftime("%H:%M:%S")
    st.dataframe(
        price_df[["symbol","price_usd","change_1h","change_24h","volume_24h","fetched_at"]],
        use_container_width=True, hide_index=True
    )
else:
    st.info("No data yet. Make sure the producer and consumer are running.")

# ── Price history chart ────────────────────────────────────────
st.divider()
st.subheader("Price History (last 60 min)")

selected_coin = st.selectbox("Select coin", COINS, format_func=lambda c: f"{SYMBOLS[c]} ({c})")
history = db.get_price_history(selected_coin, minutes=60)

if history:
    hist_df = pd.DataFrame(history)
    hist_df["fetched_at"] = pd.to_datetime(hist_df["fetched_at"])
    hist_df["price_usd"]  = hist_df["price_usd"].astype(float)
    st.line_chart(hist_df.set_index("fetched_at")["price_usd"], use_container_width=True)
else:
    st.info(f"No history for {selected_coin} yet. Data appears after ~1 minute of the pipeline running.")

# ── OHLCV table ────────────────────────────────────────────────
ohlcv = db.get_ohlcv(selected_coin, limit=10)
if ohlcv:
    st.subheader(f"5-min OHLCV — {SYMBOLS[selected_coin]}")
    ohlcv_df = pd.DataFrame(ohlcv)
    for col in ["open_price","high_price","low_price","close_price"]:
        ohlcv_df[col] = ohlcv_df[col].apply(lambda x: f"${float(x):,.2f}")
    ohlcv_df["window_start"] = pd.to_datetime(ohlcv_df["window_start"]).dt.strftime("%H:%M")
    st.dataframe(ohlcv_df, use_container_width=True, hide_index=True)

# ── Anomaly feed ────────────────────────────────────────────────
st.divider()
st.subheader("🚨 Recent Anomalies")

if anomalies:
    anom_df = pd.DataFrame(anomalies)
    anom_df["anomaly_score"] = anom_df["anomaly_score"].apply(lambda x: f"{float(x):.3f}")
    anom_df["price_usd"]     = anom_df["price_usd"].apply(lambda x: f"${float(x):,.2f}")
    anom_df["change_1h"]     = anom_df["change_1h"].apply(
        lambda x: f"{float(x):+.2f}%" if x is not None else "—")
    anom_df["detected_at"]   = pd.to_datetime(anom_df["detected_at"]).dt.strftime("%H:%M:%S")
    st.dataframe(
        anom_df[["coin_id","price_usd","anomaly_score","change_1h","detected_at"]],
        use_container_width=True, hide_index=True
    )
else:
    st.success("No anomalies detected yet — pipeline running clean.")

# ── Architecture diagram ────────────────────────────────────────
st.divider()
with st.expander("Pipeline Architecture"):
    st.code("""
CoinGecko API  (every 10s)
     │
     ▼
 Producer  ──── JSON events ────►  Kafka Topic: crypto-prices
                                        │
                                        ▼
                                   Consumer
                                    ├── raw_prices  ──► PostgreSQL
                                    ├── price_ohlcv ──► PostgreSQL (5-min OHLCV)
                                    └── River HalfSpaceTrees
                                              │
                                              ▼
                                         anomalies ──► PostgreSQL
                                              │
                                              ▼
                                    Streamlit Dashboard (this page)
    """, language="text")

# ── Auto refresh ───────────────────────────────────────────────
time.sleep(REFRESH_INTERVAL)
st.rerun()
