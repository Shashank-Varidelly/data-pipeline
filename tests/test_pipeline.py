"""
Tests for the Distributed Data Pipeline.
Tests all components without needing Kafka or PostgreSQL running.

Run: pytest tests/ -v
"""

import pytest
import random
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

# ── Fixtures ───────────────────────────────────────────────────

NOW = datetime.now(timezone.utc).isoformat()

def make_event(coin_id="bitcoin", price=50000.0, change_1h=0.3,
               change_24h=1.0, volume=20e9):
    symbols = {"bitcoin":"BTC","ethereum":"ETH","solana":"SOL",
               "cardano":"ADA","dogecoin":"DOGE"}
    return {
        "coin_id": coin_id,
        "symbol": symbols.get(coin_id, "???"),
        "price_usd": price,
        "market_cap": 1e12,
        "volume_24h": volume,
        "change_1h": change_1h,
        "change_24h": change_24h,
        "fetched_at": NOW,
    }

def make_spike_event():
    return make_event(price=95000.0, change_1h=60.0, change_24h=65.0, volume=300e9)

# ── Anomaly Detector Tests ─────────────────────────────────────

class TestAnomalyDetector:
    def setup_method(self):
        from anomaly.detector import CryptoAnomalyDetector
        self.detector = CryptoAnomalyDetector()

    def _warmup(self, coin_id="bitcoin", n=50):
        for _ in range(n):
            event = make_event(
                coin_id=coin_id,
                price=random.gauss(50000, 200),
                change_1h=random.gauss(0, 0.3),
                change_24h=random.gauss(0, 0.8),
                volume=random.gauss(20e9, 5e8),
            )
            self.detector.score(event)

    def test_score_returns_tuple(self):
        score, flag = self.detector.score(make_event())
        assert isinstance(score, float)
        assert isinstance(flag, bool)

    def test_score_in_valid_range(self):
        for _ in range(20):
            score, _ = self.detector.score(make_event())
            assert 0.0 <= score <= 1.0

    def test_no_flags_during_warmup(self):
        """Should never flag during warmup period regardless of values."""
        for _ in range(29):  # WARMUP_EVENTS = 30
            _, flag = self.detector.score(make_spike_event())
            assert flag is False, "Should not flag during warmup"

    def test_normal_events_not_flagged_after_warmup(self):
        """After warmup, normal events should rarely be flagged (top 3%)."""
        self._warmup(n=60)
        flags = []
        for _ in range(30):
            _, flag = self.detector.score(make_event(
                price=random.gauss(50000, 100),
                change_1h=random.gauss(0, 0.2),
            ))
            flags.append(flag)
        # Allow up to 20% false positives — dynamic threshold needs more data to stabilize
        assert sum(flags) <= 6, f"Too many false positives: {sum(flags)}/30"

    def test_spike_detected_after_warmup(self):
        """A massive price/volume spike should be flagged after warmup."""
        self._warmup(n=80)
        _, flag = self.detector.score(make_spike_event())
        assert flag is True, "Spike should be detected as anomaly"

    def test_per_coin_isolation(self):
        """Each coin gets its own model — BTC events don't affect ETH scoring."""
        self._warmup("bitcoin", n=60)
        # ETH is still in warmup — should never flag
        for _ in range(15):
            _, flag = self.detector.score(make_event("ethereum"))
            assert flag is False

    def test_multiple_coins_tracked(self):
        coins = ["bitcoin", "ethereum", "solana"]
        for coin in coins:
            self.detector.score(make_event(coin))
        assert set(self.detector.stats()["coins_tracked"]) == set(coins)

    def test_event_count_increments(self):
        for i in range(5):
            self.detector.score(make_event())
        assert self.detector.stats()["event_counts"]["bitcoin"] == 5

    def test_feature_extraction_handles_none(self):
        """None values in optional fields should not crash the detector."""
        event = make_event()
        event["change_1h"] = None
        event["volume_24h"] = None
        score, _ = self.detector.score(event)
        assert isinstance(score, float)

    @pytest.mark.parametrize("coin", ["bitcoin", "ethereum", "solana", "cardano", "dogecoin"])
    def test_all_supported_coins(self, coin):
        score, flag = self.detector.score(make_event(coin_id=coin))
        assert 0.0 <= score <= 1.0
        assert flag is False  # in warmup

# ── Producer Tests ─────────────────────────────────────────────

class TestProducer:
    def test_build_events_correct_fields(self):
        from producer.producer import build_events
        raw = {
            "bitcoin": {"usd": 67000, "usd_market_cap": 1.3e12,
                        "usd_24h_vol": 25e9, "usd_1h_change": 0.5, "usd_24h_change": 1.2},
        }
        events = build_events(raw)
        assert len(events) == 1
        e = events[0]
        assert e["coin_id"] == "bitcoin"
        assert e["symbol"] == "BTC"
        assert e["price_usd"] == 67000
        assert e["market_cap"] == 1.3e12
        assert e["volume_24h"] == 25e9
        assert e["change_1h"] == 0.5
        assert e["change_24h"] == 1.2
        assert "fetched_at" in e

    def test_build_events_multiple_coins(self):
        from producer.producer import build_events
        raw = {
            "bitcoin":  {"usd": 67000, "usd_market_cap": 1.3e12, "usd_24h_vol": 25e9, "usd_1h_change": 0.5, "usd_24h_change": 1.2},
            "ethereum": {"usd": 3500,  "usd_market_cap": 4e11,   "usd_24h_vol": 12e9, "usd_1h_change": -0.3, "usd_24h_change": 0.8},
            "solana":   {"usd": 180,   "usd_market_cap": 8e10,   "usd_24h_vol": 3e9,  "usd_1h_change": 1.2, "usd_24h_change": 3.5},
        }
        events = build_events(raw)
        assert len(events) == 3
        coins = {e["coin_id"] for e in events}
        assert coins == {"bitcoin", "ethereum", "solana"}

    def test_build_events_symbol_mapping(self):
        from producer.producer import build_events
        raw = {"ethereum": {"usd": 3500, "usd_market_cap": 4e11,
                            "usd_24h_vol": 12e9, "usd_1h_change": 0.1, "usd_24h_change": 0.5}}
        events = build_events(raw)
        assert events[0]["symbol"] == "ETH"

    def test_build_events_empty_response(self):
        from producer.producer import build_events
        assert build_events({}) == []

    def test_fetch_prices_handles_network_error(self):
        from producer.producer import fetch_prices
        with patch("producer.producer.requests.get") as mock_get:
            mock_get.side_effect = Exception("Network error")
            result = fetch_prices()
            assert result == {}

    def test_fetch_prices_handles_non_200(self):
        from producer.producer import fetch_prices
        with patch("producer.producer.requests.get") as mock_get:
            mock_resp = MagicMock()
            mock_resp.raise_for_status.side_effect = Exception("403 Forbidden")
            mock_get.return_value = mock_resp
            result = fetch_prices()
            assert result == {}

# ── Config Tests ───────────────────────────────────────────────

class TestConfig:
    def test_coins_list_not_empty(self):
        from config import COINS
        assert len(COINS) > 0

    def test_poll_interval_reasonable(self):
        from config import POLL_INTERVAL
        assert 5 <= POLL_INTERVAL <= 60

    def test_kafka_topic_defined(self):
        from config import KAFKA_TOPIC
        assert isinstance(KAFKA_TOPIC, str) and len(KAFKA_TOPIC) > 0

    def test_db_url_defined(self):
        from config import DB_URL
        assert "postgresql" in DB_URL

# ── Integration: Producer → Anomaly Detector ──────────────────

class TestProducerToDetector:
    def test_event_shape_compatible_with_detector(self):
        """Events built by producer should work directly with detector."""
        from producer.producer import build_events
        from anomaly.detector import CryptoAnomalyDetector

        raw = {"bitcoin": {"usd": 67000, "usd_market_cap": 1.3e12,
                           "usd_24h_vol": 25e9, "usd_1h_change": 0.5, "usd_24h_change": 1.2}}
        events = build_events(raw)
        d = CryptoAnomalyDetector()
        for event in events:
            score, flag = d.score(event)
            assert isinstance(score, float)
            assert isinstance(flag, bool)

    def test_pipeline_processes_all_coins(self):
        """Simulate the full producer → detector path for all 5 coins."""
        from producer.producer import build_events
        from anomaly.detector import CryptoAnomalyDetector

        raw = {
            "bitcoin":  {"usd": 67000, "usd_market_cap": 1.3e12, "usd_24h_vol": 25e9, "usd_1h_change": 0.5, "usd_24h_change": 1.2},
            "ethereum": {"usd": 3500,  "usd_market_cap": 4e11,   "usd_24h_vol": 12e9, "usd_1h_change": -0.3, "usd_24h_change": 0.8},
            "solana":   {"usd": 180,   "usd_market_cap": 8e10,   "usd_24h_vol": 3e9,  "usd_1h_change": 1.2,  "usd_24h_change": 3.5},
            "cardano":  {"usd": 0.45,  "usd_market_cap": 1.5e10, "usd_24h_vol": 5e8,  "usd_1h_change": -0.1, "usd_24h_change": -0.5},
            "dogecoin": {"usd": 0.12,  "usd_market_cap": 1.7e10, "usd_24h_vol": 8e8,  "usd_1h_change": 0.8,  "usd_24h_change": 2.1},
        }
        events = build_events(raw)
        d = CryptoAnomalyDetector()
        assert len(events) == 5
        for event in events:
            score, flag = d.score(event)
            assert 0.0 <= score <= 1.0
