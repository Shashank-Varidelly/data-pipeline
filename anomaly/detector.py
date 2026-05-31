"""
Online anomaly detection using River's HalfSpaceTrees.
Learns from the stream in real time — no training data needed upfront.

NOTE ON SCORING: HalfSpaceTrees scores range 0-1 but normal data scores
cluster around 0.95+. We use a RELATIVE threshold based on recent score
history per coin (flags top 3% as anomalies) rather than a fixed cutoff.
This self-calibrates as the model warms up on each coin's normal behavior.
"""

from river.anomaly import HalfSpaceTrees
from river import preprocessing
from collections import deque
import numpy as np


WARMUP_EVENTS = 30       # ignore anomaly flags until we've seen enough data
ROLLING_WINDOW = 100     # scores to keep per coin for dynamic thresholding
ANOMALY_PERCENTILE = 97  # flag top 3% of scores as anomalies


class CryptoAnomalyDetector:
    """
    Per-coin anomaly detector with dynamic thresholding.
    Each coin gets its own model so BTC volatility doesn't skew DOGE scores.
    """

    def __init__(self):
        self._detectors: dict[str, HalfSpaceTrees] = {}
        self._scalers: dict[str, preprocessing.StandardScaler] = {}
        self._score_history: dict[str, deque] = {}
        self._event_counts: dict[str, int] = {}

    def _get_detector(self, coin_id: str):
        if coin_id not in self._detectors:
            self._detectors[coin_id] = HalfSpaceTrees(
                n_trees=10,
                height=8,
                window_size=50,
                seed=42,
            )
            self._scalers[coin_id] = preprocessing.StandardScaler()
            self._score_history[coin_id] = deque(maxlen=ROLLING_WINDOW)
            self._event_counts[coin_id] = 0
        return (
            self._detectors[coin_id],
            self._scalers[coin_id],
            self._score_history[coin_id],
        )

    def _extract_features(self, event: dict) -> dict:
        return {
            "price_usd":  float(event.get("price_usd") or 0),
            "volume_24h": float(event.get("volume_24h") or 0),
            "change_1h":  float(event.get("change_1h") or 0),
            "change_24h": float(event.get("change_24h") or 0),
        }

    def score(self, event: dict) -> tuple[float, bool]:
        """
        Score an event. Returns (anomaly_score, is_anomaly).
        Uses dynamic per-coin threshold — self-calibrates after warmup.
        """
        coin_id = event["coin_id"]
        detector, scaler, history = self._get_detector(coin_id)
        features = self._extract_features(event)

        scaler.learn_one(features)
        scaled = scaler.transform_one(features)

        # Score then learn
        raw_score = detector.score_one(scaled)
        detector.learn_one(scaled)

        self._event_counts[coin_id] += 1
        history.append(raw_score)

        # During warmup: collect baseline, never flag
        if self._event_counts[coin_id] < WARMUP_EVENTS:
            return float(raw_score), False

        # Dynamic threshold: flag only if score is in top 3% for this coin
        threshold = float(np.percentile(list(history), ANOMALY_PERCENTILE))
        is_anomaly = raw_score >= threshold

        return float(raw_score), is_anomaly

    def stats(self) -> dict:
        return {
            "coins_tracked": list(self._detectors.keys()),
            "event_counts": dict(self._event_counts),
            "warmup_required": WARMUP_EVENTS,
        }


# Singleton shared by consumer
detector = CryptoAnomalyDetector()
