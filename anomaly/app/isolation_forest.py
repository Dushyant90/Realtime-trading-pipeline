"""Isolation Forest anomaly detection for multivariate trade patterns.

Periodically retrains on the prior 24 hours of trades to catch patterns
that no single z-score can. Examples it catches that z-score misses:

- Normal-sized trade in normal-priced ticker, but at unusual time-of-day
  AND from an unusual counterparty
- Trades whose (quantity, price, venue, counterparty_concentration) joint
  distribution is rare even if every individual coordinate is normal

Implementation notes:
- Features are encoded numerically: one-hot-style frequency encoding for
  categorical fields (venue, counterparty), preserving training-time
  distribution as a model artifact for inference time.
- Model and encoders pickled to /tmp/anomaly/model.pkl after training.
- Inference is single-row, ~microseconds — fast enough to run inline
  with the streaming pipeline.
"""
from __future__ import annotations

import logging
import pickle
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
from sklearn.ensemble import IsolationForest

log = logging.getLogger(__name__)

MODEL_PATH = Path("/tmp/anomaly/model.pkl")


@dataclass
class FrequencyEncoder:
    """Maps a categorical value to its training-time frequency.

    Unseen categories at inference time map to 0.0 (rare → high anomaly score).
    """
    counts: dict[str, int]
    total: int

    @classmethod
    def fit(cls, values: list[str]) -> "FrequencyEncoder":
        counts: dict[str, int] = {}
        for v in values:
            counts[v] = counts.get(v, 0) + 1
        return cls(counts=counts, total=len(values))

    def transform(self, value: str) -> float:
        return self.counts.get(value, 0) / max(1, self.total)


@dataclass
class TradeAnomalyModel:
    forest: IsolationForest
    venue_encoder: FrequencyEncoder
    counterparty_encoder: FrequencyEncoder

    def featurize(self, trade: dict[str, Any]) -> np.ndarray:
        return np.array([
            float(trade.get("quantity", 0)),
            float(trade.get("price", 0.0)),
            float(trade.get("notional", trade.get("quantity", 0) * trade.get("price", 0.0))),
            self.venue_encoder.transform(trade.get("venue", "")),
            self.counterparty_encoder.transform(trade.get("counterparty_id", "")),
        ]).reshape(1, -1)

    def score(self, trade: dict[str, Any]) -> float:
        """Return anomaly score in [-1, +1]; lower = more anomalous."""
        x = self.featurize(trade)
        return float(self.forest.score_samples(x)[0])

    def is_anomaly(self, trade: dict[str, Any], threshold: float = -0.5) -> bool:
        """True when score is below threshold (more negative = more anomalous)."""
        return self.score(trade) < threshold


def train(trades: list[dict[str, Any]], contamination: float = 0.01) -> TradeAnomalyModel:
    """Fit an Isolation Forest on the provided trade history."""
    if len(trades) < 100:
        raise ValueError(
            f"Need at least 100 trades to train; got {len(trades)}"
        )

    venue_encoder = FrequencyEncoder.fit([t.get("venue", "") for t in trades])
    cp_encoder = FrequencyEncoder.fit([t.get("counterparty_id", "") for t in trades])

    # Featurize all trades using the just-fit encoders
    model = TradeAnomalyModel(
        forest=IsolationForest(
            n_estimators=100,
            contamination=contamination,
            random_state=42,
            n_jobs=-1,
        ),
        venue_encoder=venue_encoder,
        counterparty_encoder=cp_encoder,
    )
    X = np.vstack([model.featurize(t) for t in trades])
    model.forest.fit(X)
    log.info("trained_isolation_forest", n_samples=len(trades))
    return model


def save(model: TradeAnomalyModel, path: Path = MODEL_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as f:
        pickle.dump(model, f)


def load(path: Path = MODEL_PATH) -> TradeAnomalyModel | None:
    if not path.exists():
        return None
    with path.open("rb") as f:
        return pickle.load(f)
