"""Tests for the z-score and Isolation Forest detectors."""
from __future__ import annotations

import random

import pytest

from anomaly.app.zscore import ZScoreDetector, _RollingStats
from anomaly.app import isolation_forest as iforest


# ---------------------------------------------------------------------------
# Z-score
# ---------------------------------------------------------------------------
class TestRollingStats:
    def test_mean_after_few_pushes(self):
        s = _RollingStats(capacity=100)
        for v in [1.0, 2.0, 3.0, 4.0, 5.0]:
            s.push(v)
        assert s.mean == 3.0
        assert s.count == 5

    def test_eviction_when_capacity_exceeded(self):
        s = _RollingStats(capacity=3)
        for v in [1.0, 2.0, 3.0, 4.0, 5.0]:
            s.push(v)
        assert s.count == 3
        # Last 3 values: 3, 4, 5 -> mean = 4
        assert s.mean == pytest.approx(4.0)

    def test_zscore_returns_none_for_small_window(self):
        s = _RollingStats(capacity=100)
        for v in [1.0, 1.0, 1.0]:
            s.push(v)
        # Below the 10-observation floor -> None
        assert s.zscore(10.0) is None


class TestZScoreDetector:
    def test_no_alert_for_normal_observations(self):
        d = ZScoreDetector(threshold=4.0, capacity=200)
        rng = random.Random(42)
        # Warm up with normal observations
        for _ in range(50):
            d.observe("AAPL", "quantity", rng.gauss(1000, 100))
        # The next normal observation should not trigger
        result = d.observe("AAPL", "quantity", 1050.0)
        assert result is None

    def test_alert_for_extreme_outlier(self):
        d = ZScoreDetector(threshold=4.0, capacity=200)
        rng = random.Random(42)
        for _ in range(100):
            d.observe("AAPL", "quantity", rng.gauss(1000, 100))
        # 5000 is ~40 stddevs away from mean -> definite alert
        result = d.observe("AAPL", "quantity", 5000.0)
        assert result is not None
        assert abs(result["score"]) > 4.0

    def test_isolated_per_ticker_per_metric(self):
        d = ZScoreDetector(threshold=4.0, capacity=200)
        rng = random.Random(0)
        # AAPL: tight distribution
        for _ in range(50):
            d.observe("AAPL", "quantity", rng.gauss(1000, 50))
        # MSFT: wide distribution
        for _ in range(50):
            d.observe("MSFT", "quantity", rng.gauss(1000, 1000))

        # 2000 on AAPL: ~20 stddevs out → alert
        a = d.observe("AAPL", "quantity", 2000.0)
        # 2000 on MSFT: ~1 stddev out → no alert
        b = d.observe("MSFT", "quantity", 2000.0)
        assert a is not None
        assert b is None


# ---------------------------------------------------------------------------
# Isolation Forest
# ---------------------------------------------------------------------------
def _normal_trade(rng: random.Random) -> dict:
    return {
        "trade_id": "x",
        "ticker": "AAPL",
        "quantity": int(abs(rng.gauss(1000, 200))),
        "price": rng.gauss(150, 5),
        "venue": rng.choice(["NYSE", "NASDAQ"]),
        "counterparty_id": rng.choice(["BANK0001", "BANK0002", "FUND0001"]),
    }


class TestFrequencyEncoder:
    def test_known_value_returns_frequency(self):
        enc = iforest.FrequencyEncoder.fit(["a", "a", "b"])
        assert enc.transform("a") == pytest.approx(2 / 3)
        assert enc.transform("b") == pytest.approx(1 / 3)

    def test_unknown_value_returns_zero(self):
        enc = iforest.FrequencyEncoder.fit(["a", "a", "b"])
        assert enc.transform("z") == 0.0


class TestIsolationForest:
    def test_train_requires_minimum_data(self):
        with pytest.raises(ValueError):
            iforest.train([{"ticker": "A"}] * 5)

    def test_extreme_anomaly_scores_lower(self):
        rng = random.Random(0)
        normal_trades = [_normal_trade(rng) for _ in range(500)]
        model = iforest.train(normal_trades, contamination=0.05)

        normal_trade = _normal_trade(rng)
        anomaly_trade = {
            "trade_id": "y",
            "ticker": "AAPL",
            "quantity": 5_000_000,  # 5000x normal
            "price": 9000.0,        # 60x normal
            "venue": "DARK",        # rare
            "counterparty_id": "BANK9999",  # unseen → freq=0
        }
        normal_score = model.score(normal_trade)
        anomaly_score = model.score(anomaly_trade)
        assert anomaly_score < normal_score

    def test_save_and_load_roundtrip(self, tmp_path):
        rng = random.Random(0)
        trades = [_normal_trade(rng) for _ in range(150)]
        model = iforest.train(trades)
        path = tmp_path / "m.pkl"
        iforest.save(model, path=path)
        loaded = iforest.load(path=path)
        assert loaded is not None
        assert pytest.approx(loaded.score(trades[0])) == model.score(trades[0])
