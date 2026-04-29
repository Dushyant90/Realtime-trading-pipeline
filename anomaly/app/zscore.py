"""Z-score anomaly detection on the trade stream.

Maintains a per-ticker rolling window of recent observations (default 5 min)
and emits an alert whenever a new observation's z-score exceeds a threshold.

Why z-score:
- Interpretable: ops engineer can read "z=4.2 on quantity for AAPL" and
  immediately understand "this trade was 4.2 stddevs above the recent
  rolling mean for AAPL volume."
- Fast: O(1) update via Welford's online algorithm.
- Unit-aware: works across any scalar metric without normalization.

Limitations:
- Univariate. Catches "this single number is unusual." For multivariate
  patterns ("normal-sized but unusual time + counterparty + venue"), see
  the Isolation Forest detector.
"""
from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Deque


@dataclass
class _RollingStats:
    """Welford's online variance accumulator over a fixed-capacity deque."""
    capacity: int
    values: Deque[float] = field(default_factory=deque)
    _mean: float = 0.0
    _m2: float = 0.0

    def push(self, value: float) -> None:
        if len(self.values) >= self.capacity:
            self._evict_oldest()
        self.values.append(value)
        # Recompute online (Welford); simpler than maintaining incremental on evict.
        n = len(self.values)
        delta = value - self._mean
        self._mean += delta / n
        self._m2 += delta * (value - self._mean)

    def _evict_oldest(self) -> None:
        # Pop and recompute. Simpler and correct under the small fixed window we use.
        self.values.popleft()
        n = len(self.values)
        if n == 0:
            self._mean, self._m2 = 0.0, 0.0
            return
        mean = sum(self.values) / n
        m2 = sum((v - mean) ** 2 for v in self.values)
        self._mean, self._m2 = mean, m2

    @property
    def mean(self) -> float:
        return self._mean

    @property
    def stddev(self) -> float:
        n = len(self.values)
        if n < 2:
            return 0.0
        return math.sqrt(self._m2 / (n - 1))

    @property
    def count(self) -> int:
        return len(self.values)

    def zscore(self, value: float) -> float | None:
        """Return z-score for `value`; None if stddev is zero or window too small."""
        if self.count < 10 or self.stddev == 0:
            return None
        return (value - self._mean) / self.stddev


class ZScoreDetector:
    """Per-ticker z-score detector across one or more numeric metrics.

    Usage:
        detector = ZScoreDetector(threshold=4.0, capacity=300)
        result = detector.observe("AAPL", "quantity", 1500.0)
        if result is not None:
            # alert!
            ...
    """

    def __init__(self, *, threshold: float = 4.0, capacity: int = 300):
        self.threshold = threshold
        self.capacity = capacity
        self._stats: dict[tuple[str, str], _RollingStats] = {}

    def observe(self, ticker: str, metric: str, value: float) -> dict | None:
        """Push a new observation; return alert dict if z-score exceeds threshold."""
        key = (ticker, metric)
        stats = self._stats.setdefault(key, _RollingStats(self.capacity))
        z = stats.zscore(value)
        stats.push(value)

        if z is None or abs(z) < self.threshold:
            return None

        return {
            "ticker": ticker,
            "metric": metric,
            "observed_value": value,
            "score": round(z, 3),
            "rolling_mean": round(stats.mean, 3),
            "rolling_stddev": round(stats.stddev, 3),
            "rolling_count": stats.count,
        }
