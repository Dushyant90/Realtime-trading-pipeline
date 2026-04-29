"""Unit tests for streaming logic that can run without a Spark session.

The Spark jobs themselves are tested via integration tests (separate file).
This module covers pure-Python helpers and a few logical invariants we can
assert via parametric tests.
"""
from __future__ import annotations

import pytest


def vwap(prices: list[float], quantities: list[int]) -> float:
    """Pure-Python reference VWAP for testing the streaming job's logic."""
    if not prices:
        return 0.0
    total_notional = sum(p * q for p, q in zip(prices, quantities))
    total_volume = sum(quantities)
    if total_volume == 0:
        return 0.0
    return total_notional / total_volume


class TestVWAP:
    def test_simple_vwap(self):
        # Two trades: 100 @ $10 and 200 @ $11
        # Notional = 1000 + 2200 = 3200, Volume = 300
        # VWAP = 3200 / 300 = 10.6667
        assert vwap([10.0, 11.0], [100, 200]) == pytest.approx(10.6667, rel=1e-3)

    def test_empty(self):
        assert vwap([], []) == 0.0

    def test_zero_volume_returns_zero(self):
        assert vwap([10.0, 11.0], [0, 0]) == 0.0


def deviation_pct(executed: float, mid: float) -> float | None:
    if mid is None or mid == 0:
        return None
    return (executed - mid) / mid * 100


class TestDeviationPct:
    @pytest.mark.parametrize("executed,mid,expected", [
        (110.0, 100.0, 10.0),       # 10% above
        (50.0, 100.0, -50.0),       # 50% below
        (100.0, 100.0, 0.0),        # at market
        (1000.0, 100.0, 900.0),     # extreme deviation (would trigger alert)
    ])
    def test_basic_deviations(self, executed, mid, expected):
        assert deviation_pct(executed, mid) == pytest.approx(expected, rel=1e-6)

    def test_none_mid_returns_none(self):
        assert deviation_pct(100.0, None) is None  # type: ignore[arg-type]

    def test_zero_mid_returns_none(self):
        assert deviation_pct(100.0, 0.0) is None
