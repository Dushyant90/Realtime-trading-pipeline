"""Tests for the synthetic event generators."""
from __future__ import annotations

import random

from producer.app.generators import (
    generate_borrow_rate,
    generate_loan,
    generate_trade,
)
from producer.app.reference import COUNTERPARTIES, TICKERS, VENUES, baseline_rate_for


class TestGenerateTrade:
    def test_normal_trade_has_required_fields(self):
        rng = random.Random(42)
        trade = generate_trade(rng)
        for field in ("trade_id", "event_ts", "ticker", "side", "quantity",
                      "price", "counterparty_id", "venue"):
            assert field in trade

    def test_trade_values_in_expected_ranges(self):
        rng = random.Random(0)
        for _ in range(100):
            trade = generate_trade(rng)
            assert trade["ticker"] in TICKERS
            assert trade["side"] in ("BUY", "SELL")
            assert trade["venue"] in VENUES
            assert trade["counterparty_id"] in COUNTERPARTIES
            assert trade["quantity"] >= 1
            assert trade["price"] > 0

    def test_anomaly_produces_outlier(self):
        rng = random.Random(0)
        normal_trades = [generate_trade(rng) for _ in range(100)]
        normal_max_qty = max(t["quantity"] for t in normal_trades)
        normal_max_px = max(t["price"] for t in normal_trades)

        # Generate enough anomalies that at least one must exceed normal max.
        rng = random.Random(1)
        anomaly_trades = [generate_trade(rng, inject_anomaly=True) for _ in range(50)]
        max_anomaly_qty = max(t["quantity"] for t in anomaly_trades)
        max_anomaly_px = max(t["price"] for t in anomaly_trades)

        # At least one anomaly must beat one of the normal extremes.
        assert max_anomaly_qty > normal_max_qty or max_anomaly_px > normal_max_px

    def test_deterministic_with_fixed_seed(self):
        a = [generate_trade(random.Random(7)) for _ in range(5)]
        b = [generate_trade(random.Random(7)) for _ in range(5)]
        # event_ts varies (wall clock); compare other fields.
        for x, y in zip(a, b):
            assert x["ticker"] == y["ticker"]
            assert x["side"] == y["side"]
            assert x["quantity"] == y["quantity"]


class TestGenerateLoan:
    def test_loan_required_fields(self):
        rng = random.Random(42)
        loan = generate_loan(rng)
        for field in ("loan_id", "event_ts", "ticker", "quantity",
                      "borrow_rate_bps", "lender_id", "borrower_id", "tenor_days"):
            assert field in loan

    def test_anomaly_loan_has_extreme_rate(self):
        rng = random.Random(0)
        normal_rates = [generate_loan(rng)["borrow_rate_bps"] for _ in range(200)]
        anomaly_rates = [
            generate_loan(rng, inject_anomaly=True)["borrow_rate_bps"]
            for _ in range(20)
        ]
        # Anomaly rates should be substantially higher on average.
        assert max(anomaly_rates) > max(normal_rates)


class TestGenerateBorrowRate:
    def test_bid_below_mid_below_ask(self):
        rng = random.Random(0)
        for _ in range(50):
            rate = generate_borrow_rate(rng)
            assert rate["bid_bps"] <= rate["mid_rate_bps"] <= rate["ask_bps"]


class TestReference:
    def test_baseline_rate_for_unknown_ticker_returns_default(self):
        assert baseline_rate_for("XYZ_NONEXISTENT") == 60.0

    def test_baseline_rate_for_known_ticker(self):
        assert baseline_rate_for("AAPL") == 35.0

    def test_counterparties_unique(self):
        assert len(COUNTERPARTIES) == len(set(COUNTERPARTIES))
