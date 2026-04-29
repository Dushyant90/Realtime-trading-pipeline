"""Synthetic event generators.

Each generator produces dict payloads ready to be serialized via Avro
and produced to Kafka. Distributions are intentionally varied so
downstream anomaly detection has signal to find:

- ~99% of events are within normal distributional bounds
- ~1% are intentionally anomalous (volume spikes, off-market borrow rates)
"""
from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone
from typing import Any

from producer.app.reference import (
    BASELINE_BORROW_RATES_BPS,
    COUNTERPARTIES,
    TICKERS,
    VENUES,
    baseline_rate_for,
)


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def generate_trade(
    rng: random.Random,
    *,
    inject_anomaly: bool = False,
) -> dict[str, Any]:
    """Generate a single trade event.

    If inject_anomaly=True, produces an outlier trade (large quantity or
    off-market price) — used to verify the anomaly detector end-to-end.
    """
    ticker = rng.choice(TICKERS)
    side = rng.choice(["BUY", "SELL"])

    # Price baseline by ticker (rough, deterministic for a given ticker)
    price = round(20 + (hash(ticker) % 400) + rng.gauss(0, 3), 2)
    if price < 1.0:
        price = 1.0

    # Quantity: log-normal-ish distribution
    base_quantity = int(abs(rng.gauss(500, 1500)))
    quantity = max(1, base_quantity)

    if inject_anomaly:
        # 100x typical quantity OR 5x typical price = clear outlier
        if rng.random() < 0.5:
            quantity = quantity * rng.randint(50, 200)
        else:
            price = price * rng.uniform(3.0, 8.0)

    return {
        "trade_id": str(uuid.uuid4()),
        "event_ts": _now_ms(),
        "ticker": ticker,
        "side": side,
        "quantity": quantity,
        "price": price,
        "counterparty_id": rng.choice(COUNTERPARTIES),
        "venue": rng.choice(VENUES),
    }


def generate_loan(
    rng: random.Random,
    *,
    inject_anomaly: bool = False,
) -> dict[str, Any]:
    """Generate a securities lending loan event."""
    ticker = rng.choice(TICKERS)
    base_rate = baseline_rate_for(ticker)
    rate = max(1.0, rng.gauss(base_rate, base_rate * 0.10))

    if inject_anomaly:
        # Off-market rate: 5-10x baseline
        rate = base_rate * rng.uniform(5.0, 10.0)

    quantity = max(100, int(abs(rng.gauss(5_000, 10_000))))
    tenor = rng.choice([0, 1, 7, 30, 90])  # 0 = open-term

    return {
        "loan_id": str(uuid.uuid4()),
        "event_ts": _now_ms(),
        "ticker": ticker,
        "quantity": quantity,
        "borrow_rate_bps": round(rate, 2),
        "lender_id": rng.choice(COUNTERPARTIES),
        "borrower_id": rng.choice(COUNTERPARTIES),
        "tenor_days": tenor,
    }


def generate_borrow_rate(rng: random.Random) -> dict[str, Any]:
    """Generate a market borrow-rate update for a ticker.

    The compacted topic only keeps the latest rate per ticker, so producing
    these continuously gives the streaming join the latest baseline.
    """
    ticker = rng.choice(list(BASELINE_BORROW_RATES_BPS.keys()) + TICKERS[:30])
    base = baseline_rate_for(ticker)
    drift = rng.gauss(0, base * 0.05)
    mid = max(1.0, base + drift)
    spread = mid * 0.02

    return {
        "ticker": ticker,
        "event_ts": _now_ms(),
        "mid_rate_bps": round(mid, 2),
        "bid_bps": round(mid - spread, 2),
        "ask_bps": round(mid + spread, 2),
    }
