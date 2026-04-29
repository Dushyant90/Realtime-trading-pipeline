"""Reference data for synthetic event generation.

Tickers, counterparty IDs, and venues are drawn from these pools to keep
synthetic events distributionally realistic. None of this data is real
market data — it's generated for portfolio/educational purposes only.
"""
from __future__ import annotations

from typing import Final

# Liquid US equities — used for distribution shape only
TICKERS: Final[list[str]] = [
    "AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA", "AVGO", "ORCL", "ADBE",
    "CRM", "CSCO", "INTC", "AMD", "QCOM", "TXN", "INTU", "IBM", "NOW", "PYPL",
    "JPM", "BAC", "WFC", "GS", "MS", "C", "BLK", "AXP", "USB", "PNC",
    "JNJ", "PFE", "ABBV", "MRK", "TMO", "ABT", "LLY", "DHR", "BMY", "AMGN",
    "WMT", "HD", "COST", "TGT", "LOW", "MCD", "SBUX", "NKE", "DIS", "UBER",
    "XOM", "CVX", "COP", "SLB", "EOG", "OXY",
    "BA", "CAT", "DE", "GE", "HON", "MMM", "RTX", "LMT", "UPS", "FDX",
]

VENUES: Final[list[str]] = ["NYSE", "NASDAQ", "IEX", "OTC", "DARK"]

# Counterparty IDs follow a "BANK###" / "FUND###" / "BROKER###" convention.
# 200 distinct counterparties produces realistic concentration patterns.
def generate_counterparties(n: int = 200) -> list[str]:
    """Generate stable counterparty identifiers."""
    prefixes = ["BANK", "FUND", "BROKER", "PROP", "PB"]
    return [f"{prefixes[i % len(prefixes)]}{i:04d}" for i in range(n)]


COUNTERPARTIES: Final[list[str]] = generate_counterparties()

# Per-ticker baseline borrow rates (bps) — used to seed market.borrow_rates
# stream and to detect deviations. Hard-to-borrow tickers have higher rates.
BASELINE_BORROW_RATES_BPS: Final[dict[str, float]] = {
    # Large-cap, easy-to-borrow: 25-50 bps
    "AAPL": 35.0, "MSFT": 30.0, "GOOGL": 35.0, "AMZN": 40.0, "JPM": 25.0,
    "WMT": 25.0, "JNJ": 25.0, "XOM": 30.0,
    # Mid-tier: 75-150 bps
    "TSLA": 125.0, "NVDA": 95.0, "META": 85.0, "AMD": 110.0,
    # Hard-to-borrow / specials: 250+ bps (these are anomaly-prone)
    "NOW": 350.0,
}


def baseline_rate_for(ticker: str) -> float:
    """Return baseline borrow rate; default for tickers not explicitly mapped."""
    return BASELINE_BORROW_RATES_BPS.get(ticker, 60.0)
