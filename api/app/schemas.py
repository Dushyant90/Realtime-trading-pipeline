"""Pydantic response schemas for the API."""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class Alert(BaseModel):
    alert_id: str
    detected_at: datetime
    source: str = Field(..., description="ZSCORE or ISOLATION_FOREST")
    severity: str = Field(..., description="LOW / MEDIUM / HIGH / CRITICAL")
    ticker: str
    subject_id: str
    metric: str
    observed_value: float
    score: float


class AggregateRow(BaseModel):
    window_start: datetime
    window_end: datetime
    window_duration: str
    ticker: str
    trade_count: int
    total_volume: int
    total_notional: float
    vwap: float


class TickerRiskSummary(BaseModel):
    ticker: str
    most_recent_window_start: Optional[datetime]
    trade_count_5m: int
    total_volume_5m: int
    vwap_5m: Optional[float]
    open_alert_count: int
    highest_alert_severity: Optional[str]


class HealthCheck(BaseModel):
    status: str
    db_reachable: bool
    timestamp: datetime
