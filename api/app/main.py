"""FastAPI app: exposes alerts and aggregates via REST."""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, AsyncIterator

import structlog
from fastapi import Depends, FastAPI, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from api.app import db
from api.app.schemas import Alert, AggregateRow, HealthCheck, TickerRiskSummary

structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
        structlog.processors.JSONRenderer(),
    ]
)
log = structlog.get_logger()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    log.info("api_startup")
    yield
    await db.shutdown()
    log.info("api_shutdown")


app = FastAPI(
    title="Real-Time Trading Pipeline API",
    version="0.1.0",
    description=(
        "REST API exposing alerts and aggregates from the streaming pipeline. "
        "Backed by a Postgres OLAP store maintained by Spark Structured Streaming."
    ),
    lifespan=lifespan,
)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with db.session() as s:
        yield s


SessionDep = Annotated[AsyncSession, Depends(get_session)]


@app.get("/healthz", response_model=HealthCheck, tags=["meta"])
async def healthz() -> HealthCheck:
    return HealthCheck(
        status="ok",
        db_reachable=await db.ping(),
        timestamp=datetime.now(timezone.utc),
    )


@app.get("/alerts", response_model=list[Alert], tags=["alerts"])
async def list_alerts(
    s: SessionDep,
    ticker: str | None = Query(None, description="Filter by ticker symbol"),
    severity: str | None = Query(None, description="LOW / MEDIUM / HIGH / CRITICAL"),
    source: str | None = Query(None, description="ZSCORE or ISOLATION_FOREST"),
    limit: int = Query(100, ge=1, le=1000),
) -> list[Alert]:
    """Return the most recent alerts, optionally filtered."""
    sql = """
        SELECT alert_id, detected_at, source, severity, ticker,
               subject_id, metric, observed_value, score
        FROM streaming.alerts
        WHERE 1=1
    """
    params: dict[str, object] = {"limit": limit}
    if ticker:
        sql += " AND ticker = :ticker"
        params["ticker"] = ticker.upper()
    if severity:
        sql += " AND severity = :severity"
        params["severity"] = severity.upper()
    if source:
        sql += " AND source = :source"
        params["source"] = source.upper()
    sql += " ORDER BY detected_at DESC LIMIT :limit"

    result = await s.execute(text(sql), params)
    rows = result.mappings().all()
    return [Alert(**dict(r)) for r in rows]


@app.get("/aggregates/{ticker}", response_model=list[AggregateRow], tags=["aggregates"])
async def aggregates_for_ticker(
    ticker: str,
    s: SessionDep,
    window: str = Query("1m", pattern="^(1m|5m)$"),
    limit: int = Query(50, ge=1, le=500),
) -> list[AggregateRow]:
    """Return the most recent windowed aggregates for a ticker."""
    table = "streaming.aggregates_1m" if window == "1m" else "streaming.aggregates_5m"
    sql = f"""
        SELECT window_start, window_end, window_duration, ticker,
               trade_count, total_volume, total_notional, vwap
        FROM {table}
        WHERE ticker = :ticker
        ORDER BY window_start DESC
        LIMIT :limit
    """
    result = await s.execute(text(sql), {"ticker": ticker.upper(), "limit": limit})
    rows = result.mappings().all()
    if not rows:
        raise HTTPException(status_code=404, detail=f"No aggregates found for {ticker}")
    return [AggregateRow(**dict(r)) for r in rows]


@app.get("/risk/{ticker}", response_model=TickerRiskSummary, tags=["risk"])
async def ticker_risk_summary(ticker: str, s: SessionDep) -> TickerRiskSummary:
    """Combined risk view: latest aggregate + open alert count and severity."""
    ticker_u = ticker.upper()
    agg_sql = """
        SELECT window_start, trade_count, total_volume, vwap
        FROM streaming.aggregates_5m
        WHERE ticker = :ticker
        ORDER BY window_start DESC
        LIMIT 1
    """
    agg = (await s.execute(text(agg_sql), {"ticker": ticker_u})).mappings().first()

    alert_sql = """
        SELECT count(*) AS cnt,
               max(CASE severity
                     WHEN 'CRITICAL' THEN 4
                     WHEN 'HIGH' THEN 3
                     WHEN 'MEDIUM' THEN 2
                     WHEN 'LOW' THEN 1
                     ELSE 0 END) AS max_sev
        FROM streaming.alerts
        WHERE ticker = :ticker
          AND detected_at > now() - interval '15 minutes'
    """
    alert_row = (await s.execute(text(alert_sql), {"ticker": ticker_u})).mappings().first()
    sev_map = {4: "CRITICAL", 3: "HIGH", 2: "MEDIUM", 1: "LOW", 0: None}

    return TickerRiskSummary(
        ticker=ticker_u,
        most_recent_window_start=agg["window_start"] if agg else None,
        trade_count_5m=int(agg["trade_count"]) if agg else 0,
        total_volume_5m=int(agg["total_volume"]) if agg else 0,
        vwap_5m=float(agg["vwap"]) if agg and agg["vwap"] is not None else None,
        open_alert_count=int(alert_row["cnt"]) if alert_row else 0,
        highest_alert_severity=sev_map.get(int(alert_row["max_sev"] or 0)) if alert_row else None,
    )
