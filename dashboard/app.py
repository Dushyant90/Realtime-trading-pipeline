"""Live operations dashboard for the real-time trading pipeline.

Connects directly to Postgres to render auto-refreshing panels:
  - Alerts feed (most recent, filterable by severity)
  - Per-ticker volume + VWAP charts (trailing 30 minutes)
  - DQ violations panel
  - Top-N risk tickers

Refresh interval: 3 seconds. For production this should migrate to a
WebSocket-driven React client; Streamlit polling is fine for ops/internal
use.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text


DATABASE_URL = os.environ.get(
    "DATABASE_URL_SYNC",
    "postgresql+psycopg2://trading:trading@postgres:5432/trading",
)
REFRESH_INTERVAL_SEC = int(os.environ.get("DASHBOARD_REFRESH_SEC", "3"))


@st.cache_resource
def get_engine():
    return create_engine(DATABASE_URL, pool_pre_ping=True)


@st.cache_data(ttl=REFRESH_INTERVAL_SEC)
def fetch_alerts(limit: int = 50) -> pd.DataFrame:
    sql = """
        SELECT detected_at, source, severity, ticker, metric,
               observed_value, score
        FROM streaming.alerts
        ORDER BY detected_at DESC
        LIMIT :limit
    """
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params={"limit": limit})


@st.cache_data(ttl=REFRESH_INTERVAL_SEC)
def fetch_aggregates_recent(minutes: int = 30) -> pd.DataFrame:
    sql = """
        SELECT window_start, ticker, trade_count, total_volume, vwap
        FROM streaming.aggregates_1m
        WHERE window_start > now() - (:minutes * interval '1 minute')
        ORDER BY window_start
    """
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params={"minutes": minutes})


@st.cache_data(ttl=REFRESH_INTERVAL_SEC)
def fetch_dq_violations(limit: int = 25) -> pd.DataFrame:
    sql = """
        SELECT detected_at, check_name, topic, severity, observed
        FROM streaming.dq_violations
        ORDER BY detected_at DESC
        LIMIT :limit
    """
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params={"limit": limit})


def _severity_emoji(s: str) -> str:
    return {"CRITICAL": "🔴", "HIGH": "🟠", "MEDIUM": "🟡", "LOW": "🟢"}.get(s, "⚪")


def main() -> None:
    st.set_page_config(
        page_title="Trading Risk Dashboard",
        page_icon="📈",
        layout="wide",
    )
    st.title("📈 Real-Time Trading Risk Dashboard")
    st.caption(f"Auto-refresh every {REFRESH_INTERVAL_SEC}s · {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")

    # --- Top metrics row ---
    col1, col2, col3, col4 = st.columns(4)
    try:
        alerts_df = fetch_alerts(limit=500)
        agg_df = fetch_aggregates_recent(minutes=30)
        dq_df = fetch_dq_violations(limit=100)
    except Exception as e:
        st.error(f"Database not reachable: {e}")
        st.stop()

    last_15m = datetime.now(timezone.utc) - timedelta(minutes=15)
    recent_alerts = alerts_df[pd.to_datetime(alerts_df["detected_at"], utc=True) > last_15m] \
        if not alerts_df.empty else alerts_df

    col1.metric("Alerts (15m)", len(recent_alerts))
    col2.metric(
        "Critical",
        int((recent_alerts["severity"] == "CRITICAL").sum()) if not recent_alerts.empty else 0,
    )
    col3.metric(
        "Active tickers (30m)",
        agg_df["ticker"].nunique() if not agg_df.empty else 0,
    )
    col4.metric("DQ violations", len(dq_df))

    st.divider()

    left, right = st.columns([2, 1])

    with left:
        st.subheader("Volume by Ticker (last 30 min)")
        if agg_df.empty:
            st.info("No aggregates yet — wait for streaming to land data.")
        else:
            top_tickers = (
                agg_df.groupby("ticker")["total_volume"].sum()
                .nlargest(10).index.tolist()
            )
            chart_df = agg_df[agg_df["ticker"].isin(top_tickers)]
            pivot = chart_df.pivot_table(
                index="window_start", columns="ticker",
                values="total_volume", aggfunc="sum",
            ).fillna(0)
            st.line_chart(pivot)

    with right:
        st.subheader("🚨 Live Alerts")
        if recent_alerts.empty:
            st.success("No alerts in the last 15 minutes.")
        else:
            for _, row in recent_alerts.head(10).iterrows():
                severity_icon = _severity_emoji(row["severity"])
                ts = pd.to_datetime(row["detected_at"]).strftime("%H:%M:%S")
                st.markdown(
                    f"{severity_icon} **{row['ticker']}** · {row['source']} · "
                    f"`{row['metric']}` · score=`{row['score']:.2f}` · _{ts}_"
                )

    st.divider()
    st.subheader("Recent DQ violations")
    if dq_df.empty:
        st.success("No DQ violations.")
    else:
        st.dataframe(dq_df, use_container_width=True, hide_index=True)

    # Trigger a rerun after the refresh interval
    st.empty()
    import time as _t
    _t.sleep(REFRESH_INTERVAL_SEC)
    st.rerun()


if __name__ == "__main__":
    main()
