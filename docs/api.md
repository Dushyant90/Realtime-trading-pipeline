# API Reference

The FastAPI service runs at `http://localhost:8000`. Interactive Swagger UI is at `http://localhost:8000/docs`. This document covers the endpoint contracts at a higher level.

## `GET /healthz`

Liveness + readiness probe. Returns 200 always; the body indicates whether downstream dependencies are healthy.

**Response**
```json
{
  "status": "ok",
  "db_reachable": true,
  "timestamp": "2026-04-29T12:34:56Z"
}
```

## `GET /alerts`

Most recent anomaly alerts. Filterable.

**Query parameters**
| Name | Type | Default | Description |
|------|------|---------|-------------|
| `ticker` | string | — | Filter to a single ticker (case-insensitive) |
| `severity` | string | — | `LOW` / `MEDIUM` / `HIGH` / `CRITICAL` |
| `source` | string | — | `ZSCORE` / `ISOLATION_FOREST` |
| `limit` | int | 100 | 1–1000 |

**Response (truncated)**
```json
[
  {
    "alert_id": "8e0...",
    "detected_at": "2026-04-29T12:34:50Z",
    "source": "ZSCORE",
    "severity": "HIGH",
    "ticker": "TSLA",
    "subject_id": "trade-uuid",
    "metric": "quantity_zscore",
    "observed_value": 25000,
    "score": 6.42
  }
]
```

## `GET /aggregates/{ticker}`

Recent windowed aggregates for a ticker.

**Path**
- `ticker` — symbol (case-insensitive; uppercased server-side)

**Query parameters**
| Name | Type | Default | Description |
|------|------|---------|-------------|
| `window` | string | `1m` | Either `1m` or `5m` |
| `limit` | int | 50 | 1–500 |

**Response (truncated)**
```json
[
  {
    "window_start": "2026-04-29T12:33:00Z",
    "window_end": "2026-04-29T12:34:00Z",
    "window_duration": "1 minute",
    "ticker": "AAPL",
    "trade_count": 120,
    "total_volume": 145000,
    "total_notional": 21825000.50,
    "vwap": 150.52
  }
]
```

**Errors**
- `404` — no aggregates exist for the ticker

## `GET /risk/{ticker}`

Combined risk view: latest 5-minute aggregate plus open-alert summary for the trailing 15 minutes.

**Response**
```json
{
  "ticker": "AAPL",
  "most_recent_window_start": "2026-04-29T12:30:00Z",
  "trade_count_5m": 540,
  "total_volume_5m": 712000,
  "vwap_5m": 150.48,
  "open_alert_count": 2,
  "highest_alert_severity": "HIGH"
}
```

## Authentication

The local development API is unauthenticated. For production deployment, the recommended pattern is:

- API gateway in front (AWS ALB or Kong)
- mTLS for service-to-service traffic
- OAuth2 client-credentials for human-facing access
- Per-route rate limiting tied to client identity

These layers belong outside the application — the API itself does not implement them, and that is intentional.
