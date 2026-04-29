# Architecture

## Design principles

1. **Streaming-native by default.** Every component reads from and/or writes to Kafka. The Postgres OLAP store is an indexed materialized view over the streaming output, never a source of truth.
2. **Schema is a contract.** Every event passes through a registered Avro schema. Schema evolution is governed by Confluent Schema Registry compatibility modes, not by ad-hoc producer changes.
3. **Watermarks bound state.** Every stateful streaming operation (windowed aggregation, stream-stream join) has explicit watermarks. Unbounded state is treated as a bug.
4. **DQ is in-band, not post-hoc.** Streaming DQ checks run alongside the data path, with their own dedicated `dq.violations` topic. A failed check does not silently drop the event — it produces an auditable record.
5. **Idempotency end-to-end.** Producers use `enable.idempotence=true`. Spark uses checkpointed streaming queries. The Postgres writer uses `INSERT … ON CONFLICT DO UPDATE` for upserts.

## Component decisions

### Message bus: Kafka
- **Why Kafka:** the dominant streaming substrate, ubiquitous in financial services. Compaction support is critical for the borrow-rate stream (we want the latest rate per ticker, not full history).
- **Why not Kinesis locally:** harder to run authentically in Docker; the production path (AWS MSK) has near-identical semantics.
- **Topics provisioned:**
  - `trades.raw` (12 partitions, retention 24h)
  - `loans.raw` (6 partitions, retention 24h)
  - `market.borrow_rates` (3 partitions, **compacted**)
  - `trades.enriched` (12 partitions, retention 24h)
  - `aggregates.windowed` (3 partitions, retention 7d)
  - `alerts` (3 partitions, retention 30d)
  - `dq.violations` (3 partitions, retention 30d)

### Stream processing: Spark Structured Streaming
- **Why Spark:** mature, well-documented, scales to EMR/EMR Serverless without code changes. Strong stateful streaming primitives (windowing, watermarks, stream-stream joins).
- **Why not Flink:** Flink offers lower latency, but operational complexity is higher and the team's existing Spark expertise applies.
- **Trade-off:** Spark's micro-batch model means latency is bounded by the trigger interval (configured to 1 second). For sub-100ms requirements, the roadmap notes a Flink migration path.

### Schema registry: Confluent Schema Registry
- **Why a registry at all:** without one, schema changes become tribal knowledge and break consumers in production.
- **Compatibility mode: `BACKWARD`** — new schema versions can read data written by old schemas. This means consumers can be deployed before producers, which is the safer ordering for breaking changes.

### OLAP store: Postgres
- **Why Postgres for streaming output:** an OLAP store is needed for the API's point lookups and the dashboard's aggregations. Postgres is portable, runs in Docker, and the production migration path to RDS/Aurora is trivial.
- **Materialization strategy:** the streaming job writes both at the raw event grain (audit trail) and at the aggregate grain (1-min, 5-min windows). The dashboard reads only aggregates; the API can read either.

### Anomaly detection: hybrid statistical + ML
- **Why hybrid:** z-score is interpretable and fast — operations engineers can reason about *why* an alert fired. Isolation Forest catches multivariate patterns z-score misses but is harder to explain.
- **Both write to the same `alerts` topic** with a `source` field distinguishing them. Operators can filter the dashboard accordingly.

### API + dashboard
- **FastAPI** for the API layer: native async support pairs well with database I/O, automatic OpenAPI docs, type hints throughout.
- **Streamlit** for the dashboard: gets a working real-time UI in <300 lines of Python. For production, a roadmap item migrates this to a proper React + WebSocket client.

## Data model

### Streaming events (Kafka, Avro)

#### `trades.raw`
| Field | Type | Notes |
|-------|------|-------|
| `trade_id` | string (UUID) | Idempotency key |
| `event_ts` | timestamp-millis | Producer-side event time |
| `ticker` | string | NYSE/NASDAQ symbol |
| `side` | enum (`BUY`/`SELL`) | |
| `quantity` | int | Shares |
| `price` | double | USD |
| `counterparty_id` | string | Internal counterparty identifier |
| `venue` | string | `NYSE`, `NASDAQ`, `IEX`, `OTC` |

#### `loans.raw` (securities lending)
| Field | Type | Notes |
|-------|------|-------|
| `loan_id` | string (UUID) | Idempotency key |
| `event_ts` | timestamp-millis | |
| `ticker` | string | |
| `quantity` | int | Shares borrowed |
| `borrow_rate_bps` | double | Basis points |
| `lender_id` | string | |
| `borrower_id` | string | |
| `tenor_days` | int | Open-term loans encoded as 0 |

#### `market.borrow_rates` (compacted)
| Field | Type | Notes |
|-------|------|-------|
| `ticker` | string | Compaction key |
| `event_ts` | timestamp-millis | |
| `mid_rate_bps` | double | Market mid borrow rate |
| `bid_bps` | double | |
| `ask_bps` | double | |

### OLAP tables (Postgres)

- `streaming.trades_raw` — full trade audit log (partitioned by `event_ts::date`)
- `streaming.aggregates_1m` — per-ticker 1-minute tumbling window aggregates
- `streaming.aggregates_5m` — per-ticker 5-minute tumbling window aggregates
- `streaming.alerts` — anomaly detection output
- `streaming.dq_violations` — DQ check failures
- `streaming.borrow_rates_latest` — last-known borrow rate per ticker (upserted)

## What's deliberately not in scope

- **Real market data.** The synthetic generator produces realistic-shape events, not real prices. No real trading data flows through the system.
- **Order management or execution.** This is a *risk monitoring* platform, not an OMS or execution engine.
- **Production-grade auth.** The API is unauthenticated for local development. Production would add OAuth2 / mTLS + an API gateway.
- **Disaster recovery / multi-region.** Out of scope for a public reference. A production design would add cross-region MSK replication via MirrorMaker 2.
