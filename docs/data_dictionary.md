# Data Dictionary

Reference for every column in the Postgres OLAP schema (`streaming.*`).

## `streaming.trades_raw`

Full audit trail of every processed trade. One row per dispensed trade.

| Column | Type | Description |
|--------|------|-------------|
| `trade_id` | `varchar(36)` | UUID surrogate / idempotency key |
| `event_ts` | `timestamptz` | Producer-side event time |
| `ticker` | `varchar(10)` | Equity symbol |
| `side` | `varchar(4)` | `BUY` or `SELL` |
| `quantity` | `int` | Shares |
| `price` | `double precision` | Execution price (USD) |
| `notional` | `double precision` | `price × quantity` |
| `size_band` | `varchar(20)` | `RETAIL` / `INSTITUTIONAL` / `BLOCK` / `MEGA_BLOCK` |
| `counterparty_id` | `varchar(20)` | Counterparty identifier |
| `venue` | `varchar(10)` | `NYSE` / `NASDAQ` / `IEX` / `OTC` / `DARK` |
| `processed_ts` | `timestamptz` | Spark processing time |

## `streaming.aggregates_1m` / `streaming.aggregates_5m`

Tumbling-window aggregates per ticker. Composite primary key: `(ticker, window_start)`.

| Column | Type | Description |
|--------|------|-------------|
| `window_start` | `timestamptz` | Window start (event-time) |
| `window_end` | `timestamptz` | Window end (event-time) |
| `window_duration` | `varchar(20)` | `1 minute` or `5 minutes` |
| `ticker` | `varchar(10)` | Equity symbol |
| `trade_count` | `bigint` | Number of trades in window |
| `total_volume` | `bigint` | Sum of `quantity` |
| `total_notional` | `double precision` | Sum of `notional` |
| `vwap` | `double precision` | Volume-weighted average price |

## `streaming.alerts`

Anomaly detection output.

| Column | Type | Description |
|--------|------|-------------|
| `alert_id` | `varchar(36)` | UUID |
| `detected_at` | `timestamptz` | Detection time |
| `source` | `varchar(20)` | `ZSCORE` or `ISOLATION_FOREST` |
| `severity` | `varchar(10)` | `LOW` / `MEDIUM` / `HIGH` / `CRITICAL` |
| `ticker` | `varchar(10)` | Symbol the alert applies to |
| `subject_id` | `varchar(36)` | `trade_id`, `loan_id`, or window key |
| `metric` | `varchar(50)` | Which metric triggered (e.g., `quantity_zscore`) |
| `observed_value` | `double precision` | Value that triggered the alert |
| `score` | `double precision` | z-score, anomaly score, or deviation pct |
| `expected_low` | `double precision` | Lower bound of expected range (nullable) |
| `expected_high` | `double precision` | Upper bound of expected range (nullable) |
| `context_json` | `jsonb` | Arbitrary key-value context |

## `streaming.dq_violations`

Streaming DQ check failures.

| Column | Type | Description |
|--------|------|-------------|
| `violation_id` | `varchar(36)` | UUID |
| `detected_at` | `timestamptz` | Detection time |
| `check_name` | `varchar(100)` | E.g., `NotNullField[ticker]` |
| `topic` | `varchar(50)` | Source Kafka topic |
| `partition` | `int` | Kafka partition |
| `severity` | `varchar(10)` | `WARN` or `ERROR` |
| `observed` | `text` | JSON-encoded observed value |
| `expected` | `text` | JSON-encoded expected value/range |
| `sample_payload` | `text` | Optional serialized offending event |

## `streaming.loans_with_market_context`

Output of the watermarked stream-stream join between loan events and market borrow rates.

| Column | Type | Description |
|--------|------|-------------|
| `loan_id` | `varchar(36)` | Source loan event ID |
| `event_ts` | `timestamptz` | Loan event time |
| `ticker` | `varchar(10)` | Symbol |
| `quantity` | `int` | Shares borrowed |
| `executed_rate_bps` | `double precision` | Loan's actual borrow rate |
| `mid_rate_bps` | `double precision` | Market mid rate at execution time (nullable when join missed) |
| `bid_bps`, `ask_bps` | `double precision` | Market bid/ask at execution time |
| `rate_deviation_bps` | `double precision` | Executed minus mid |
| `deviation_pct` | `double precision` | Deviation as a percentage of mid |
| `lender_id` | `varchar(20)` | Lender counterparty |
| `borrower_id` | `varchar(20)` | Borrower counterparty |
| `tenor_days` | `int` | Loan tenor; 0 = open-term |

## `streaming.borrow_rates_latest`

Single most recent borrow rate per ticker (upserted from the compacted `market.borrow_rates` topic).

| Column | Type | Description |
|--------|------|-------------|
| `ticker` | `varchar(10)` | Primary key |
| `event_ts` | `timestamptz` | Source event time |
| `mid_rate_bps`, `bid_bps`, `ask_bps` | `double precision` | Rates |
| `updated_at` | `timestamptz` | When the row was last upserted |
