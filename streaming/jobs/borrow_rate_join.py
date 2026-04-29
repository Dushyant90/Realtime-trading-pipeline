"""Streaming job: borrow-rate stream-stream join.

The killer streaming pattern in this repo: joining the loan event stream
against the market borrow-rate stream within a 30-second event-time
tolerance, with watermarks on BOTH sides bounding state size.

The output answers the question: "Was this loan executed at an off-market
borrow rate at the time of execution?" — a real risk signal.

Joined output writes to:
  - Postgres: streaming.loans_with_market_context (audit + analytics)
  - Kafka: alerts (when deviation exceeds threshold)

Key design points:
  - Both streams carry watermarks (60s for loans, 30s for rates).
  - Join condition is event-time bounded: loan event_ts must be within
    [rate_event_ts - 30s, rate_event_ts + 30s].
  - When no rate is available within the window, loan is emitted with
    null market context (LEFT-OUTER join semantics in Spark with
    appropriate handling).
"""
from __future__ import annotations

import logging
import os

from pyspark.sql.functions import (
    abs as _abs,
    col,
    expr,
    lit,
    struct,
    to_json,
    when,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from streaming.common import (
    checkpoint_for,
    deserialize_avro,
    get_spark,
    jdbc_password,
    jdbc_url,
    jdbc_user,
    kafka_source,
    load_schema,
    postgres_writer,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)


def main() -> None:
    spark = get_spark("borrow_rate_join")
    spark.sparkContext.setLogLevel("WARN")

    loan_schema = load_schema("loan.avsc")
    rate_schema = load_schema("borrow_rate.avsc")

    loans_raw = kafka_source(spark, "loans.raw")
    rates_raw = kafka_source(spark, "market.borrow_rates")

    loans = (
        deserialize_avro(loans_raw, loan_schema)
        .withColumn("loan_event_time", (col("event_ts") / 1000).cast("timestamp"))
        .withWatermark("loan_event_time", "60 seconds")
        .selectExpr(
            "loan_id", "loan_event_time", "ticker AS loan_ticker",
            "quantity", "borrow_rate_bps AS executed_rate_bps",
            "lender_id", "borrower_id", "tenor_days",
        )
    )

    rates = (
        deserialize_avro(rates_raw, rate_schema)
        .withColumn("rate_event_time", (col("event_ts") / 1000).cast("timestamp"))
        .withWatermark("rate_event_time", "30 seconds")
        .selectExpr(
            "ticker AS rate_ticker", "rate_event_time",
            "mid_rate_bps", "bid_bps", "ask_bps",
        )
    )

    joined = (
        loans.join(
            rates,
            expr(
                """
                loan_ticker = rate_ticker AND
                loan_event_time >= rate_event_time - INTERVAL 30 SECONDS AND
                loan_event_time <= rate_event_time + INTERVAL 30 SECONDS
                """
            ),
            "leftOuter",
        )
        .withColumn(
            "rate_deviation_bps",
            when(col("mid_rate_bps").isNotNull(),
                 col("executed_rate_bps") - col("mid_rate_bps")),
        )
        .withColumn(
            "deviation_pct",
            when(col("mid_rate_bps").isNotNull() & (col("mid_rate_bps") > 0),
                 (col("executed_rate_bps") - col("mid_rate_bps")) / col("mid_rate_bps") * 100),
        )
    )

    # Postgres sink: full audit
    audit_query = (
        joined
        .selectExpr(
            "loan_id", "loan_event_time AS event_ts",
            "loan_ticker AS ticker", "quantity",
            "executed_rate_bps", "mid_rate_bps",
            "bid_bps", "ask_bps",
            "rate_deviation_bps", "deviation_pct",
            "lender_id", "borrower_id", "tenor_days",
        )
        .writeStream
        .foreachBatch(postgres_writer(jdbc_url(), jdbc_user(), jdbc_password()))
        .option("checkpointLocation", checkpoint_for("borrow_rate_join_audit"))
        .outputMode("append")
        .start()
    )

    # Alert sink: emit alert when deviation > 200% (likely an off-market rate)
    alerts = (
        joined
        .filter(col("deviation_pct").isNotNull() & (_abs(col("deviation_pct")) > 200))
        .selectExpr(
            "concat('alert-', loan_id) AS alert_id",
            "CAST(unix_timestamp(loan_event_time) * 1000 AS BIGINT) AS detected_at",
            "'ZSCORE' AS source",
            "CASE WHEN abs(deviation_pct) > 500 THEN 'CRITICAL' ELSE 'HIGH' END AS severity",
            "loan_ticker AS ticker",
            "loan_id AS subject_id",
            "'borrow_rate_deviation_pct' AS metric",
            "deviation_pct AS observed_value",
            "CAST(NULL AS DOUBLE) AS expected_range_low",
            "mid_rate_bps AS expected_range_high",
            "deviation_pct AS score",
        )
    )

    alert_query = (
        alerts
        .select(
            col("alert_id").alias("key"),
            to_json(struct("*")).alias("value"),
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("topic", "alerts")
        .option("checkpointLocation", checkpoint_for("borrow_rate_join_alerts"))
        .outputMode("append")
        .start()
    )

    log.info("borrow_rate_join started; audit + alerts queries running")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
