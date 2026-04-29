"""Streaming job: windowed aggregates.

Computes 1-minute and 5-minute tumbling-window aggregates per ticker:
- trade count
- total volume (sum of quantity)
- total notional (sum of price * quantity)
- VWAP (volume-weighted average price)

Watermark: 30 seconds — events arriving more than 30s late are dropped
from the windowed aggregation but still land in the audit log.

Output sinks:
  - Postgres: streaming.aggregates_1m, streaming.aggregates_5m
  - Kafka: aggregates.windowed (downstream consumers)
"""
from __future__ import annotations

import logging
import os

from pyspark.sql.functions import (
    avg,
    col,
    count,
    expr,
    from_json,
    lit,
    struct,
    sum as _sum,
    to_json,
    window,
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
    get_spark,
    jdbc_password,
    jdbc_url,
    jdbc_user,
    kafka_source,
    postgres_writer,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)


# trades.enriched is JSON (written by enrich_trades.py to_json)
ENRICHED_SCHEMA = StructType([
    StructField("key", StringType(), True),
    StructField("trade_id", StringType(), True),
    StructField("event_ts", LongType(), True),  # epoch millis
    StructField("ticker", StringType(), True),
    StructField("side", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("counterparty_id", StringType(), True),
    StructField("venue", StringType(), True),
    StructField("notional", DoubleType(), True),
    StructField("size_band", StringType(), True),
])


def aggregate_window(df, window_duration: str):
    """Build a windowed aggregation at the given duration."""
    return (
        df
        .withWatermark("event_time", "30 seconds")
        .groupBy(window(col("event_time"), window_duration), col("ticker"))
        .agg(
            count("*").alias("trade_count"),
            _sum("quantity").alias("total_volume"),
            _sum("notional").alias("total_notional"),
            (
                _sum(col("price") * col("quantity")) / _sum("quantity")
            ).alias("vwap"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            lit(window_duration).alias("window_duration"),
            col("ticker"),
            col("trade_count"),
            col("total_volume"),
            col("total_notional"),
            col("vwap"),
        )
    )


def main() -> None:
    spark = get_spark("windowed_aggregates")
    spark.sparkContext.setLogLevel("WARN")

    raw = kafka_source(spark, "trades.enriched")
    decoded = (
        raw
        .selectExpr("CAST(value AS STRING) AS value_str", "timestamp AS kafka_ts")
        .select(from_json(col("value_str"), ENRICHED_SCHEMA).alias("d"), col("kafka_ts"))
        .select("d.*", "kafka_ts")
        .withColumn("event_time", (col("event_ts") / 1000).cast("timestamp"))
    )

    agg_1m = aggregate_window(decoded, "1 minute")
    agg_5m = aggregate_window(decoded, "5 minutes")

    q1 = (
        agg_1m
        .writeStream
        .foreachBatch(postgres_writer(jdbc_url(), jdbc_user(), jdbc_password()))
        .option("checkpointLocation", checkpoint_for("agg_1m"))
        .outputMode("append")
        .start()
    )

    q5 = (
        agg_5m
        .writeStream
        .foreachBatch(postgres_writer(jdbc_url(), jdbc_user(), jdbc_password()))
        .option("checkpointLocation", checkpoint_for("agg_5m"))
        .outputMode("append")
        .start()
    )

    log.info("windowed_aggregates job started")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
