"""Streaming job: enrich raw trades.

Reads from `trades.raw`, derives notional value and trade size band,
writes enriched events back to `trades.enriched` AND lands the audit trail
to Postgres `streaming.trades_raw`.

Idempotency: Spark's checkpointing handles offset commits exactly-once
at the source side. The Postgres writer uses INSERT and tolerates
re-delivery via the `trade_id` UNIQUE constraint (ON CONFLICT DO NOTHING
in the table DDL).
"""
from __future__ import annotations

import logging
import os

from pyspark.sql.functions import (
    col,
    current_timestamp,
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
    TimestampType,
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
    spark = get_spark("enrich_trades")
    spark.sparkContext.setLogLevel("WARN")

    trade_schema = load_schema("trade.avsc")

    raw = kafka_source(spark, "trades.raw")
    decoded = deserialize_avro(raw, trade_schema)

    enriched = (
        decoded
        .withColumn("notional", col("price") * col("quantity"))
        .withColumn(
            "size_band",
            when(col("quantity") < 100, lit("RETAIL"))
            .when(col("quantity") < 5_000, lit("INSTITUTIONAL"))
            .when(col("quantity") < 50_000, lit("BLOCK"))
            .otherwise(lit("MEGA_BLOCK")),
        )
        .withColumn("processed_ts", current_timestamp())
    )

    # Sink 1: Kafka (downstream consumers — anomaly detector, joins)
    kafka_out = (
        enriched
        .select(
            col("trade_id").cast("string").alias("key"),
            to_json(struct("*")).alias("value"),
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("topic", "trades.enriched")
        .option("checkpointLocation", checkpoint_for("enrich_trades_kafka"))
        .outputMode("append")
        .start()
    )

    # Sink 2: Postgres audit log
    audit_out = (
        enriched
        .select(
            col("trade_id"),
            (col("event_ts").cast("long") / 1000).cast(TimestampType()).alias("event_ts"),
            col("ticker"),
            col("side"),
            col("quantity"),
            col("price"),
            col("notional"),
            col("size_band"),
            col("counterparty_id"),
            col("venue"),
            col("processed_ts"),
        )
        .writeStream
        .foreachBatch(postgres_writer(
            jdbc_url() + "&stringtype=unspecified",
            jdbc_user(),
            jdbc_password(),
        ))
        .option("checkpointLocation", checkpoint_for("enrich_trades_postgres"))
        .outputMode("append")
        .start()
    )

    log.info("enrich_trades job started")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
