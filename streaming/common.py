"""Common helpers shared across Spark Structured Streaming jobs."""
from __future__ import annotations

import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import col, expr


SCHEMAS_DIR = Path(__file__).parent.parent / "schemas"
CHECKPOINT_BASE = "/tmp/spark-checkpoints"


def get_spark(app_name: str) -> SparkSession:
    """Create a Spark session configured for Kafka + Avro."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.schemaInference", "true")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.apache.spark:spark-avro_2.12:3.5.0,"
            "org.postgresql:postgresql:42.7.3",
        )
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


def load_schema(name: str) -> str:
    """Read an Avro schema file as a string."""
    return (SCHEMAS_DIR / name).read_text()


def kafka_source(spark: SparkSession, topic: str, starting_offsets: str = "latest"):
    """Create a streaming DataFrame reading from Kafka."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def deserialize_avro(df, schema_str: str, schema_id_size: int = 5):
    """Strip the Confluent-framing header (5 bytes: 1 magic + 4 schema id),
    then decode the remainder as Avro using the provided schema.

    This is the standard approach when using Confluent's wire format with
    Spark's built-in `from_avro` (which does not natively understand the
    schema-registry envelope).
    """
    return (
        df
        .selectExpr(
            "CAST(key AS STRING) AS key",
            f"substring(value, {schema_id_size + 1}, length(value) - {schema_id_size}) AS value_payload",
            "topic",
            "partition",
            "offset",
            "timestamp AS kafka_ts",
        )
        .select(
            col("key"),
            from_avro(col("value_payload"), schema_str).alias("data"),
            col("topic"), col("partition"), col("offset"), col("kafka_ts"),
        )
        .select("key", "data.*", "topic", "partition", "offset", "kafka_ts")
    )


def postgres_writer(jdbc_url: str, user: str, password: str):
    """Return a foreachBatch function that writes a batch DF to Postgres."""
    def _write(batch_df, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        (batch_df.write
            .format("jdbc")
            .option("url", jdbc_url)
            .option("driver", "org.postgresql.Driver")
            .option("user", user)
            .option("password", password)
            .mode("append")
            .save())
    return _write


def jdbc_url() -> str:
    return os.environ.get(
        "POSTGRES_JDBC_URL",
        "jdbc:postgresql://postgres:5432/trading?currentSchema=streaming",
    )


def jdbc_user() -> str:
    return os.environ.get("POSTGRES_USER", "trading")


def jdbc_password() -> str:
    return os.environ.get("POSTGRES_PASSWORD", "trading")


def checkpoint_for(name: str) -> str:
    return f"{CHECKPOINT_BASE}/{name}"
