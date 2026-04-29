"""Anomaly detector service entrypoint.

Consumes trades from `trades.enriched`, runs both detectors (z-score
inline, Isolation Forest after a model is available), and produces
alerts to the `alerts` Kafka topic.

The Isolation Forest model is trained on the first N trades observed
and re-trained every M trades thereafter.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import structlog
from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from anomaly.app import isolation_forest as iforest
from anomaly.app.zscore import ZScoreDetector

structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
        structlog.processors.JSONRenderer(),
    ]
)
log = structlog.get_logger()

SCHEMAS_DIR = Path(__file__).parent.parent.parent / "schemas"
TRAIN_AFTER_N = int(os.environ.get("TRAIN_AFTER_N", "500"))
RETRAIN_EVERY_N = int(os.environ.get("RETRAIN_EVERY_N", "5000"))
ZSCORE_THRESHOLD = float(os.environ.get("ZSCORE_THRESHOLD", "4.0"))
IF_THRESHOLD = float(os.environ.get("IF_THRESHOLD", "-0.5"))


_running = True


def _handle_sigterm(_signum: int, _frame: Any) -> None:
    global _running
    log.info("shutdown_signal")
    _running = False


def _now_ms() -> int:
    return int(time.time() * 1000)


def build_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "group.id": "anomaly-detector",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })


def build_producer() -> Producer:
    return Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "client.id": "anomaly-detector",
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "lz4",
    })


def emit_alert(
    producer: Producer,
    serializer: AvroSerializer,
    string_serializer: StringSerializer,
    *,
    source: str,
    severity: str,
    ticker: str,
    subject_id: str,
    metric: str,
    observed: float,
    score: float,
    context: dict[str, str] | None = None,
) -> None:
    alert = {
        "alert_id": str(uuid.uuid4()),
        "detected_at": _now_ms(),
        "source": source,
        "severity": severity,
        "ticker": ticker,
        "subject_id": subject_id,
        "metric": metric,
        "observed_value": float(observed),
        "expected_range_low": None,
        "expected_range_high": None,
        "score": float(score),
        "context": context or {},
    }
    ctx = SerializationContext("alerts", MessageField.VALUE)
    producer.produce(
        topic="alerts",
        key=string_serializer(alert["alert_id"], SerializationContext("alerts", MessageField.KEY)),
        value=serializer(alert, ctx),
    )
    log.info("alert_emitted", source=source, ticker=ticker, score=score)


def severity_for_zscore(z: float) -> str:
    a = abs(z)
    if a > 8:
        return "CRITICAL"
    if a > 6:
        return "HIGH"
    if a > 4:
        return "MEDIUM"
    return "LOW"


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    signal.signal(signal.SIGTERM, _handle_sigterm)
    signal.signal(signal.SIGINT, _handle_sigterm)

    sr_client = SchemaRegistryClient({
        "url": os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
    })
    alert_serializer = AvroSerializer(sr_client, (SCHEMAS_DIR / "alert.avsc").read_text())
    string_serializer = StringSerializer("utf_8")

    consumer = build_consumer()
    producer = build_producer()
    consumer.subscribe(["trades.enriched"])

    z = ZScoreDetector(threshold=ZSCORE_THRESHOLD, capacity=300)
    if_model: iforest.TradeAnomalyModel | None = iforest.load()

    trade_buffer: list[dict[str, Any]] = []
    seen = 0

    log.info("starting_anomaly_detector", train_after=TRAIN_AFTER_N, retrain_every=RETRAIN_EVERY_N)

    while _running:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            producer.poll(0)
            continue
        if msg.error():
            log.error("kafka_error", error=str(msg.error()))
            continue

        try:
            trade = json.loads(msg.value().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            log.warning("decode_error", error=str(e))
            continue

        seen += 1
        trade_buffer.append(trade)

        # ---- z-score detector (inline) ----
        for metric in ("quantity", "notional"):
            if metric not in trade:
                continue
            alert = z.observe(trade["ticker"], metric, float(trade[metric]))
            if alert is not None:
                emit_alert(
                    producer, alert_serializer, string_serializer,
                    source="ZSCORE",
                    severity=severity_for_zscore(alert["score"]),
                    ticker=trade["ticker"],
                    subject_id=trade.get("trade_id", ""),
                    metric=f"{metric}_zscore",
                    observed=alert["observed_value"],
                    score=alert["score"],
                    context={
                        "rolling_mean": str(alert["rolling_mean"]),
                        "rolling_stddev": str(alert["rolling_stddev"]),
                    },
                )

        # ---- Isolation Forest detector (when model available) ----
        if if_model is not None and if_model.is_anomaly(trade, threshold=IF_THRESHOLD):
            score = if_model.score(trade)
            emit_alert(
                producer, alert_serializer, string_serializer,
                source="ISOLATION_FOREST",
                severity="HIGH" if score < -0.7 else "MEDIUM",
                ticker=trade["ticker"],
                subject_id=trade.get("trade_id", ""),
                metric="multivariate_anomaly",
                observed=score,
                score=score,
                context={"venue": trade.get("venue", ""),
                         "counterparty_id": trade.get("counterparty_id", "")},
            )

        # ---- (Re)training ----
        if (
            (if_model is None and len(trade_buffer) >= TRAIN_AFTER_N)
            or (if_model is not None and len(trade_buffer) >= RETRAIN_EVERY_N)
        ):
            try:
                if_model = iforest.train(trade_buffer)
                iforest.save(if_model)
                log.info("model_trained", samples=len(trade_buffer))
            except Exception as e:  # noqa: BLE001
                log.error("training_failed", error=str(e))
            finally:
                trade_buffer = []

        if seen % 1000 == 0:
            producer.poll(0)
            log.info("progress", trades_processed=seen)

    producer.flush(timeout=10)
    consumer.close()
    log.info("shutdown_complete", trades_processed=seen)
    return 0


if __name__ == "__main__":
    sys.exit(main())
