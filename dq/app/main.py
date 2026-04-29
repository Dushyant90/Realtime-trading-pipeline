"""DQ service: consumes from raw topics, runs streaming checks, emits violations."""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

import structlog
from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from dq.app.checks import (
    DuplicateKey,
    EventCountDrift,
    NotNullField,
    StreamingCheck,
    ValueRange,
    Violation,
)

structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
        structlog.processors.JSONRenderer(),
    ]
)
log = structlog.get_logger()

SCHEMAS_DIR = Path(__file__).parent.parent.parent / "schemas"

_running = True


def _handle_sigterm(_s: int, _f: Any) -> None:
    global _running
    _running = False


def build_check_suite_for(topic: str) -> list[StreamingCheck]:
    if topic == "trades.raw":
        return [
            NotNullField("trade_id"),
            NotNullField("ticker"),
            NotNullField("quantity"),
            NotNullField("price"),
            ValueRange("quantity", 1, 100_000_000),
            ValueRange("price", 0.01, 1_000_000),
            DuplicateKey("trade_id", window_size=50_000),
        ]
    if topic == "loans.raw":
        return [
            NotNullField("loan_id"),
            NotNullField("ticker"),
            ValueRange("borrow_rate_bps", 0.1, 100_000),
            ValueRange("quantity", 1, 100_000_000),
            DuplicateKey("loan_id", window_size=50_000),
        ]
    return []


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    signal.signal(signal.SIGTERM, _handle_sigterm)
    signal.signal(signal.SIGINT, _handle_sigterm)

    sr_client = SchemaRegistryClient({
        "url": os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
    })
    violation_serializer = AvroSerializer(
        sr_client, (SCHEMAS_DIR / "dq_violation.avsc").read_text(),
    )
    string_serializer = StringSerializer("utf_8")

    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "group.id": "dq-checker",
        "auto.offset.reset": "latest",
    })
    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "client.id": "dq-checker",
    })

    topics = ["trades.raw", "loans.raw"]
    consumer.subscribe(topics)

    suites: dict[str, list[StreamingCheck]] = {t: build_check_suite_for(t) for t in topics}
    drift_checks: dict[str, EventCountDrift] = {t: EventCountDrift() for t in topics}

    last_tick = time.time()
    log.info("starting_dq_service", topics=topics)

    while _running:
        msg = consumer.poll(timeout=0.5)
        now = time.time()
        if now - last_tick >= 1.0:
            for t, dc in drift_checks.items():
                v = dc.mark_tick(topic=t, partition=0)
                if v:
                    _emit_violation(producer, violation_serializer, string_serializer, v)
            last_tick = now

        if msg is None:
            producer.poll(0)
            continue
        if msg.error():
            log.error("kafka_error", error=str(msg.error()))
            continue

        try:
            payload_bytes = msg.value()
            # The producer wraps payloads in Confluent framing (5-byte header).
            # We strip those bytes and decode the remaining bytes as JSON for
            # DQ's purpose; full Avro decoding is the streaming job's concern.
            # For simplicity here we decode via fastavro lookup. To keep the
            # check service decoupled from the registry, we do best-effort JSON
            # parse on the post-framing bytes (works because Avro records have
            # field-name layout; fall back to raw bytes for unknowns).
            from fastavro import schemaless_reader
            from io import BytesIO
            schema_str = (SCHEMAS_DIR / ("trade.avsc" if msg.topic() == "trades.raw"
                                           else "loan.avsc")).read_text()
            buf = BytesIO(payload_bytes[5:])
            event = schemaless_reader(buf, json.loads(schema_str))
        except Exception as e:  # noqa: BLE001
            log.warning("decode_failed", error=str(e))
            continue

        for check in suites[msg.topic()]:
            v = check.evaluate(event, msg.topic(), msg.partition())
            if v is not None:
                _emit_violation(producer, violation_serializer, string_serializer, v)

    producer.flush(timeout=10)
    consumer.close()
    return 0


def _emit_violation(
    producer: Producer,
    serializer: AvroSerializer,
    string_serializer: StringSerializer,
    v: Violation,
) -> None:
    ctx = SerializationContext("dq.violations", MessageField.VALUE)
    producer.produce(
        topic="dq.violations",
        key=string_serializer(v.violation_id, SerializationContext("dq.violations", MessageField.KEY)),
        value=serializer(v.to_dict(), ctx),
    )
    log.warning("dq_violation", check=v.check_name, severity=v.severity)


if __name__ == "__main__":
    sys.exit(main())
