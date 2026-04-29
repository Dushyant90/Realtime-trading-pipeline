"""Kafka producer entrypoint.

Connects to Kafka + Schema Registry, registers Avro schemas, and produces
synthetic trades, loans, and borrow rates at configurable rates.

Run modes:
  default:      continuous production of normal events
  --burst:      one-shot anomaly burst (used by `make inject-anomaly`)
  --rate:       events per second (default 50)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import sys
import time
from pathlib import Path
from typing import Any

import structlog
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from producer.app.generators import generate_borrow_rate, generate_loan, generate_trade

structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
        structlog.processors.JSONRenderer(),
    ]
)
log = structlog.get_logger()

SCHEMAS_DIR = Path(__file__).parent.parent.parent / "schemas"
TOPIC_TRADES = "trades.raw"
TOPIC_LOANS = "loans.raw"
TOPIC_BORROW_RATES = "market.borrow_rates"


_running = True


def _handle_sigterm(_signum: int, _frame: Any) -> None:
    global _running
    log.info("received_shutdown_signal")
    _running = False


def _delivery_report(err: Any, msg: Any) -> None:
    if err is not None:
        log.error("delivery_failed", error=str(err), topic=msg.topic())


def _load_schema(name: str) -> str:
    return (SCHEMAS_DIR / name).read_text()


def build_producer() -> Producer:
    return Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "client.id": "trading-pipeline-producer",
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 5,
    })


def build_serializers(sr_client: SchemaRegistryClient) -> dict[str, AvroSerializer]:
    return {
        TOPIC_TRADES: AvroSerializer(sr_client, _load_schema("trade.avsc")),
        TOPIC_LOANS: AvroSerializer(sr_client, _load_schema("loan.avsc")),
        TOPIC_BORROW_RATES: AvroSerializer(sr_client, _load_schema("borrow_rate.avsc")),
    }


def produce_event(
    producer: Producer,
    topic: str,
    key: str,
    value: dict[str, Any],
    serializer: AvroSerializer,
    string_serializer: StringSerializer,
) -> None:
    ctx = SerializationContext(topic, MessageField.VALUE)
    producer.produce(
        topic=topic,
        key=string_serializer(key, SerializationContext(topic, MessageField.KEY)),
        value=serializer(value, ctx),
        on_delivery=_delivery_report,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Synthetic Kafka event producer")
    parser.add_argument("--rate", type=int, default=50, help="events/sec across all topics")
    parser.add_argument("--burst", action="store_true", help="emit one anomaly burst and exit")
    parser.add_argument("--seed", type=int, default=None, help="optional RNG seed")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)

    signal.signal(signal.SIGTERM, _handle_sigterm)
    signal.signal(signal.SIGINT, _handle_sigterm)

    rng = random.Random(args.seed) if args.seed is not None else random.Random()

    sr_client = SchemaRegistryClient({
        "url": os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
    })
    serializers = build_serializers(sr_client)
    string_serializer = StringSerializer("utf_8")
    producer = build_producer()

    if args.burst:
        log.info("burst_mode", count=20)
        for _ in range(20):
            trade = generate_trade(rng, inject_anomaly=True)
            produce_event(producer, TOPIC_TRADES, trade["ticker"], trade,
                          serializers[TOPIC_TRADES], string_serializer)
            loan = generate_loan(rng, inject_anomaly=True)
            produce_event(producer, TOPIC_LOANS, loan["ticker"], loan,
                          serializers[TOPIC_LOANS], string_serializer)
        producer.flush(timeout=10)
        log.info("burst_complete")
        return 0

    interval = 1.0 / max(1, args.rate)
    counter = 0
    log.info("starting_steady_production", rate_per_sec=args.rate)
    while _running:
        # Mix: 70% trades, 20% loans, 10% borrow rates (compacted topic)
        roll = rng.random()
        if roll < 0.70:
            trade = generate_trade(rng)
            produce_event(producer, TOPIC_TRADES, trade["ticker"], trade,
                          serializers[TOPIC_TRADES], string_serializer)
        elif roll < 0.90:
            loan = generate_loan(rng)
            produce_event(producer, TOPIC_LOANS, loan["ticker"], loan,
                          serializers[TOPIC_LOANS], string_serializer)
        else:
            rate = generate_borrow_rate(rng)
            produce_event(producer, TOPIC_BORROW_RATES, rate["ticker"], rate,
                          serializers[TOPIC_BORROW_RATES], string_serializer)

        counter += 1
        if counter % 1000 == 0:
            producer.poll(0)
            log.info("progress", events_produced=counter)
        time.sleep(interval)

    producer.flush(timeout=10)
    log.info("shutdown_complete", events_produced=counter)
    return 0


if __name__ == "__main__":
    sys.exit(main())
