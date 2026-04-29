#!/usr/bin/env bash
# Provision Kafka topics for the trading pipeline.
# Idempotent: re-running is safe.

set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
KAFKA_TOPICS_BIN="${KAFKA_TOPICS_BIN:-/opt/bitnami/kafka/bin/kafka-topics.sh}"

echo "Provisioning Kafka topics on ${BOOTSTRAP}..."

create_topic() {
    local name=$1
    local partitions=$2
    local retention_ms=$3
    local extra_config=${4:-}

    echo "  → ${name} (partitions=${partitions}, retention=${retention_ms}ms ${extra_config})"
    "${KAFKA_TOPICS_BIN}" \
        --bootstrap-server "${BOOTSTRAP}" \
        --create \
        --if-not-exists \
        --topic "${name}" \
        --partitions "${partitions}" \
        --replication-factor 1 \
        --config "retention.ms=${retention_ms}" \
        ${extra_config}
}

# Raw event topics — 24h retention
create_topic "trades.raw"        12  86400000
create_topic "loans.raw"          6  86400000

# Compacted topic for borrow rates (latest rate per ticker key)
create_topic "market.borrow_rates" 3 86400000 "--config cleanup.policy=compact --config min.compaction.lag.ms=1000"

# Enriched event topic
create_topic "trades.enriched"   12  86400000

# Aggregates and alerts — 7d / 30d retention
create_topic "aggregates.windowed" 3 604800000
create_topic "alerts"              3 2592000000
create_topic "dq.violations"       3 2592000000

echo "Topic provisioning complete."
"${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list
