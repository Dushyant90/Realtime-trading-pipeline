# Runbook

Operational procedures for the real-time trading pipeline.

## Quick health check

```bash
make ps                   # all services should show "Up" or "healthy"
curl -s http://localhost:8000/healthz | jq .
make tail-aggregates      # should show recent windows; if empty, streaming is stuck
make tail-alerts          # should show alerts after `make inject-anomaly`
```

## Alert: API returns 500s

### Diagnosis
1. `make logs-api` — look for the stack trace
2. Check `db_reachable` field on `/healthz`. If false, Postgres is the issue.

### Common causes
- **Schema not initialized.** If `make clean` was run mid-recovery, `infra/postgres/init.sql` re-runs only on a fresh volume. Wipe and recreate: `make clean && make up`.
- **Connection pool exhausted.** Increase `pool_size` in `api/app/db.py` if persistent under load.

## Alert: No aggregates appearing in dashboard

### Diagnosis order
1. Is producer running? `make logs producer` — should see `"events_produced": N` lines
2. Are events landing in Kafka? `docker compose exec kafka /opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic trades.raw --max-messages 5`
3. Is Spark consuming? `make logs-streaming` — look for `"Streaming query progress"` JSON
4. Is the Postgres writer succeeding? Look in streaming logs for JDBC errors.

### Common causes
- **Schema Registry not reachable from producer.** Producer hangs on first publish. Restart producer: `docker compose restart producer`.
- **Spark checkpoint corruption.** After ungraceful shutdown, checkpoint state can poison the next run. Wipe checkpoints: `docker compose exec streaming-enrich rm -rf /tmp/spark-checkpoints` then restart streaming services.
- **Watermark too aggressive.** If late-arriving events exceed the 30s watermark, they're dropped. Increase watermark in `streaming/jobs/windowed_aggregates.py` if upstream latency variance is high.

## Alert: DQ violation flood

A flood of DQ violations almost always indicates an upstream issue, not a downstream bug.

1. Check which check is firing: `make tail-violations`
2. **`NotNullField` floods** — producer changed shape. Verify Avro schema compatibility was checked before the producer deploy.
3. **`DuplicateKey` floods** — upstream replayed. Check producer logs for restart events; idempotent producer should prevent this in normal operation.
4. **`EventCountDrift`** — upstream traffic spiked or dropped. Cross-check with the producer rate; could be intentional (load test) or a real upstream issue.

## Alert: Anomaly detector silent

### Diagnosis
1. `make logs-anomaly` — look for "model_trained" log line
2. If never trained: detector hasn't seen `TRAIN_AFTER_N` (default 500) trades yet. Wait, or lower the threshold.
3. If trained but no alerts: thresholds are too lax. `ZSCORE_THRESHOLD=4.0` filters aggressively. For testing, set `ZSCORE_THRESHOLD=2.5` in `.env` and `docker compose restart anomaly`.

### Verify end-to-end
```bash
make inject-anomaly       # produces 20 anomalous events
sleep 5
make tail-alerts          # should show new ZSCORE alerts
```

## Recovery: full reset

When state has gotten so corrupted that surgical fixes aren't worth it:

```bash
make clean                # stops everything, removes volumes
docker volume prune -f    # cleans up orphaned volumes
make up                   # rebuild from scratch
```

This loses all event history (synthetic anyway) but takes ~90 seconds.

## Schema evolution

Adding a new optional field to an existing Avro schema:

1. Edit `schemas/<topic>.avsc` — add the field with a `default` value
2. Verify backward compatibility: `curl -fsS -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" --data "{\"schema\": $(jq -Rs '.' < schemas/trade.avsc)}" http://localhost:8081/compatibility/subjects/trade-value/versions/latest`
3. If `is_compatible: true`, deploy producer first, then consumers
4. If `is_compatible: false`, the change is breaking — open an RFC, do not deploy

## Production migration (when the time comes)

See `infra/terraform/README.md`. Migration order:
1. Provision MSK + RDS + Glue Schema Registry in AWS
2. Mirror topics from local Kafka to MSK using MirrorMaker 2 (one-time)
3. Cut over the producer first (writes to MSK)
4. Cut over consumers (Spark on EMR Serverless, anomaly + dq + api on ECS)
5. Decommission local stack

The intermediate state (producer on AWS, some consumers still local) is supported by the architecture — Kafka is the integration boundary.
