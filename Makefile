.DEFAULT_GOAL := help
SHELL := /bin/bash

# ---------------------------------------------------------------------------
# Help
# ---------------------------------------------------------------------------
.PHONY: help
help:  ## Show this help
	@echo "Real-Time Trading Pipeline — operator commands"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS=":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}' \
		| sort

# ---------------------------------------------------------------------------
# Stack lifecycle
# ---------------------------------------------------------------------------
.PHONY: up
up:  ## Bring up the full stack (Kafka, Spark, Postgres, all services)
	docker compose up -d --build
	@echo ""
	@echo "Stack starting. Useful endpoints:"
	@echo "  Dashboard       http://localhost:8501"
	@echo "  API docs        http://localhost:8000/docs"
	@echo "  Spark UI        http://localhost:8080"
	@echo "  Schema Registry http://localhost:8081"
	@echo "  Kafka external  localhost:29092"
	@echo "  Postgres        localhost:5432  user=trading pwd=trading db=trading"
	@echo ""
	@echo "Allow ~60s for all services to become healthy. Tail with: make logs"

.PHONY: down
down:  ## Stop the stack (preserve volumes)
	docker compose down

.PHONY: clean
clean:  ## Stop the stack AND remove all volumes (full reset)
	docker compose down -v

.PHONY: ps
ps:  ## Show service status
	docker compose ps

.PHONY: logs
logs:  ## Tail all service logs
	docker compose logs -f --tail=100

.PHONY: logs-api
logs-api:  ## Tail API logs only
	docker compose logs -f --tail=100 api

.PHONY: logs-streaming
logs-streaming:  ## Tail Spark streaming logs
	docker compose logs -f --tail=100 streaming-enrich streaming-agg streaming-join

.PHONY: logs-anomaly
logs-anomaly:  ## Tail anomaly detector logs
	docker compose logs -f --tail=100 anomaly

# ---------------------------------------------------------------------------
# Pipeline operations
# ---------------------------------------------------------------------------
.PHONY: inject-anomaly
inject-anomaly:  ## Produce a one-shot burst of anomalous events
	docker compose run --rm producer python -m producer.app.main --burst

.PHONY: tail-alerts
tail-alerts:  ## Tail alerts via psql
	docker compose exec postgres psql -U trading -d trading \
		-c "SELECT detected_at, source, severity, ticker, metric, score FROM streaming.alerts ORDER BY detected_at DESC LIMIT 20;"

.PHONY: tail-aggregates
tail-aggregates:  ## Show recent 1-minute aggregates
	docker compose exec postgres psql -U trading -d trading \
		-c "SELECT window_start, ticker, trade_count, total_volume, vwap FROM streaming.aggregates_1m ORDER BY window_start DESC LIMIT 20;"

.PHONY: tail-violations
tail-violations:  ## Show recent DQ violations
	docker compose exec postgres psql -U trading -d trading \
		-c "SELECT detected_at, check_name, topic, severity, observed FROM streaming.dq_violations ORDER BY detected_at DESC LIMIT 20;"

# ---------------------------------------------------------------------------
# Development: tests, lint
# ---------------------------------------------------------------------------
.PHONY: install-dev
install-dev:  ## Install local Python deps for dev work
	pip install -r producer/requirements.txt
	pip install -r anomaly/requirements.txt
	pip install -r api/requirements.txt
	pip install -r dq/requirements.txt
	pip install pytest pytest-cov ruff black mypy

.PHONY: test
test:  ## Run all unit tests (no Docker needed)
	PYTHONPATH=. pytest producer/tests anomaly/tests api/tests streaming/tests -v

.PHONY: test-cov
test-cov:  ## Run tests with coverage report
	PYTHONPATH=. pytest producer/tests anomaly/tests api/tests streaming/tests \
		--cov=producer --cov=anomaly --cov=api --cov=dq --cov=streaming \
		--cov-report=term-missing --cov-report=xml

.PHONY: lint
lint:  ## Lint Python with ruff + black
	ruff check producer anomaly api dq streaming dashboard
	black --check producer anomaly api dq streaming dashboard

.PHONY: format
format:  ## Auto-format Python
	ruff check --fix producer anomaly api dq streaming dashboard
	black producer anomaly api dq streaming dashboard

.PHONY: typecheck
typecheck:  ## Run mypy
	mypy producer anomaly api dq

# ---------------------------------------------------------------------------
# Schema management
# ---------------------------------------------------------------------------
.PHONY: register-schemas
register-schemas:  ## Register Avro schemas with Schema Registry (re-runnable)
	@for schema in schemas/*.avsc; do \
		subject=$$(basename $$schema .avsc)-value; \
		echo "Registering $$subject..."; \
		curl -fsS -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
			--data "{\"schema\": $$(jq -Rs '.' < $$schema)}" \
			"http://localhost:8081/subjects/$$subject/versions" || true; \
		echo ""; \
	done

.PHONY: list-topics
list-topics:  ## List all Kafka topics
	docker compose exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh \
		--bootstrap-server localhost:9092 --list
