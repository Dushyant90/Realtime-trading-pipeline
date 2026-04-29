"""End-to-end integration test.

Skipped by default (requires the docker-compose stack to be running).
Run with: pytest -m integration tests/integration/

These tests verify:
  - Producer can publish to Kafka
  - DQ violations get persisted to Postgres
  - API exposes alerts after `make inject-anomaly`
"""
from __future__ import annotations

import os
import time

import httpx
import pytest

API_BASE = os.environ.get("API_BASE", "http://localhost:8000")


pytestmark = pytest.mark.integration


def test_api_health_reachable():
    resp = httpx.get(f"{API_BASE}/healthz", timeout=5.0)
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"


def test_api_alerts_endpoint_responds():
    resp = httpx.get(f"{API_BASE}/alerts?limit=5", timeout=5.0)
    assert resp.status_code == 200
    assert isinstance(resp.json(), list)


def test_api_aggregates_invalid_window_rejected():
    resp = httpx.get(f"{API_BASE}/aggregates/AAPL?window=invalid", timeout=5.0)
    assert resp.status_code == 422


@pytest.mark.slow
def test_anomaly_burst_produces_alerts():
    """Inject a burst of anomalous events and verify alerts appear within 30s.

    Pre-requisite: the full stack must be up (`make up`) and have processed
    enough warmup data for the z-score detector to have non-zero variance.
    """
    # Trigger anomaly burst via docker compose (fall back to skip if unavailable)
    import subprocess
    try:
        subprocess.run(
            ["docker", "compose", "run", "--rm", "producer",
             "python", "-m", "producer.app.main", "--burst"],
            check=True, timeout=30, capture_output=True,
        )
    except (FileNotFoundError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        pytest.skip("docker compose not available or producer not reachable")

    # Poll the API for new alerts
    deadline = time.time() + 30
    while time.time() < deadline:
        resp = httpx.get(f"{API_BASE}/alerts?limit=20", timeout=5.0)
        if resp.status_code == 200 and len(resp.json()) > 0:
            return
        time.sleep(2)

    pytest.fail("No alerts surfaced via API within 30s of anomaly burst")
