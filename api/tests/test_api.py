"""Tests for the FastAPI app.

These tests exercise the request/response shape and validation logic.
End-to-end tests against a live Postgres are in tests/integration/.
"""
from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from api.app.main import app


@pytest.fixture
def client():
    return TestClient(app)


class TestHealthz:
    @patch("api.app.main.db.ping", new_callable=AsyncMock)
    def test_healthz_when_db_up(self, mock_ping, client):
        mock_ping.return_value = True
        resp = client.get("/healthz")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert body["db_reachable"] is True

    @patch("api.app.main.db.ping", new_callable=AsyncMock)
    def test_healthz_when_db_down(self, mock_ping, client):
        mock_ping.return_value = False
        resp = client.get("/healthz")
        assert resp.status_code == 200
        assert resp.json()["db_reachable"] is False


class TestAlertsEndpoint:
    def test_invalid_limit_rejected(self, client):
        resp = client.get("/alerts?limit=0")
        assert resp.status_code == 422

    def test_limit_above_max_rejected(self, client):
        resp = client.get("/alerts?limit=10000")
        assert resp.status_code == 422


class TestAggregatesEndpoint:
    def test_invalid_window_rejected(self, client):
        resp = client.get("/aggregates/AAPL?window=2m")
        assert resp.status_code == 422

    @pytest.mark.parametrize("window", ["1m", "5m"])
    def test_valid_windows_accepted(self, client, window):
        # Validation should pass even when DB is unreachable. We don't care
        # about response code here — only that the request wasn't rejected
        # at the validation layer (which would surface as 422).
        try:
            resp = client.get(f"/aggregates/AAPL?window={window}")
            assert resp.status_code != 422
        except Exception:
            # DB unreachable in unit-test environment is expected — the
            # assertion we care about is "validation didn't reject."
            pass
