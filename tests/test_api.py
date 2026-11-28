"""Exercise FastAPI routes with a controlled SQLAlchemy session."""
from datetime import datetime, timezone
import os
import sys
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
import pytest


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "api"))


@pytest.fixture()
def db():
    session = MagicMock()
    session.execute.return_value.fetchall.return_value = []
    session.execute.return_value.fetchone.return_value = None
    session.execute.return_value.scalar.return_value = 2
    return session


@pytest.fixture()
def client(db):
    from app.db import get_db
    from app.main import app

    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as test_client:
            yield test_client
    finally:
        del app.dependency_overrides[get_db]


def test_health(client, db):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "db": "ok"}
    db.execute.assert_called_once()


def test_readiness_returns_mocked_counts(client, db):
    db.execute.return_value.scalar.side_effect = [4, 2]
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "checks": {"db": "ok", "stock_ticks": 4, "stock_bars_1m": 2},
    }


def test_symbols(client, db):
    db.execute.return_value.fetchall.return_value = [("AAPL",), ("MSFT",)]
    assert client.get("/symbols").json() == {"symbols": ["AAPL", "MSFT"]}


def test_latest_ticks(client, db):
    when = datetime(2026, 1, 2, tzinfo=timezone.utc)
    db.execute.return_value.fetchall.return_value = [("AAPL", 190.25, 100, when)]
    result = client.get("/ticks/latest?symbol=aapl&limit=3")
    assert result.status_code == 200
    assert result.json() == {
        "symbol": "AAPL", "count": 1,
        "ticks": [{"symbol": "AAPL", "price": 190.25, "volume": 100, "event_time": when.isoformat()}],
    }
    assert db.execute.call_args.args[1] == {"symbol": "AAPL", "limit": 3}


def test_latest_bars(client, db):
    when = datetime(2026, 1, 2, tzinfo=timezone.utc)
    db.execute.return_value.fetchall.return_value = [("AAPL", when, 10, 15, 8, 13, 200, 3)]
    result = client.get("/bars/latest?symbol=AAPL")
    assert result.status_code == 200
    assert result.json()["bars"] == [{
        "symbol": "AAPL", "bucket_start": when.isoformat(),
        "open": 10, "high": 15, "low": 8, "close": 13, "volume_sum": 200, "tick_count": 3,
    }]


@pytest.mark.parametrize("endpoint", ["/ticks/summary", "/bars/summary"])
def test_summary_for_empty_window_returns_404(client, endpoint):
    response = client.get(endpoint, params={"symbol": "AAPL", "minutes": 5})
    assert response.status_code == 404
    assert response.json()["detail"]["error"]["code"] == "NOT_FOUND"


def test_movers(client, db):
    db.execute.return_value.fetchall.return_value = [("AAPL", 10, 12, 20)]
    response = client.get("/movers?minutes=60&limit=3")
    assert response.status_code == 200
    assert response.json() == {
        "window_minutes": 60,
        "movers": [{"symbol": "AAPL", "price_open": 10, "price_close": 12, "change_pct": 20}],
    }
    assert db.execute.call_args.args[1] == {"minutes": 60, "limit": 3}


def test_metrics_available(client):
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "# HELP" in response.text


@pytest.mark.parametrize("path", [
    "/ticks/latest", "/ticks/latest?symbol=AAPL1", "/movers?minutes=-5",
])
def test_invalid_requests_return_422_without_querying_db(client, db, path):
    assert client.get(path).status_code == 422
    db.execute.assert_not_called()


def test_missing_route_returns_404(client):
    assert client.get("/nonexistent").status_code == 404


def test_cors_header(client):
    response = client.get("/health", headers={"Origin": "http://example.test"})
    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "*"
