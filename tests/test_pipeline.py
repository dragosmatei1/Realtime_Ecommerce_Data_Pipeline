import pytest
from unittest.mock import patch, MagicMock
from fastapi.testclient import TestClient
from pydantic import ValidationError

from src.consumer.processor import OrderEvent
from src.api.main import app

client = TestClient(app)


# 1. Teste pentru validarea Pydantic (Consumer)
def test_order_event_valid():
    payload = {
        "order_id": "550e8400-e29b-41d4-a716-446655440000",
        "user_id": 1005,
        "product_id": 3,
        "amount": 149.99,
        "country": "RO",
        "created_at": "2026-12-13T18:00:00+00:00"
    }
    event = OrderEvent(**payload)
    assert event.user_id == 1005
    assert event.amount == 149.99
    assert event.country == "RO"


def test_order_event_negative_amount_fails():
    payload = {
        "order_id": "550e8400-e29b-41d4-a716-446655440000",
        "user_id": 1005,
        "product_id": 3,
        "amount": -25.0,
        "country": "RO",
        "created_at": "2026-12-13T18:00:00+00:00"
    }
    with pytest.raises(ValidationError):
        OrderEvent(**payload)


def test_order_event_missing_user_fails():
    payload = {
        "order_id": "550e8400-e29b-41d4-a716-446655440000",
        "user_id": None,
        "product_id": 3,
        "amount": 50.0,
        "country": "DE",
        "created_at": "2026-12-13T18:00:00+00:00"
    }
    with pytest.raises(ValidationError):
        OrderEvent(**payload)


# 2. Teste pentru FastAPI (folosind mock pe bazele de date)
@patch("src.api.main.clickhouse_connect.get_client")
@patch("src.api.main.psycopg2.connect")
def test_api_health_endpoint(mock_pg_connect, mock_ch_client):
    mock_pg_connect.return_value = MagicMock()
    mock_ch_instance = MagicMock()
    mock_ch_client.return_value = mock_ch_instance

    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "healthy"
    assert data["postgres"] == "ok"
    assert data["clickhouse"] == "ok"


@patch("src.api.main.clickhouse_connect.get_client")
def test_api_analytics_revenue(mock_ch_client):
    mock_query_result = MagicMock()
    mock_query_result.result_rows = [
        ("RO", "Electronics", 12, 2450.50, 204.21),
        ("DE", "Books", 5, 320.00, 64.00),
    ]
    mock_ch_instance = MagicMock()
    mock_ch_instance.query.return_value = mock_query_result
    mock_ch_client.return_value = mock_ch_instance

    response = client.get("/analytics/revenue")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 2
    assert body[0]["country"] == "RO"
    assert body[0]["total_revenue"] == 2450.50