import pandas as pd
from fastapi.testclient import TestClient

from api_service.cache import invalidate_borrower_cache
from api_service.main import app

client = TestClient(app)


def test_health_endpoint():
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "healthy"


def test_portfolio_summary_endpoint():
    resp = client.get("/api/v1/analytics/portfolio-summary")
    assert resp.status_code == 200
    payload = resp.json()
    assert isinstance(payload, list) and len(payload) > 0
    assert {"risk_tier", "loan_status", "loan_count", "total_principal_exposure"}.issubset(
        payload[0].keys()
    )


def test_borrower_cache_aside_flow():
    sample_id = pd.read_parquet("data/gold/dim_borrower_credit_metrics")["borrower_id"].iloc[0]
    invalidate_borrower_cache(sample_id)

    first = client.get(f"/api/v1/borrowers/{sample_id}")
    assert first.status_code == 200
    assert first.json()["cache_source"] == "POSTGRES_MISS"

    second = client.get(f"/api/v1/borrowers/{sample_id}")
    assert second.status_code == 200
    assert second.json()["cache_source"] == "REDIS_HIT"


def test_unknown_borrower_returns_404():
    resp = client.get("/api/v1/borrowers/00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 404