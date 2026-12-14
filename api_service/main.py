from pathlib import Path
from typing import Any

import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from sqlalchemy import text

from api_service.cache import engine, get_borrower_profile

app = FastAPI(
    title="Multi-Cloud Banking Data Platform API",
    description="Real-time borrower risk lookups (Redis + PostgreSQL) and Gold Lakehouse portfolio metrics.",
    version="1.0.0",
)

GOLD_PORTFOLIO_PATH = Path("data/gold/fact_loan_portfolio_summary")
GOLD_BORROWERS_PATH = Path("data/gold/dim_borrower_credit_metrics")


@app.get("/health")
def health_check() -> dict[str, str]:
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "healthy", "database": "connected"}


@app.get("/api/v1/borrowers/{borrower_id}")
def read_borrower_profile(borrower_id: str) -> dict[str, Any]:
    """Serve low-latency borrower risk profile via Redis Cache-Aside -> PostgreSQL."""
    profile = get_borrower_profile(borrower_id)
    if not profile:
        raise HTTPException(status_code=404, detail=f"Borrower {borrower_id} not found")
    return profile


@app.get("/api/v1/analytics/portfolio-summary")
def get_portfolio_summary() -> list[dict[str, Any]]:
    """Serve Gold-layer loan portfolio exposure and delinquency KPIs by risk tier."""
    if not GOLD_PORTFOLIO_PATH.exists():
        raise HTTPException(status_code=503, detail="Gold portfolio dataset not built yet")
    df = pd.read_parquet(GOLD_PORTFOLIO_PATH).drop(columns=["_gold_built_at"], errors="ignore")
    return df.to_dict(orient="records")


@app.get("/api/v1/analytics/top-borrowers")
def get_top_borrowers(limit: int = Query(default=10, ge=1, le=100)) -> list[dict[str, Any]]:
    """Serve top borrowers ranked by total disbursed principal from Gold dimension table."""
    if not GOLD_BORROWERS_PATH.exists():
        raise HTTPException(status_code=503, detail="Gold borrower dimension not built yet")
    df = (
        pd.read_parquet(GOLD_BORROWERS_PATH)
        .drop(columns=["_gold_built_at"], errors="ignore")
        .sort_values(by="total_disbursed_amount", ascending=False)
        .head(limit)
    )
    return df.to_dict(orient="records")