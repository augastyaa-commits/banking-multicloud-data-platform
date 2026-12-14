from pathlib import Path

import pandas as pd
import pytest

SILVER_BORROWERS = Path("data/silver/borrowers")
SILVER_TX = Path("data/silver/loan_transactions")
GOLD_PORTFOLIO = Path("data/gold/fact_loan_portfolio_summary")
GOLD_BORROWERS = Path("data/gold/dim_borrower_credit_metrics")


def test_silver_borrowers_quality():
    assert SILVER_BORROWERS.exists(), "Silver borrowers Parquet directory missing"
    df = pd.read_parquet(SILVER_BORROWERS)

    assert len(df) > 0
    assert df["borrower_id"].is_unique, "Duplicate borrower_id found in Silver"
    assert df["credit_score"].between(300, 900).all(), "Credit score out of valid [300, 900] range"
    assert (df["annual_income"] >= 100000).all(), "Annual income below minimum threshold"
    assert set(df["risk_tier"].unique()).issubset({"LOW", "MEDIUM", "HIGH"})


def test_silver_transactions_quality():
    assert SILVER_TX.exists(), "Silver loan_transactions Parquet directory missing"
    df = pd.read_parquet(SILVER_TX)

    assert len(df) > 0
    assert df["transaction_id"].is_unique, "Duplicate transaction_id found in Silver"
    assert (df["loan_amount"] > 1000).all(), "Invalid loan_amount <= 1000 in Silver"
    assert (df["loan_to_income_ratio"] > 0).all(), "Invalid loan_to_income_ratio"


def test_gold_portfolio_summary_integrity():
    assert GOLD_PORTFOLIO.exists(), "Gold fact_loan_portfolio_summary missing"
    df = pd.read_parquet(GOLD_PORTFOLIO)

    assert len(df) > 0
    assert (df["total_principal_exposure"] > 0).all()

    # Each risk_tier's status_share_pct should sum to ~100%
    tier_shares = df.groupby("risk_tier")["status_share_pct"].sum()
    for tier, total_pct in tier_shares.items():
        assert total_pct == pytest.approx(100.0, abs=0.1), f"{tier} shares sum to {total_pct}"


def test_gold_dim_borrower_metrics_count():
    silver_df = pd.read_parquet(SILVER_BORROWERS)
    gold_df = pd.read_parquet(GOLD_BORROWERS)
    assert len(gold_df) == len(silver_df), "Gold borrower dimension row count mismatch with Silver"