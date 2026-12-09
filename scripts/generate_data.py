import os
import random
import uuid
from datetime import datetime, timedelta, timezone

import pandas as pd
from dotenv import load_dotenv
from faker import Faker
from sqlalchemy import create_engine, text

# 1. Setup & Reproducibility
load_dotenv()
Faker.seed(42)
random.seed(42)
fake = Faker("en_IN")

DB_USER = os.getenv("POSTGRES_USER", "banking_admin")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "banking_pass")
DB_NAME = os.getenv("POSTGRES_DB", "core_banking")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")

DATABASE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(DATABASE_URL)


def derive_risk_tier(credit_score: int) -> tuple[str, float]:
    """Map credit score to risk tier and base annual interest rate."""
    if credit_score >= 750:
        return "LOW", round(random.uniform(8.25, 10.50), 2)
    elif credit_score >= 600:
        return "MEDIUM", round(random.uniform(11.00, 14.50), 2)
    return "HIGH", round(random.uniform(15.00, 21.00), 2)


def generate_borrowers(num_borrowers: int = 500) -> pd.DataFrame:
    """Generate realistic borrower master records matching OLTP constraints."""
    now = datetime.now(timezone.utc)
    records = []

    for _ in range(num_borrowers):
        credit_score = random.randint(350, 880)
        risk_tier, _ = derive_risk_tier(credit_score)
        created_at = now - timedelta(days=random.randint(15, 180), hours=random.randint(0, 23))
        updated_at = created_at + timedelta(days=random.randint(0, 14))

        records.append({
            "borrower_id": str(uuid.uuid4()),
            "full_name": fake.name(),
            "email": fake.unique.email(),
            "city": fake.city(),
            "annual_income": round(random.uniform(150000.00, 3500000.00), 2),
            "credit_score": credit_score,
            "risk_tier": risk_tier,
            "created_at": created_at,
            "updated_at": min(updated_at, now),
        })

    return pd.DataFrame(records)


def generate_loan_transactions(borrowers_df: pd.DataFrame, num_loans: int = 800) -> pd.DataFrame:
    """Generate chronological loan lifecycle transactions linked to valid borrowers."""
    now = datetime.now(timezone.utc)
    borrower_rows = borrowers_df.to_dict("records")
    tx_records = []

    for _ in range(num_loans):
        borrower = random.choice(borrower_rows)
        loan_id = str(uuid.uuid4())
        loan_amount = round(random.uniform(25000.00, 1500000.00), 2)
        term_months = random.choice([12, 24, 36, 48, 60])
        _, interest_rate = derive_risk_tier(borrower["credit_score"])

        # Initial disbursement event
        event_time = borrower["created_at"] + timedelta(days=random.randint(1, 10))
        if event_time > now:
            event_time = now - timedelta(days=2)

        tx_records.append({
            "transaction_id": str(uuid.uuid4()),
            "loan_id": loan_id,
            "borrower_id": borrower["borrower_id"],
            "loan_amount": loan_amount,
            "interest_rate": interest_rate,
            "term_months": term_months,
            "loan_status": "ACTIVE",
            "created_at": event_time,
            "updated_at": event_time,
            "transaction_type": "DISBURSEMENT",
        })

        # Subsequent lifecycle events
        num_followups = random.randint(1, 5)
        current_status = "ACTIVE"

        for step in range(num_followups):
            if current_status in ("CLOSED", "REJECTED"):
                break

            event_time = event_time + timedelta(days=random.randint(15, 32))
            if event_time > now:
                break

            roll = random.random()
            if borrower["risk_tier"] == "HIGH" and roll < 0.25:
                tx_type = "DEFAULT_NOTICE"
                current_status = "DELINQUENT"
            elif roll < 0.10:
                tx_type = "FEE"
            else:
                tx_type = "REPAYMENT"
                if step == num_followups - 1 and random.random() < 0.30:
                    current_status = "CLOSED"

            tx_records.append({
                "transaction_id": str(uuid.uuid4()),
                "loan_id": loan_id,
                "borrower_id": borrower["borrower_id"],
                "loan_amount": loan_amount,
                "interest_rate": interest_rate,
                "term_months": term_months,
                "loan_status": current_status,
                "created_at": event_time,
                "updated_at": event_time,
                "transaction_type": tx_type,
            })

    return pd.DataFrame(tx_records)


def main():
    print("Generating synthetic core banking dataset...")
    borrowers_df = generate_borrowers(num_borrowers=500)
    transactions_df = generate_loan_transactions(borrowers_df, num_loans=800)

    with engine.begin() as conn:
        borrowers_df.to_sql("borrowers", conn, if_exists="append", index=False, chunksize=500)
        transactions_df.to_sql("loan_transactions", conn, if_exists="append", index=False, chunksize=500)

        b_count = conn.execute(text("SELECT COUNT(*) FROM borrowers")).scalar()
        t_count = conn.execute(text("SELECT COUNT(*) FROM loan_transactions")).scalar()

    print(f"Ingestion complete -> borrowers: {b_count} rows | loan_transactions: {t_count} rows")


if __name__ == "__main__":
    main()