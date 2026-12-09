import json
import os
import time
from typing import Any

import redis
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

# PostgreSQL connection
DB_USER = os.getenv("POSTGRES_USER", "banking_admin")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "banking_pass")
DB_NAME = os.getenv("POSTGRES_DB", "core_banking")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DATABASE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(DATABASE_URL)

# Redis connection
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

CACHE_TTL_SECONDS = 300  # 5-minute TTL for borrower risk profiles


def get_borrower_profile(borrower_id: str) -> dict[str, Any] | None:
    """Fetch borrower profile + loan summary using Cache-Aside (Redis -> Postgres)."""
    cache_key = f"borrower:profile:{borrower_id}"

    # 1. Check Redis cache first
    cached_payload = redis_client.get(cache_key)
    if cached_payload:
        profile = json.loads(cached_payload)
        profile["cache_source"] = "REDIS_HIT"
        return profile

    # 2. Cache miss -> query PostgreSQL OLTP
    query = text("""
        SELECT
            b.borrower_id,
            b.full_name,
            b.city,
            b.annual_income,
            b.credit_score,
            b.risk_tier,
            COUNT(DISTINCT lt.loan_id) AS total_loans,
            COALESCE(SUM(CASE WHEN lt.transaction_type = 'DISBURSEMENT' THEN lt.loan_amount ELSE 0 END), 0) AS total_disbursed
        FROM borrowers b
        LEFT JOIN loan_transactions lt ON b.borrower_id = lt.borrower_id
        WHERE b.borrower_id = :borrower_id
        GROUP BY b.borrower_id, b.full_name, b.city, b.annual_income, b.credit_score, b.risk_tier
    """)

    with engine.connect() as conn:
        row = conn.execute(query, {"borrower_id": borrower_id}).mappings().first()

    if not row:
        return None

    profile = {k: str(v) if not isinstance(v, (str, int, float, type(None))) else v for k, v in dict(row).items()}

    # 3. Populate Redis with TTL
    redis_client.setex(cache_key, CACHE_TTL_SECONDS, json.dumps(profile))
    profile["cache_source"] = "POSTGRES_MISS"
    return profile


def invalidate_borrower_cache(borrower_id: str) -> None:
    """Evict stale cache entry when borrower credit score or loan status updates."""
    redis_client.delete(f"borrower:profile:{borrower_id}")


if __name__ == "__main__":
    with engine.connect() as conn:
        sample_id = conn.execute(text("SELECT borrower_id FROM borrowers LIMIT 1")).scalar()

    t0 = time.perf_counter()
    first_call = get_borrower_profile(sample_id)
    miss_ms = (time.perf_counter() - t0) * 1000

    t1 = time.perf_counter()
    second_call = get_borrower_profile(sample_id)
    hit_ms = (time.perf_counter() - t1) * 1000

    print(f"1st lookup ({first_call['cache_source']}): {miss_ms:.2f} ms -> {first_call}")
    print(f"2nd lookup ({second_call['cache_source']}): {hit_ms:.2f} ms -> {second_call}")