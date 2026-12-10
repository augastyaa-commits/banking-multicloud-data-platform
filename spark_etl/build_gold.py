from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

SILVER_BASE = Path("data/silver")
GOLD_BASE = Path("data/gold")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("BankingLakehouse-GoldAggregations")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def build_fact_loan_portfolio(tx_silver: DataFrame) -> DataFrame:
    """Collapse transaction events to the latest state per loan and aggregate portfolio KPIs."""
    latest_loan_window = Window.partitionBy("loan_id").orderBy(F.col("created_at").desc())

    latest_loans = (
        tx_silver.withColumn("_rn", F.row_number().over(latest_loan_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    tier_totals = latest_loans.groupBy("risk_tier").agg(
        F.count("loan_id").alias("tier_total_loans")
    )

    portfolio_fact = (
        latest_loans.groupBy("risk_tier", "loan_status")
        .agg(
            F.count("loan_id").alias("loan_count"),
            F.round(F.sum("loan_amount"), 2).alias("total_principal_exposure"),
            F.round(F.avg("interest_rate"), 2).alias("avg_interest_rate"),
            F.round(F.avg("loan_to_income_ratio"), 4).alias("avg_loan_to_income_ratio"),
        )
        .join(tier_totals, on="risk_tier", how="inner")
        .withColumn(
            "status_share_pct",
            F.round((F.col("loan_count") / F.col("tier_total_loans")) * 100, 2),
        )
        .withColumn("_gold_built_at", F.lit(datetime.now(timezone.utc)))
        .drop("tier_total_loans")
        .orderBy("risk_tier", "loan_status")
    )

    output_path = str(GOLD_BASE / "fact_loan_portfolio_summary")
    portfolio_fact.write.mode("overwrite").parquet(output_path)
    print(f"[gold.fact_loan_portfolio_summary] Written {portfolio_fact.count()} rows -> {output_path}")
    return portfolio_fact


def build_dim_borrower_metrics(borrowers_silver: DataFrame, tx_silver: DataFrame) -> DataFrame:
    """Build a borrower-level analytical dimension combining credit profile and loan behavior."""
    borrower_loan_stats = tx_silver.groupBy("borrower_id").agg(
        F.countDistinct("loan_id").alias("total_loans"),
        F.round(
            F.sum(F.when(F.col("transaction_type") == "DISBURSEMENT", F.col("loan_amount")).otherwise(0)),
            2,
        ).alias("total_disbursed_amount"),
        F.count(F.when(F.col("transaction_type") == "REPAYMENT", 1)).alias("repayment_events_count"),
        F.max(F.when(F.col("loan_status") == "DELINQUENT", 1).otherwise(0)).alias("has_delinquent_loan"),
    )

    dim_borrowers = (
        borrowers_silver.select(
            "borrower_id", "full_name", "city", "annual_income", "credit_score", "risk_tier"
        )
        .join(borrower_loan_stats, on="borrower_id", how="left")
        .fillna(
            {
                "total_loans": 0,
                "total_disbursed_amount": 0.0,
                "repayment_events_count": 0,
                "has_delinquent_loan": 0,
            }
        )
        .withColumn("_gold_built_at", F.lit(datetime.now(timezone.utc)))
    )

    output_path = str(GOLD_BASE / "dim_borrower_credit_metrics")
    dim_borrowers.write.mode("overwrite").parquet(output_path)
    print(f"[gold.dim_borrower_credit_metrics] Written {dim_borrowers.count()} rows -> {output_path}")
    return dim_borrowers


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("Building Gold layer analytical tables...")
    try:
        borrowers_silver = spark.read.parquet(str(SILVER_BASE / "borrowers"))
        tx_silver = spark.read.parquet(str(SILVER_BASE / "loan_transactions"))

        portfolio_df = build_fact_loan_portfolio(tx_silver)
        dim_df = build_dim_borrower_metrics(borrowers_silver, tx_silver)

        print("\n--- Gold: Loan Portfolio Risk Summary ---")
        portfolio_df.drop("_gold_built_at").show(truncate=False)

        print("--- Gold: Top 5 Borrowers by Disbursed Amount ---")
        dim_df.drop("_gold_built_at").orderBy(F.col("total_disbursed_amount").desc()).show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()