from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

BRONZE_BASE = Path("data/bronze")
SILVER_BASE = Path("data/silver")
QUARANTINE_BASE = SILVER_BASE / "_quarantine"


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("BankingLakehouse-SilverTransform")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def deduplicate_latest(df: DataFrame, pk_col: str) -> DataFrame:
    """Keep the most recent version of each entity across all Bronze batches."""
    window_spec = Window.partitionBy(pk_col).orderBy(
        F.col("updated_at").desc(), F.col("_ingested_at").desc()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def transform_borrowers(spark: SparkSession) -> DataFrame:
    raw_df = spark.read.parquet(str(BRONZE_BASE / "borrowers"))
    dedup_df = deduplicate_latest(raw_df, "borrower_id")

    valid_cond = (
        F.col("borrower_id").isNotNull()
        & F.col("email").isNotNull()
        & (F.col("annual_income") >= 100000)
        & F.col("credit_score").between(300, 900)
        & F.col("risk_tier").isin("LOW", "MEDIUM", "HIGH")
    )

    quarantine_df = dedup_df.filter(~valid_cond)
    if quarantine_df.count() > 0:
        quarantine_df.write.mode("append").parquet(str(QUARANTINE_BASE / "borrowers"))

    silver_df = (
        dedup_df.filter(valid_cond)
        .withColumn("full_name", F.trim(F.col("full_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("city", F.initcap(F.trim(F.col("city"))))
        .withColumn("_silver_processed_at", F.lit(datetime.now(timezone.utc)))
        .drop("ingest_date")
    )

    output_path = str(SILVER_BASE / "borrowers")
    silver_df.write.mode("overwrite").parquet(output_path)
    print(f"[silver.borrowers] Written {silver_df.count()} clean rows -> {output_path}")
    return silver_df


def transform_loan_transactions(spark: SparkSession, borrowers_silver: DataFrame) -> DataFrame:
    raw_df = spark.read.parquet(str(BRONZE_BASE / "loan_transactions"))
    dedup_df = deduplicate_latest(raw_df, "transaction_id")

    valid_cond = (
        F.col("transaction_id").isNotNull()
        & F.col("loan_id").isNotNull()
        & F.col("borrower_id").isNotNull()
        & (F.col("loan_amount") > 1000)
        & (F.col("interest_rate") >= 0)
        & (F.col("term_months") > 0)
        & F.col("loan_status").isin("ACTIVE", "DELINQUENT", "REJECTED", "CLOSED")
        & F.col("transaction_type").isin("DISBURSEMENT", "REPAYMENT", "FEE", "DEFAULT_NOTICE")
    )

    quarantine_df = dedup_df.filter(~valid_cond)
    if quarantine_df.count() > 0:
        quarantine_df.write.mode("append").parquet(str(QUARANTINE_BASE / "loan_transactions"))

    borrower_income = borrowers_silver.select("borrower_id", "annual_income", "risk_tier")

    silver_df = (
        dedup_df.filter(valid_cond)
        .join(borrower_income, on="borrower_id", how="inner")
        .withColumn(
            "loan_to_income_ratio",
            F.round(F.col("loan_amount") / F.col("annual_income"), 4),
        )
        .withColumn("event_year_month", F.date_format(F.col("created_at"), "yyyy-MM"))
        .withColumn("_silver_processed_at", F.lit(datetime.now(timezone.utc)))
        .drop("annual_income", "ingest_date")
    )

    output_path = str(SILVER_BASE / "loan_transactions")
    silver_df.write.mode("overwrite").partitionBy("event_year_month").parquet(output_path)
    print(f"[silver.loan_transactions] Written {silver_df.count()} clean rows -> {output_path}")
    return silver_df


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("Starting Silver layer transformations...")
    try:
        borrowers_silver = transform_borrowers(spark)
        transform_loan_transactions(spark, borrowers_silver)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()