import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Ensure project root is importable when running `python spark_etl/ingest_bronze.py`
sys.path.append(str(Path(__file__).resolve().parents[1]))
from spark_etl.watermark import get_watermark, update_watermark

load_dotenv()

DB_USER = os.getenv("POSTGRES_USER", "banking_admin")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "banking_pass")
DB_NAME = os.getenv("POSTGRES_DB", "core_banking")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")

JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
JDBC_JAR = str(Path("jars/postgresql-42.7.4.jar").resolve())
BRONZE_BASE_PATH = Path("data/bronze")

TABLES = ["borrowers", "loan_transactions"]


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("BankingLakehouse-BronzeIngestion")
        .master("local[*]")
        .config("spark.jars", JDBC_JAR)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def ingest_table_incremental(spark: SparkSession, table_name: str, batch_id: str) -> int:
    last_wm = get_watermark(table_name)
    pushdown_query = f"(SELECT * FROM {table_name} WHERE updated_at > TIMESTAMPTZ '{last_wm}') AS src"

    df = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", pushdown_query)
        .option("user", DB_USER)
        .option("password", DB_PASS)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    row_count = df.count()
    if row_count == 0:
        print(f"[{table_name}] No new/updated rows since {last_wm}. Skipping.")
        return 0

    ingested_at = datetime.now(timezone.utc)
    ingest_date = ingested_at.strftime("%Y-%m-%d")

    bronze_df = (
        df.withColumn("_ingested_at", F.lit(ingested_at))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_system", F.lit("postgres_core_banking"))
        .withColumn("ingest_date", F.lit(ingest_date))
    )

    output_path = str(BRONZE_BASE_PATH / table_name)
    (
        bronze_df.write.mode("append")
        .partitionBy("ingest_date")
        .parquet(output_path)
    )

    max_wm_dt = df.agg(F.max("updated_at")).collect()[0][0]
    new_wm = max_wm_dt.astimezone(timezone.utc).isoformat()
    update_watermark(table_name, new_wm)

    print(f"[{table_name}] Ingested {row_count} rows -> {output_path} | Watermark: {new_wm}")
    return row_count


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    batch_id = str(uuid.uuid4())

    print(f"Starting Bronze incremental ingestion (batch_id={batch_id})...")
    try:
        for table in TABLES:
            ingest_table_incremental(spark, table, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()