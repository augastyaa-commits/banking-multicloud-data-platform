python spark_etl/transform_silver.py && python -c "
from pyspark.sql import SparkSession
spark = SparkSession.builder.master('local[*]').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
df = spark.read.parquet('data/silver/loan_transactions')
df.select('loan_id', 'risk_tier', 'transaction_type', 'loan_amount', 'loan_to_income_ratio', 'loan_status').show(5, truncate=False)
"