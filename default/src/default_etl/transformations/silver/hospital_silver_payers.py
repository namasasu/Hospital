from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Silver Layer - Cleaned and standardized insurance payer data

@dp.table(
    name="hospital_silver_payers",
    comment="Cleaned insurance payer data with standardized fields and data quality checks",
    cluster_by=["state"],
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
@dp.expect("valid_payer_id", "payer_id IS NOT NULL")
@dp.expect("valid_payer_name", "payer_name IS NOT NULL")
def silver_payers():
    return (
        spark.readStream.table("hospital_bronze_payers")
        .select(
            F.col("Id").alias("payer_id"),
            F.initcap(F.col("NAME")).alias("payer_name"),
            F.col("ADDRESS").alias("address"),
            F.initcap(F.col("CITY")).alias("city"),
            F.upper(F.col("STATE_HEADQUARTERED")).alias("state"),
            F.col("ZIP").cast("string").alias("zip_code"),
            F.col("PHONE").alias("phone")
        )
    )
