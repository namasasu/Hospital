from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Silver Layer - Cleaned and standardized organization data

@dp.table(
    name="hospital_silver_organizations",
    comment="Cleaned organization/hospital data with standardized fields and data quality checks",
    cluster_by=["state"],
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
@dp.expect("valid_organization_id", "organization_id IS NOT NULL")
@dp.expect("valid_name", "organization_name IS NOT NULL")
def silver_organizations():
    return (
        spark.readStream.table("hospital_bronze_organizations")
        .select(
            F.col("Id").alias("organization_id"),
            F.initcap(F.col("NAME")).alias("organization_name"),
            F.col("ADDRESS").alias("address"),
            F.initcap(F.col("CITY")).alias("city"),
            F.upper(F.col("STATE")).alias("state"),
            F.col("ZIP").cast("string").alias("zip_code"),
            F.col("LAT").cast("double").alias("latitude"),
            F.col("LON").cast("double").alias("longitude")
        )
    )
