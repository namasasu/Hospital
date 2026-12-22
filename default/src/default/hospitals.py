from databricks.sdk.runtime import spark
from pyspark.sql import DataFrame


def show_silver_patients() -> DataFrame:
    """Return the cleaned patient data produced by the hospital pipeline."""
    return spark.read.table("hospital_silver_patients")
