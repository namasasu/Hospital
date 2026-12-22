from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Governance Layer - Minor-flag lookup for POPIA s28 row filters.
# Feeds hospital_management.governance.row_filter_adults_only, which filters
# minors' rows out of gold/ML analytics for non-exempt principals.
#
# IMPORTANT: this table must NOT carry column masks or row filters of its own.
# Row-filter functions scan it at query time, and a policy indirectly referring
# to another table with policies is unsupported
# (UNSUPPORTED_NESTED_ROW_OR_COLUMN_ACCESS_POLICY). Protection is by grants
# only (owner / Information Officer).

@dp.materialized_view(
    name="hospital_management.governance.minor_patient_hashes",
    comment="Hashed ids of patients under 18 (POPIA s28). Recomputed on every pipeline refresh so minors age in/out automatically. Grants-only protection; no masks/row filters allowed on this table (nested access-policy restriction)."
)
def minor_patient_hashes():
    demographics = spark.read.table("hospital_silver_patient_demographics")
    vault = spark.read.table("hospital_management.governance.patient_id_salt")
    return (
        demographics
        .join(vault, "patient_id", "inner")
        .withColumn(
            "patient_id_hash",
            F.sha2(F.concat(F.col("salt"), F.col("patient_id")), 256)
        )
        .filter(F.col("age") < 18)
        .select("patient_id_hash")
    )
