from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Gold Layer - Patient Cost Analysis

@dp.materialized_view(
    name="hospital_gold_patient_cost_analysis",
    comment="Patient-level cost analysis with total healthcare spend, out-of-pocket costs, and high-cost patient identification",
    cluster_by=["age_group", "state"],
    schema="""
        patient_id STRING,
        first_name STRING MASK hospital_management.governance.mask_name,
        last_name STRING MASK hospital_management.governance.mask_name,
        age BIGINT,
        age_group STRING,
        gender STRING,
        race STRING,
        state STRING,
        city STRING,
        is_deceased BOOLEAN,
        encounter_count BIGINT,
        procedure_count BIGINT,
        total_encounter_cost DECIMAL(20,2),
        total_procedure_cost DECIMAL(20,2),
        total_healthcare_spend DECIMAL(21,2),
        total_payer_coverage DECIMAL(20,2),
        out_of_pocket_cost DECIMAL(21,2),
        coverage_percentage DECIMAL(27,2),
        cost_rank_in_age_group INT,
        high_cost_patient BOOLEAN
    """,
    row_filter="ROW FILTER hospital_management.governance.row_filter_patient_access ON (patient_id, state)"
)
def gold_patient_cost_analysis():
    encounters = spark.read.table("hospital_silver_encounters")
    patients = spark.read.table("hospital_silver_patient_demographics")
    procedures = spark.read.table("hospital_silver_procedures")

    # Calculate procedure costs by patient
    procedure_costs = (
        procedures
        .groupBy("patient_id")
        .agg(
            F.sum("base_cost").alias("total_procedure_cost"),
            F.count("*").alias("procedure_count")
        )
    )

    # Calculate encounter costs by patient
    patient_costs = (
        encounters
        .groupBy("patient_id")
        .agg(
            F.sum("base_encounter_cost").alias("total_encounter_cost"),
            F.sum("total_claim_cost").alias("total_claim_cost"),
            F.sum("payer_coverage").alias("total_payer_coverage"),
            F.count("encounter_id").alias("encounter_count")
        )
        .withColumn(
            "out_of_pocket_cost",
            F.col("total_claim_cost") - F.col("total_payer_coverage")
        )
        .withColumn(
            "coverage_percentage",
            F.round((F.col("total_payer_coverage") / F.col("total_claim_cost")) * 100, 2)
        )
    )

    # Join with demographics
    result = (
        patients
        .join(patient_costs, "patient_id", "left")
        .join(procedure_costs, "patient_id", "left")
        .withColumn(
            "total_healthcare_spend",
            F.coalesce(F.col("total_claim_cost"), F.lit(0)) + F.coalesce(F.col("total_procedure_cost"), F.lit(0))
        )
    )

    # Rank patients by cost within age group
    window_spec = Window.partitionBy("age_group").orderBy(F.desc("total_healthcare_spend"))

    # Pseudonymise the patient identifier for the gold layer (framework §8):
    # patient_id_hash = sha2(concat(salt, patient_id), 256), salt from the Restricted vault table
    vault = spark.read.table("hospital_management.governance.patient_id_salt")

    return (
        result
        .join(vault, "patient_id", "left")
        .withColumn("cost_rank_in_age_group", F.row_number().over(window_spec))
        .withColumn(
            "high_cost_patient",
            F.when(F.col("total_healthcare_spend") > 50000, True).otherwise(False)
        )
        .select(
            # Pseudonymised identifier: sha2(concat(salt, patient_id), 256)
            F.sha2(F.concat(F.col("salt"), F.col("patient_id")), 256).alias("patient_id"),
            "first_name",
            "last_name",
            "age",
            "age_group",
            "gender",
            "race",
            "state",
            "city",
            "is_deceased",
            "encounter_count",
            "procedure_count",
            "total_encounter_cost",
            "total_procedure_cost",
            "total_healthcare_spend",
            "total_payer_coverage",
            "out_of_pocket_cost",
            "coverage_percentage",
            "cost_rank_in_age_group",
            "high_cost_patient"
        )
    )
