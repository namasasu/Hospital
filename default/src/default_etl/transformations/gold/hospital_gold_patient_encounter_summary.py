from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold Layer - Patient encounter summary with aggregated metrics

@dp.materialized_view(
    name="hospital_gold_patient_encounter_summary",
    comment="Aggregated patient encounter metrics including total encounters, costs, and demographics",
    cluster_by=["state", "gender"],
    schema="""
        patient_id STRING,
        first_name STRING MASK hospital_management.governance.mask_name,
        last_name STRING MASK hospital_management.governance.mask_name,
        gender STRING,
        state STRING,
        city STRING,
        total_encounters BIGINT,
        total_base_cost DECIMAL(20,2),
        total_claim_cost DECIMAL(20,2),
        total_payer_coverage DECIMAL(20,2),
        avg_encounter_duration_hours DOUBLE,
        first_encounter_date TIMESTAMP,
        last_encounter_date TIMESTAMP,
        encounter_types ARRAY<STRING>
    """,
    row_filter="ROW FILTER hospital_management.governance.row_filter_patient_access ON (patient_id, state)"
)
def gold_patient_encounter_summary():
    encounters = spark.read.table("hospital_silver_encounters")
    patients = spark.read.table("hospital_silver_patients")
    organizations = spark.read.table("hospital_silver_organizations")

    # Pseudonymise the patient identifier for the gold layer (framework §8):
    # patient_id_hash = sha2(concat(salt, patient_id), 256), salt from the Restricted vault table
    vault = spark.read.table("hospital_management.governance.patient_id_salt")

    return (
        encounters
        .join(patients, "patient_id", "inner")
        .join(organizations, "organization_id", "left")
        .groupBy(
            patients.patient_id,
            patients.first_name,
            patients.last_name,
            patients.gender,
            patients.state,
            patients.city
        )
        .agg(
            F.count(encounters.encounter_id).alias("total_encounters"),
            F.sum(encounters.base_encounter_cost).alias("total_base_cost"),
            F.sum(encounters.total_claim_cost).alias("total_claim_cost"),
            F.sum(encounters.payer_coverage).alias("total_payer_coverage"),
            F.avg(encounters.duration_hours).alias("avg_encounter_duration_hours"),
            F.min(encounters.encounter_start).alias("first_encounter_date"),
            F.max(encounters.encounter_start).alias("last_encounter_date"),
            F.collect_set(encounters.encounter_class).alias("encounter_types")
        )
        .join(vault, "patient_id", "left")
        .select(
            # Pseudonymised identifier: sha2(concat(salt, patient_id), 256)
            F.sha2(F.concat(F.col("salt"), F.col("patient_id")), 256).alias("patient_id"),
            "first_name",
            "last_name",
            "gender",
            "state",
            "city",
            "total_encounters",
            "total_base_cost",
            "total_claim_cost",
            "total_payer_coverage",
            "avg_encounter_duration_hours",
            "first_encounter_date",
            "last_encounter_date",
            "encounter_types"
        )
    )
