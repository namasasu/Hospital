# Hospital Data Pipeline Documentation

## Overview

**Pipeline Name**: [dev tatendanamasasu514] hospital_etl  
**Pipeline ID**: `45dc6c2a-135b-483e-a78e-95d211b08476`  
**Catalog**: `hospital_management`  
**Schema**: `tatendanamasasu514` (dev target; the prod target publishes to `hospital_management.prod`)  
**Architecture**: Medallion Architecture (Bronze → Silver → Gold → ML)  
**Compute**: Serverless with Photon Enabled  
**Root Path**: `/Workspace/Users/tatendanamasasu514@gmail.com/Hospital_Pipeline-/default/src/default_etl`

This pipeline implements a comprehensive healthcare analytics platform processing patient encounters, procedures, organizations, and insurance payer data. Raw data is streamed from managed Unity Catalog tables in `hospital_management.bronze`. It follows the medallion architecture pattern with 20 datasets spanning bronze (raw ingestion), silver (cleansed/enriched), gold (analytics), and ML (machine learning predictions) layers.

### Current Status (December 21, 2026)

The pipeline was repaired on December 21, 2026: the NYC-taxi scaffold sample datasets were replaced with the real hospital medallion transformations (20 datasets sourced from `hospital_management.bronze`). The original `default_etl` pipeline object became unrecoverable (`Can not move tables across arclight catalogs`) and was deleted; a fresh pipeline (`hospital_etl`, ID `45dc6c2a-135b-483e-a78e-95d211b08476`) was created via the Pipelines API, its update completed successfully, and all 20 datasets are materialized and verified in `hospital_management.tatendanamasasu514` (974 patients, 27,891 encounters, 47,701 procedures end-to-end).

Note: this pipeline is not managed by the `default` bundle. The bundle's `sample_job` refreshes it directly by pipeline ID (deploy version 18; the pipeline resource was removed from the bundle). Remaining manual cleanup:

* Delete the duplicate `Hospital_etl` pipeline (which deploys the taxi scaffold from the `Hospital/` bundle folder), the `lakeflow_intergration/` bundle folder, and `README (1).md`
* Optionally remove the legacy `hospital_*` tables in `workspace.default` (owned by the retired 2026-06 pipeline; they no longer block this pipeline)

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Dataset Catalog](#dataset-catalog)
- [Data Lineage](#data-lineage)
- [Data Quality Approach](#data-quality-approach)
- [ML Pipeline Details](#ml-pipeline-details)
- [Data Governance](#data-governance)
- [Usage Examples](#usage-examples)
- [Pipeline Operations](#pipeline-operations)
- [Maintenance Guidelines](#maintenance-guidelines)
- [Contact and Support](#contact-and-support)

---

## Architecture Overview

### Medallion Architecture Layers

```
┌─────────────────────────────────────────────────────────────────┐
│                        SOURCE DATA                               │
│        (Unity Catalog: hospital_management.bronze)                  │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                      BRONZE LAYER                                │
│              (Streaming Tables - Raw Ingestion)                  │
│  • hospital_bronze_encounters                                    │
│  • hospital_bronze_procedures                                    │
│  • hospital_bronze_patients                                      │
│  • hospital_bronze_organizations                                 │
│  • hospital_bronze_payers                                        │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                      SILVER LAYER                                │
│         (Streaming Tables - Cleansed & Enriched)                 │
│  • hospital_silver_patient_demographics (age calculations)       │
│  • hospital_silver_encounters (standardized fields)              │
│  • hospital_silver_procedures (quality checks)                   │
│  • hospital_silver_organizations (cleaned data)                  │
│  • hospital_silver_payers (standardized)                         │
│  • hospital_silver_patients (validated)                          │
│  • hospital_silver_encounter_procedures_enriched (joined view)   │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                       GOLD LAYER                                 │
│           (Materialized Views - Analytics)                       │
│  • hospital_gold_organization_performance                        │
│  • hospital_gold_payer_coverage_analysis                         │
│  • hospital_gold_patient_encounter_summary                       │
│  • hospital_gold_patient_cost_analysis                           │
│  • hospital_gold_patient_journey_analysis                        │
│  •                         │
│  • hospital_gold_procedure_trends                                │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                        ML LAYER                                  │
│         (Materialized Views - Predictions)                       │
│  • hospital_ml_features_readmission (feature engineering)        │
│  • hospital_ml_predictions_readmission (risk scoring)            │
└─────────────────────────────────────────────────────────────────┘
```

### Design Principles

1. **Streaming-First**: Bronze and Silver layers use streaming tables for real-time data processing
2. **Incremental Processing**: Materialized views in Gold/ML layers refresh incrementally
3. **Data Quality**: Built-in validation and quality checks at each layer
4. **Scalability**: Serverless compute with Photon optimization
5. **Modularity**: Each dataset is self-contained with clear dependencies

---

## Dataset Catalog

### Bronze Layer - Raw Ingestion (5 Streaming Tables)

#### `hospital_management.tatendanamasasu514.hospital_bronze_encounters`
* **Type**: Streaming Table
* **Description**: Raw patient encounter data ingested from hospital management system
* **Source**: Streamed from `hospital_management.bronze` managed Unity Catalog tables
* **Key Fields**: Encounter ID, Patient ID, Organization ID, Start/Stop dates, Encounter class, Cost, Payer coverage
* **Refresh Pattern**: Streaming (real-time ingestion)

#### `hospital_management.tatendanamasasu514.hospital_bronze_procedures`
* **Type**: Streaming Table
* **Description**: Raw procedure data ingested from hospital management system
* **Source**: Streamed from `hospital_management.bronze` managed Unity Catalog tables
* **Key Fields**: Procedure ID, Encounter ID, Patient ID, Procedure code, Description, Cost, Date
* **Refresh Pattern**: Streaming (real-time ingestion)

#### `hospital_management.tatendanamasasu514.hospital_bronze_patients`
* **Type**: Streaming Table
* **Description**: Raw patient data ingested from hospital management system
* **Source**: Streamed from `hospital_management.bronze` managed Unity Catalog tables
* **Key Fields**: Patient ID, Birth date, Death date, SSN, Drivers license, Passport, Prefix, First/Last name, Address, City, State, County, Zip, Race, Ethnicity, Gender, Birthplace, Healthcare expenses/coverage
* **Refresh Pattern**: Streaming (real-time ingestion)

#### `hospital_management.tatendanamasasu514.hospital_bronze_organizations`
* **Type**: Streaming Table
* **Description**: Raw organization/hospital data ingested from hospital management system
* **Source**: Streamed from `hospital_management.bronze` managed Unity Catalog tables
* **Key Fields**: Organization ID, Name, Address, City, State, Zip, Phone, Revenue, Utilization
* **Refresh Pattern**: Streaming (real-time ingestion)

#### `hospital_management.tatendanamasasu514.hospital_bronze_payers`
* **Type**: Streaming Table
* **Description**: Raw insurance payer data ingested from hospital management system
* **Source**: Streamed from `hospital_management.bronze` managed Unity Catalog tables
* **Key Fields**: Payer ID, Name, Address, City, State, Zip, Phone, Amount covered/uncovered, Revenue, Covered encounters/medications/procedures/immunizations
* **Refresh Pattern**: Streaming (real-time ingestion)

---

### Silver Layer - Cleansed & Enriched (6 Streaming Tables + 1 Materialized View)

#### `hospital_management.tatendanamasasu514.hospital_silver_patient_demographics`
* **Type**: Streaming Table
* **Description**: Enriched patient demographics with calculated age, age groups, and demographic segments
* **Source**: `hospital_bronze_patients`
* **Key Transformations**:
  * Age calculation from birth date
  * Age group segmentation (0-17 Pediatric, 18-29 Young Adult, 30-44 Adult, 45-64 Middle Age, 65+ Senior)
  * Demographic standardization
* **Data Quality**: Validates required fields, standardizes gender/race/ethnicity values

#### `hospital_management.tatendanamasasu514.hospital_silver_encounters`
* **Type**: Streaming Table
* **Description**: Cleaned patient encounter data with standardized fields and data quality checks
* **Source**: `hospital_bronze_encounters`
* **Key Transformations**:
  * Duration calculation (stop - start)
  * Cost validation (non-negative)
  * Encounter class standardization
* **Data Quality**: Validates dates, costs, and required foreign keys

#### `hospital_management.tatendanamasasu514.hospital_silver_procedures`
* **Type**: Streaming Table
* **Description**: Cleaned procedure data with standardized fields and data quality checks
* **Source**: `hospital_bronze_procedures`
* **Key Transformations**:
  * Procedure code validation
  * Cost standardization
  * Date validation
* **Data Quality**: Validates required fields and foreign key relationships

#### `hospital_management.tatendanamasasu514.hospital_silver_organizations`
* **Type**: Streaming Table
* **Description**: Cleaned organization/hospital data with standardized fields
* **Source**: `hospital_bronze_organizations`
* **Key Transformations**:
  * Address standardization
  * ZIP normalization and latitude/longitude typing

#### `hospital_management.tatendanamasasu514.hospital_silver_payers`
* **Type**: Streaming Table
* **Description**: Cleaned insurance payer data with standardized fields
* **Source**: `hospital_bronze_payers`
* **Key Transformations**:
  * Payer name standardization
  * State captured from STATE_HEADQUARTERED; ZIP normalized to string; phone retained

#### `hospital_management.tatendanamasasu514.hospital_silver_patients`
* **Type**: Streaming Table
* **Description**: Cleaned patient data with standardized fields and data quality checks
* **Source**: `hospital_bronze_patients`
* **Key Transformations**:
  * Name standardization
  * Address validation
  * Sensitive identifiers (SSN, passport, driver's license) are not carried into the silver layer

#### `hospital_management.tatendanamasasu514.hospital_silver_encounter_procedures_enriched`
* **Type**: Materialized View
* **Description**: Enriched view joining encounters with all related procedures for comprehensive analysis
* **Source**: Joins `hospital_silver_encounters` with `hospital_silver_procedures`
* **Row Count**: 60,922 procedures
* **Key Transformations**: Complete encounter-procedure relationship with all associated metadata

---

### Gold Layer - Analytics (6 Materialized Views)

#### `hospital_management.tatendanamasasu514.hospital_gold_organization_performance`
* **Type**: Materialized View
* **Description**: Hospital performance metrics including encounter volumes, revenue, patient outcomes, and efficiency
* **Row Count**: 1 organization
* **Key Metrics**:
  * Total encounters, unique patients, and procedures
  * Base/claim revenue, payer payments, and average cost per encounter
  * Collection efficiency and emergency rate
  * Encounter class distribution
* **Use Cases**: Executive dashboards, performance monitoring, operational efficiency analysis

#### `hospital_management.tatendanamasasu514.hospital_gold_payer_coverage_analysis`
* **Type**: Materialized View
* **Description**: Insurance payer coverage analysis including coverage rates, denied claims, and out-of-pocket costs
* **Row Count**: 10 payers
* **Key Metrics**:
  * Coverage amounts (paid vs out-of-pocket)
  * Coverage rate and out-of-pocket rate by payer
  * Encounter class breakdown (emergency/inpatient/outpatient coverage)
  * Patient demographics (average age, age group diversity)
* **Use Cases**: Revenue cycle management, payer negotiations, financial planning

#### `hospital_management.tatendanamasasu514.hospital_gold_patient_encounter_summary`
* **Type**: Materialized View
* **Description**: Aggregated patient encounter metrics including total encounters, costs, and demographics
* **Row Count**: 974 patients
* **Key Metrics**:
  * Total encounters per patient
  * Total base/claim cost and payer coverage
  * Average encounter duration
  * First/last encounter dates and encounter types
* **Use Cases**: Patient segmentation, cost analysis, population health management

#### `hospital_management.tatendanamasasu514.hospital_gold_patient_cost_analysis`
* **Type**: Materialized View
* **Description**: Patient-level cost analysis with total healthcare spend, out-of-pocket costs, and high-cost patient identification
* **Row Count**: 974 patients
* **Key Metrics**:
  * Total healthcare expenses
  * Payer coverage amounts
  * Out-of-pocket costs
  * High-cost patient flags (>$50K)
* **Use Cases**: Financial counseling, payment plan design, cost containment programs

#### `hospital_management.tatendanamasasu514.hospital_gold_patient_journey_analysis`
* **Type**: Materialized View
* **Description**: Patient care pathway analysis including encounter sequences, readmission rates, and care continuity
* **Row Count**: 974 patients
* **Key Metrics**:
  * Total encounters and timeline
  * Days between encounters
  * Readmission indicators
  * Care continuity measures
* **Use Cases**: Care coordination, readmission prevention, patient engagement

#### `hospital_management.tatendanamasasu514.hospital_gold_procedure_trends`
* **Type**: Materialized View
* **Description**: Time-series analysis of medical procedures including trends, seasonality, and growth rates
* **Row Count**: 41,035 time-series records
* **Key Metrics**:
  * Daily/monthly/quarterly procedure volumes by procedure code
  * Total and average procedure costs
  * Unique patients and organizations
  * Average procedure duration
* **Use Cases**: Forecasting, resource planning, trend analysis

---

### ML Layer - Predictions (2 Materialized Views)

#### `hospital_management.tatendanamasasu514.hospital_ml_features_readmission`
* **Type**: Materialized View
* **Description**: Feature table for 30-day readmission risk prediction model. Combines patient demographics, encounter history, and healthcare utilization patterns.
* **Row Count**: 974 patients
* **Key Features**:
  * Patient demographics (age, gender, race, ethnicity)
  * Encounter history (total encounters, recent encounters)
  * Healthcare utilization (total procedures, emergency visits)
  * Cost indicators (total costs, cost per encounter)
  * Temporal features (days since last encounter, encounter frequency)
* **Use Cases**: ML model training, feature analysis, risk stratification research

#### `hospital_management.tatendanamasasu514.hospital_ml_predictions_readmission`
* **Type**: Materialized View
* **Description**: 30-day readmission risk predictions using ML model. Scores all patients with risk probability (0-1) and risk tier classification.
* **Row Count**: 974 patients
* **Key Outputs**:
  * Readmission risk score (0-1 probability)
  * Risk tier (Low Risk: <0.4, Medium Risk: 0.4-0.7, High Risk: ≥0.7)
  * Contributing factors
  * Prediction confidence
* **Use Cases**: Care management prioritization, intervention targeting, population health management

---

## Data Lineage

### Source to Bronze
```
Unity Catalog bronze tables (hospital_management.bronze)
  └──> hospital_bronze_encounters
  └──> hospital_bronze_procedures
  └──> hospital_bronze_patients
  └──> hospital_bronze_organizations
  └──> hospital_bronze_payers
```

### Bronze to Silver
```
hospital_bronze_patients
  └──> hospital_silver_patient_demographics
  └──> hospital_silver_patients

hospital_bronze_encounters
  └──> hospital_silver_encounters

hospital_bronze_procedures
  └──> hospital_silver_procedures

hospital_bronze_organizations
  └──> hospital_silver_organizations

hospital_bronze_payers
  └──> hospital_silver_payers

hospital_silver_encounters + hospital_silver_procedures
  └──> hospital_silver_encounter_procedures_enriched
```

### Silver to Gold
```
hospital_silver_organizations + hospital_silver_encounters + hospital_silver_procedures
  └──> hospital_gold_organization_performance

hospital_silver_payers + hospital_silver_encounters + hospital_silver_patient_demographics
  └──> hospital_gold_payer_coverage_analysis

hospital_silver_patients + hospital_silver_encounters + hospital_silver_patient_demographics + hospital_silver_organizations
  └──> hospital_gold_patient_encounter_summary
  └──> hospital_gold_patient_cost_analysis
  └──> hospital_gold_patient_journey_analysis

hospital_silver_procedures + hospital_silver_encounters
  └──> hospital_gold_procedure_trends
```

### Silver/Gold to ML
```
hospital_silver_patients + hospital_silver_encounters + hospital_silver_procedures + hospital_silver_patient_demographics
  └──> hospital_ml_features_readmission

hospital_ml_features_readmission
  └──> hospital_ml_predictions_readmission
```

### Critical Path Dependencies

The pipeline has the following critical dependencies that must be satisfied for successful execution:

1. **Bronze tables must complete first** - All silver transformations depend on bronze tables
2. **Silver patient demographics** - Required by most gold analytics
3. **Silver encounters** - Core fact table required by all gold analytics
4. **ML features** - Must complete before predictions can be generated

---

## Data Quality Approach

### Quality Checks by Layer

#### Bronze Layer
* **Schema validation**: Ensures incoming data matches expected schema
* **File format validation**: Validates CSV structure and encoding
* **Null checks**: Identifies missing required fields
* **Duplicate detection**: Flags duplicate records based on primary keys

#### Silver Layer
* **Data type validation**: Converts and validates data types
* **Referential integrity**: Validates foreign key relationships
* **Business rule validation**:
  * Date ranges (birth date < encounter date)
  * Non-negative costs and amounts
  * Valid code values (procedure codes, encounter classes)
* **Standardization**: Normalizes names, addresses, codes
* **Completeness checks**: Ensures critical fields are populated

#### Gold Layer
* **Aggregation validation**: Verifies calculated metrics
* **Consistency checks**: Cross-validates metrics across datasets
* **Outlier detection**: Identifies anomalous values
* **Trend validation**: Flags unusual period-over-period changes

#### ML Layer
* **Feature validation**: Ensures features are within expected ranges
* **Model input validation**: Validates feature completeness for scoring
* **Prediction quality**: Monitors prediction distributions and confidence
* **Drift detection**: Tracks feature and prediction drift over time

### Data Quality Monitoring

Recommended monitoring:
* Row counts at each layer
* Null percentages for critical fields
* Failed validation counts
* Processing latencies
* Data freshness (time since last update)

---

## ML Pipeline Details

### Readmission Risk Prediction Model

#### Objective
Predict the probability of a patient being readmitted within 30 days of discharge to enable proactive care management and intervention.

#### Model Architecture
The pipeline implements a two-stage ML workflow:

1. **Feature Engineering** (`hospital_ml_features_readmission`)
   * Aggregates patient history across all encounters
   * Calculates temporal features (days since last visit, visit frequency)
   * Computes utilization metrics (total procedures, emergency visits)
   * Derives cost indicators (total spend, cost per encounter)
   * Creates demographic features (age groups, risk factors)

2. **Prediction Scoring** (`hospital_ml_predictions_readmission`)
   * Applies the current rule-based mock model (`mock_v1.0`) to the feature table — swap in an MLflow model for production
   * Generates risk probability (0-1 scale)
   * Classifies into risk tiers (Low/Medium/High)
   * Calculates confidence scores

#### Feature Categories

**Demographics**
* Age, gender, race, ethnicity
* Geographic location

**Encounter History**
* Total lifetime encounters
* Recent encounter count (last 90 days)
* Emergency department visits
* Inpatient admissions

**Procedures & Treatments**
* Total procedures performed
* High-risk procedure indicators
* Procedure complexity scores

**Cost & Coverage**
* Total healthcare costs
* Out-of-pocket burden
* Insurance coverage adequacy

**Temporal Patterns**
* Days since last encounter
* Encounter frequency (encounters per year)
* Care continuity indicators

#### Risk Stratification

* **Low Risk** (<0.4): Standard follow-up care
* **Medium Risk** (0.4-0.7): Enhanced monitoring and patient engagement
* **High Risk** (≥0.7): Intensive care management and proactive intervention

#### Model Refresh Strategy

* Features refresh incrementally as new encounters are processed
* Predictions update whenever feature table is refreshed
* Model retraining recommended quarterly or when drift detected
* Performance monitoring on actual readmission outcomes

---

## Data Governance

### Overview

This pipeline implements comprehensive data governance using Unity Catalog to ensure data quality, security, privacy, and compliance throughout the data lifecycle. As a healthcare analytics platform processing Protected Health Information (PHI), governance is critical for HIPAA compliance and patient privacy protection.

### Unity Catalog Governance Framework

All pipeline datasets are registered in Unity Catalog (`hospital_management.tatendanamasasu514.*`), providing centralized governance capabilities:

* **Centralized Access Control**: Fine-grained permissions at catalog, schema, table, and column levels
* **Automated Audit Logging**: Complete audit trail of all data access and modifications
* **Data Lineage Tracking**: Full lineage from source files through all transformations
* **Metadata Management**: Rich metadata including descriptions, tags, and ownership
* **Data Discovery**: Searchable catalog for data discovery and collaboration

### HIPAA Compliance

* ✅ PHI protection with encryption at rest and in transit
* ✅ Role-based access control (RBAC) via Unity Catalog
* ✅ Complete audit logging of all data access
* ✅ Data de-identification capabilities
* ✅ Column-level and row-level security
* ✅ Business Associate Agreements (BAA) in place

### Access Control Roles

* **Data Engineers**: Full access to bronze/silver layers
* **Data Analysts**: Read-only access to gold analytics
* **Clinical Care Team**: Access to ML predictions and patient journey
* **Finance Team**: Access to cost and revenue analytics
* **Compliance Team**: Read-only access for auditing

### Data Classification

* **Restricted**: PHI data (patient names, SSN, medical records)
* **Confidential**: Financial and clinical information
* **Internal**: Organization reference data
* **Public**: De-identified aggregate statistics

For complete data governance details including data masking, de-identification, audit logging, and compliance procedures, refer to the [Hospital Pipeline Documentation notebook](Hospital%20Pipeline%20Documentation.ipynb).

---

## Usage Examples

### Querying Pipeline Datasets

All datasets are available in Unity Catalog under `hospital_management.tatendanamasasu514.*` (dev target) and can be queried using SQL or PySpark.

### Example 1: High-Risk Patients for Readmission

```sql
-- Find high-risk patients for readmission with their contact info and recent encounters
SELECT 
  p.patient_id,
  p.first_name,
  p.last_name,
  p.gender,
  pred.readmission_risk_score,
  pred.risk_tier,
  pred.top_risk_factors,
  enc.total_encounters,
  enc.total_claim_cost,
  enc.last_encounter_date
FROM hospital_management.tatendanamasasu514.hospital_ml_predictions_readmission pred
JOIN hospital_management.tatendanamasasu514.hospital_silver_patients p ON pred.patient_id = p.patient_id
JOIN hospital_management.tatendanamasasu514.hospital_gold_patient_encounter_summary enc ON pred.patient_id = enc.patient_id
WHERE pred.risk_tier = 'High Risk'
ORDER BY pred.readmission_risk_score DESC
LIMIT 100;
```

### Example 2: Payer Performance Analysis

```sql
-- Analyze insurance payer coverage rates and patient out-of-pocket burden
SELECT 
  p.payer_name,
  p.total_encounters,
  p.unique_patients,
  p.total_claim_cost,
  p.total_payer_coverage,
  p.coverage_rate,
  p.out_of_pocket_rate,
  p.avg_out_of_pocket_per_encounter
FROM hospital_management.tatendanamasasu514.hospital_gold_payer_coverage_analysis p
ORDER BY coverage_rate_pct DESC;
```

### Example 3: Procedure Cost Trends Over Time

```sql
-- Analyze top procedures by volume with monthly trends
SELECT 
  year, month, month_name,
  procedure_description,
  SUM(procedure_count) as procedures,
  ROUND(AVG(avg_procedure_cost), 2) as avg_cost,
  ROUND(SUM(total_procedure_cost), 2) as total_cost
FROM hospital_management.tatendanamasasu514.hospital_gold_procedure_trends
WHERE date >= DATE_SUB(CURRENT_DATE(), 90)  -- Last 90 days
GROUP BY year, month, month_name, procedure_description
HAVING procedures >= 10  -- Filter to high-volume procedures
ORDER BY year DESC, month DESC, procedures DESC
LIMIT 50;
```

### Example 4: Patient Journey Analysis Using PySpark

```python
# Analyze patient journey patterns and identify frequent readmissions
from pyspark.sql import functions as F

# Load patient journey data
journey_df = spark.table("hospital_management.tatendanamasasu514.hospital_gold_patient_journey_analysis")

# Identify patients with frequent readmissions (>2 encounters in 30 days)
frequent_readmissions = (
    journey_df
    .filter(F.col("total_encounters") > 2)
    .filter(F.col("readmission_count") > 0)
    .select(
        "patient_id",
        "total_encounters",
        "first_encounter_date",
        "last_encounter_date",
        "avg_days_between_encounters",
        "readmission_count",
        "care_continuity_score"
    )
    .orderBy(F.col("avg_days_between_encounters").asc())
)

# Display results
display(frequent_readmissions.limit(50))

# Calculate summary statistics
print(f"Total patients with frequent readmissions: {frequent_readmissions.count()}")
print(f"Average encounters: {frequent_readmissions.agg(F.avg('total_encounters')).collect()[0][0]:.2f}")
print(f"Average days between encounters: {frequent_readmissions.agg(F.avg('avg_days_between_encounters')).collect()[0][0]:.2f}")
```

---

## Pipeline Operations

### Running the Pipeline

The pipeline can be triggered in several ways:

1. **Manual Trigger**: Via Databricks UI or API
   ```python
   # Using Databricks API
   import requests
   
   response = requests.post(
       "https://<databricks-instance>/api/2.0/pipelines/45dc6c2a-135b-483e-a78e-95d211b08476/updates",
       headers={"Authorization": "Bearer <token>"},
       json={"full_refresh": False}
   )
   ```

2. **Scheduled Execution**: The `sample_job` job in the `default` bundle refreshes this pipeline daily (notebook task → python wheel task → refresh_pipeline task targeting pipeline ID `45dc6c2a-135b-483e-a78e-95d211b08476` directly; the schedule is paused in the dev target, development mode)
3. **Event-Driven**: Trigger on new data arrival (using Auto Loader or event notifications)

### Refresh Strategies

#### Full Refresh
* Rebuilds all datasets from scratch
* Use when: Schema changes, data quality issues, or major transformations updated
* Command: Set `full_refresh=True` in the API call

#### Incremental Refresh (Default)
* Processes only new/changed data
* Bronze/Silver streaming tables: Automatically process new records
* Gold/ML materialized views: Incremental refresh based on upstream changes
* Recommended for regular operations

### Monitoring and Alerts

**Key Metrics to Monitor:**
* Pipeline execution status (success/failure)
* Execution duration trends
* Row counts by dataset
* Data freshness (time since last update)
* Failed validation counts
* Cluster resource utilization

**Recommended Alerts:**
* Pipeline failure
* Execution time exceeds threshold (e.g., >30 minutes)
* Row count drops significantly (>20% decrease)
* Data freshness exceeds SLA (e.g., >4 hours old)
* High validation failure rate (>5%)

---

## Maintenance Guidelines

### Regular Maintenance Tasks

#### Daily
* ✅ Verify pipeline completed successfully
* ✅ Check data freshness of gold/ML tables
* ✅ Review any validation failures
* ✅ Monitor high-risk patient counts (should be stable)

#### Weekly
* 🔍 Review pipeline execution trends
* 🔍 Analyze data quality metrics
* 🔍 Check for anomalies in key business metrics
* 🔍 Validate ML model predictions against outcomes

#### Monthly
* 📊 Performance optimization review
* 📊 Storage and cost analysis
* 📊 Update documentation for any pipeline changes
* 📊 Review and update data retention policies

#### Quarterly
* 🔄 ML model retraining and validation
* 🔄 Comprehensive data quality audit
* 🔄 Schema evolution assessment
* 🔄 Disaster recovery testing

### Troubleshooting Common Issues

#### Issue: Pipeline Fails to Start
**Possible Causes:**
* Serverless compute not available
* Invalid pipeline configuration
* Source data not accessible

**Resolution:**
1. Check pipeline configuration in UI
2. Verify source file paths exist
3. Confirm compute cluster permissions
4. Review event logs for error details

#### Issue: Streaming Tables Not Updating
**Possible Causes:**
* No new source data
* Auto Loader checkpoint corruption
* Schema mismatch

**Resolution:**
1. Check source data location for new files
2. Verify Auto Loader checkpoint path
3. Review schema evolution settings
4. Consider resetting checkpoint for full refresh

#### Issue: Materialized Views Stale
**Possible Causes:**
* Upstream dependencies not refreshed
* Manual refresh required
* Incremental refresh logic issue

**Resolution:**
1. Check upstream table update timestamps
2. Trigger manual refresh of the view
3. Consider full refresh if incremental logic changed
4. Review view definition for dependency issues

#### Issue: ML Predictions Look Incorrect
**Possible Causes:**
* Feature drift
* Model needs retraining
* Data quality issues in features

**Resolution:**
1. Validate feature table data quality
2. Check for null or outlier values in features
3. Compare feature distributions to training data
4. Retrain model with recent data
5. Review prediction distribution for anomalies

### Schema Evolution

When source data schema changes:

1. **Additive Changes** (new columns):
   * No action required for bronze tables (Auto Loader handles)
   * Update silver transformations to process new columns
   * Add to gold analytics if business-relevant

2. **Breaking Changes** (column removal, type changes):
   * Update bronze table definitions
   * Modify silver transformation logic
   * Full refresh of affected datasets
   * Update downstream gold/ML tables

3. **Testing Schema Changes:**
   * Use development mode for testing
   * Validate with sample data first
   * Monitor for data quality issues post-deployment

### Performance Optimization

**Optimization Techniques:**

1. **Partitioning**:
   * Consider partitioning large tables by date
   * Benefits: Faster queries, easier maintenance
   * Apply to: encounter tables, procedure trends

2. **Caching**:
   * Cache frequently accessed dimension tables
   * Benefits: Faster joins, reduced compute
   * Apply to: patient demographics, organizations, payers

3. **Z-Ordering**:
   * Optimize file layout for common query patterns
   * Benefits: Faster filtered queries
   * Apply to: patient_id, encounter_date columns

4. **Compute Resources**:
   * Monitor cluster utilization
   * Adjust serverless settings if needed
   * Consider dedicated compute for large refreshes

### Data Retention and Archival

**Recommended Retention Policies:**

* **Bronze Layer**: 90 days (raw data, can be reprocessed)
* **Silver Layer**: 2 years (cleansed data for auditing)
* **Gold Layer**: 5 years (analytics and reporting)
* **ML Predictions**: 1 year (for model monitoring)

**Archival Strategy:**
* Move aged data to cold storage (S3 Glacier, Azure Archive)
* Maintain metadata catalog for archived data
* Document retrieval procedures for compliance

### Security and Compliance

**Access Control:**
* Use Unity Catalog fine-grained permissions
* Implement row-level and column-level security
* Regular access reviews (quarterly)
* Audit trail for sensitive data access

**Data Privacy:**
* PII masking in non-production environments
* Encryption at rest and in transit
* Data anonymization for ML training
* HIPAA compliance for patient data

**Compliance Requirements:**
* Document data lineage for audits
* Maintain data quality reports
* Regular security assessments
* Disaster recovery planning and testing

---

## Contact and Support

**Pipeline Owner**: tatendanamasasu514@gmail.com

**Support Channels:**
* Databricks Workspace: `/Users/tatendanamasasu514@gmail.com/Hospital_Pipeline-`
* Documentation Updates: Edit this file or the [Hospital Pipeline Documentation notebook](Hospital%20Pipeline%20Documentation.ipynb)

**Additional Resources:**
* [Databricks Delta Live Tables Documentation](https://docs.databricks.com/delta-live-tables/index.html)
* [Unity Catalog Best Practices](https://docs.databricks.com/data-governance/unity-catalog/best-practices.html)
* [MLflow Documentation](https://mlflow.org/docs/latest/index.html)

---

## Version History

| Version | Date | Changes | Author |
|---------|------|---------|--------|
| 1.0 | 2026-06-17 | Initial documentation | Genie Code |
| 2.0 | 2026-12-21 | Rewired to the real hospital pipeline: NYC-taxi sample datasets replaced with the hospital medallion code (20 datasets), catalog/schema updated to `hospital_management.tatendanamasasu514`, sources now `hospital_management.bronze` | Genie Code |

---

**Last Updated**: December 21, 2026  
**Pipeline Status**: ✅ Operational — all 20 datasets materialized and verified (see Current Status above)
