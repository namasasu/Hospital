# default

This folder defines all source code for the default (hospital) pipeline:

- `explorations/`: Ad-hoc notebooks used to explore the data processed by this pipeline.
- `transformations/`: All dataset definitions and transformations.
- `utilities/` (optional): Utility functions and Python modules used in this pipeline.
- `data_sources/` (optional): View definitions describing the source data for this pipeline.

## Getting Started

To get started, go to the `transformations` folder -- most of the relevant source code lives there:

* By convention, every dataset under `transformations` is in a separate file, organized by medallion layer:
  - `bronze/`: raw ingestion from `hospital_management.bronze` (patients, organizations, payers, procedures, encounters)
  - `silver/`: cleaned and standardized hospital datasets
  - `gold/`: analytics materialized views (organization performance, payer coverage, patient cost/journey, procedure trends)
  - `ml/`: readmission risk feature engineering and predictions
  Read more about the syntax at https://docs.databricks.com/dlt.html.
* If you're using the workspace UI, use `Run file` to run and preview a single transformation.
* The pipeline is not bundle-managed: run it with `databricks pipelines start 45dc6c2a-135b-483e-a78e-95d211b08476` (or the Run button in the pipeline UI).

For more tutorials and reference material, see https://docs.databricks.com/dlt.
