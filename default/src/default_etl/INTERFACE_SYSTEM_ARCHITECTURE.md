# Interface System Architecture — hospital_etl

Comprehensive design for a bidirectional interface system around the `hospital_etl` Spark Declarative Pipeline (pipeline id `45dc6c2a-135b-483e-a78e-95d211b08476`): **feeding** data into the pipeline's dataframes from external hospital systems, and **receiving** information out of them for consumers — while preserving every POPIA control already enforced in the pipeline (column masks, combined minors/province row filter, pseudonymised ids, salt vault, retention evidence log).

Companion documents: `DATA_GOVERNANCE_FRAMEWORK.md` (governance policy), `CHECKLIST_clinical_phi_readers.md` (exemption group), `PIPELINE_DOCUMENTATION.md` (pipeline ops).

---

## 1. Purpose and scope

The pipeline today is a **closed loop**: Synthea raw tables in `hospital_management.bronze.*` → bronze → silver → gold → ML. This design turns it into an **open loop**:

* **Inbound (feed):** hospital source systems (EHR extracts, admissions/discharge messages, lab feeds, partner APIs, streaming events) land data that enters the pipeline at the **bronze layer** through governed landing paths.
* **Outbound (receive):** consumers (dashboards, Genie agents, applications, model serving, external partners via Delta Sharing) read the pipeline's **gold/ML dataframes** through policy-aware Unity Catalog interfaces.

Scope boundary: the interface system does **not** modify the medallion transformations themselves — it standardises the entry and exit ramps around them.

---

## 2. Current pipeline state (interface baseline)

Publishing to `hospital_management.tatendanamasasu514` (dev; prod target schema `prod`), 17 source files / 21 datasets:

| Layer | Datasets | Dataframe interface | Identifiers |
| --- | --- | --- | --- |
| Raw sources | `hospital_management.bronze.{patients, organizations, payers, procedures, encounters}` | External read-only tables (Synthea UPPERCASE columns) | raw ids |
| Bronze (5 STs) | `hospital_bronze_*` (`bronze_ingestion.py`) | append-only streaming tables, `ingestion_date` | raw ids |
| Silver (6 STs + 1 MV) | `hospital_silver_{patients, patient_demographics, encounters, procedures, encounter_procedures, organizations, payers}` + `hospital_silver_encounter_procedures_enriched` MV | cleaned, conformant records; **the identifiable layer** | raw `patient_id` |
| Gold (6 MVs) | patient-level: `cost_analysis`, `encounter_summary`, `journey_analysis`; aggregates: `organization_performance`, `payer_coverage_analysis`, `procedure_trends` | analytics dataframes, rebuilt from silver each refresh | **pseudonymised** `patient_id` (salted SHA-256) |
| ML (2 MVs) | `hospital_ml_features_readmission`, `hospital_ml_predictions_readmission` | feature + prediction dataframes | pseudonymised `patient_id` |
| Governance | `governance.minor_patient_hashes` (MV, pipeline-owned), `governance.patient_id_salt` (vault), `governance.principal_region_scope`, `governance.retention_evidence_log`, functions `phi_exempt`/`mask_*`/`row_filter_patient_access` | policy-free lookups + evidence store | hashed ids only |

**Live controls any interface must respect:** column masks on silver patient tables and gold patient MVs (names → `[MASKED]`, dates/geo → NULL); combined row filter `row_filter_patient_access(pid, region)` on all 5 patient-level gold/ML MVs (minors excluded + province scoping via `principal_region_scope`); owner-only salt vault.

---

## 3. Architecture overview

```text
 =============================== INBOUND (FEED) ===============================

 Hospital systems        Partner/SaaS apps        Event streams
 (EHR, ADT, labs)        (CRM, billing APIs)      (admissions events)
      │ files/SFTP            │ REST push              │ Kafka / Event Hubs
      ▼                        ▼                        ▼
 ┌───────────────────────────────────────────────────────────────┐
 │  LANDING ZONE — Unity Catalog volume per feed                  │
 │  hospital_management.landing_<feed>  (raw, append-only,        │
 │  immutable evidence of what arrived, retention-enforced)       │
 └───────────────────────────────┬───────────────────────────────┘
                                 │  Auto Loader / read_files (bronze_ingestion.py pattern)
                                 ▼
 ┌─────────────────┐   ┌──────────────────┐   ┌────────────────────┐
 │ BRONZE (5 STs)  │──▶│ SILVER (STs+MV) │──▶│ GOLD (6 MVs)       │──┐
 │ raw + ingest ts │   │ cleaned, masked │   │ pseudonymised ids  │  │
 └─────────────────┘   └──────────────────┘   └────────────────────┘  │
                                  │              ┌────────────────────┐│
                                  │              │ ML (features, preds)│◀
                                  │              └────────────────────┘│
                                  ▼                                     │
                     ┌──────────────────────────┐                     │
                     │ GOVERNANCE (surgical)     │◀────────────────────┘
                     │ salt vault ⋈ silver       │  vault backfill job BEFORE
                     │ minor lookup MV           │  gold/ML refresh
                     │ region scope table         │
                     │ retention evidence log     │
                     └──────────────────────────┘

 =============================== OUTBOUND (RECEIVE) ===========================

 ┌──────────────┐ ┌────────────┐ ┌───────────────┐ ┌────────────┐ ┌──────────────┐
 │ AI/BI        │ │ Genie      │ │ Databricks    │ │ Model      │ │ Delta Sharing│
 │ dashboards   │ │ agent      │ │ Apps (API)   │ │ Serving    │ │ (partners)   │
 └──────┬───────┘ └─────┬──────┘ └──────┬────────┘ └─────┬──────┘ └──────┬───────┘
        └───────────────┴──────────┬────────────┴───────────┴─────────────┘
                                    ▼
                 Policy-aware reads of GOLD / ML tables via Unity Catalog
                 (masks + row filters apply to every consumer identity)
 ```

---

## 4. Inbound: feeding data into the pipeline

### 4.1 Landing zone design

Every feed gets a **UC volume** under `hospital_management` (e.g., `landing_admissions`, `landing_labs`) — never direct writes into bronze tables. Rationale:

* **Immutability and evidence**: the landing copy is the legal record of what arrived (POPIA s 16 information quality; feeds retention § 9).
* **Decoupling**: source systems push on their schedule; the pipeline ingests on its schedule. A failed transformation never loses data and can be replayed.
* **Schema safety**: malformed payloads quarantine in the landing/bad-record path instead of poisoning streaming tables.

Access: source systems (or a Databricks App acting as an API gateway) get **write-only** volume access via service principals; the pipeline owner has read access. No human principals write to landing.

### 4.2 Feed pattern selection

| Feed type | Pattern | Lands in | Bronze ingestion |
| --- | --- | --- | --- |
| Batch files (CSV/JSON/Parquet extracts, SFTP drops) | **Auto Loader** (`cloudFiles`) on a landing volume | `landing_<feed>/` | new ST per feed in `bronze_ingestion.py` |
| API push (partner posts records) | **Databricks App** REST endpoint → writes to landing volume (files or Delta append) | `landing_<feed>/` | same Auto Loader path |
| Real-time events (admissions/discharges) | **Kafka / Event Hubs** streaming | stream source (no landing files) | streaming ST, exactly-once, watermark windows |
| SaaS systems (if any) | **Lakeflow Connect** managed pipeline into bronze-adjacent schema | connector target table | silver reads connector output directly |
| DB extracts from existing hospital DB | **Lakehouse Federation** (JDBC foreign catalog) — read-only, no data copied until bronze | foreign catalog view | bronze ST reads federated table |

Default recommendation: **files + Auto Loader** for batch feeds (simplest, replayable, matches the existing `bronze_ingestion.py` pattern) and **Kafka/Event Hubs** only where sub-minute latency is a genuine requirement.

### 4.3 Bronze extension contract (how a new feed plugs into the dataframes)

For each new entity stream, add one streaming table to the bronze layer (Python source, same pattern as existing `bronze_ingestion.py`):

1. New ST `hospital_bronze_<feed>` defined with Auto Loader over `landing_<feed>`, append-only, `ingestion_date` generated column, expectations for non-null business keys and valid payload envelope.
2. Records failing expectations quarantine (drop + warn), never silently loaded — matches framework § 10.
3. Governed tags applied on creation: `layer=bronze`, `contains_pii` per content, `source_system=<feed>`, `refresh_cadence` per feed.
4. Silver conformance table `hospital_silver_<feed>` (or extends an existing silver entity) maps the bronze dataframe to the canonical model: snake_case columns, standardised codes (ICD/SNOMED), typed dates, and **`patient_id` in raw form** (silver is the identifiable layer by design).

### 4.4 The critical sequencing rule — salt vault backfill

**Any feed that introduces new patient ids must backfill `governance.patient_id_salt` BEFORE the next gold/ML refresh.** The gold/ML dataframes hash `patient_id = sha2(concat(salt, patient_id), 256)` via a LEFT JOIN on the vault; a missing salt produces a NULL hash, and the patient vanishes from (or corrupts joins in) every patient-level gold/ML table.

The interface system therefore runs, per refresh cycle: `new-feed-patients → INSERT INTO governance.patient_id_salt SELECT patient_id, md5(concat(patient_id, rand())) FROM silver_patients WHERE patient_id NOT IN vault` — scheduled as a job task **between** the feed/silver update and the gold/ML refresh (or as a pipeline-upstream job the pipeline refresh depends on). The same applies to any new organisations/payers ids if they later become hash-vaulted.

Minors need no special handling: `governance.minor_patient_hashes` is a pipeline-owned MV refreshed with the pipeline, so a newly arrived under-18 patient is excluded from non-exempt consumers automatically on the next refresh.

### 4.5 Schema contracts and change management

* Each feed publishes a **schema contract** (columns, types, permitted codes, nullability) documented in `hospital_management.default.data_dictionary`, versioned with the bundle in Git.
* Breaking changes flow through: landing (new folder version) → bronze schema evolution (streaming-table evolution rules apply) → silver mapping update → gold impact assessment. Additive columns are safe; type changes need a migration review.
* Contract tests: expectations on bronze STs act as executable contracts; failures alert the data engineering team.

---

## 5. Outbound: receiving information from the pipeline

### 5.1 Consumer pattern selection

| Consumer | Pattern | Reads | Notes |
| --- | --- | --- | --- |
| Executive/clinical dashboards | **AI/BI dashboards** on gold MVs | gold aggregates + patient-level (masked) | masks/row filters apply per viewer identity automatically |
| Self-service Q&A | **Genie agent** over gold tables | gold (+ limited silver for trusted analysts) | one agent for management, one for clinical, scoped by grants |
| Operational application (e.g., readmission worklist) | **Databricks App** (SQL over UC) or JDBC/ODBC | gold/ML MVs | app service principal gets `SELECT` only; row filters evaluate per app user when the app queries with the user's identity (on-behalf-of) |
| Real-time risk scores to clinical systems | **Model Serving** endpoint (batch-scored predictions initially) | `hospital_ml_predictions_readmission` | start with scheduled batch export; move to online endpoint + feature lookup when latency demands |
| External partners / research collaboration | **Delta Sharing** (or Clean Rooms) | shared subsets of gold aggregates | sharing is a policy decision: only de-identified aggregate views by default; Restricted data requires IO approval (framework § 8 egress rule) |
| Data science teams | Notebooks on silver (governed) or gold | silver for identifiable model work under grants; gold for analytics | no notebook copies of PHI; pseudonymised ids standard |

### 5.2 Policy-aware consumption — the key property

Because every consumer path goes through **Unity Catalog**, the existing controls apply with zero extra work per consumer:

* Column masks evaluate with the **consumer's** principal: `clinical_phi_readers` members and the pipeline owner see real names/dates; everyone else sees `[MASKED]`/NULL.
* The row filter `row_filter_patient_access(pid, region)` runs per query: minors excluded for everyone non-exempt; principals with rows in `governance.principal_region_scope` see only their provinces.
* Aggregate gold MVs (organization performance, payer coverage, procedure trends) carry no patient-level dataframes, so they are safe for wider distribution.

**No consumer ever receives raw patient ids.** Gold/ML carry salted SHA-256 hashes only; re-identification requires the owner-only vault `governance.patient_id_salt`, which no consumer principal can read. Apps that need to act on a specific patient (e.g., a readmission worklist) must do so through the clinical app's own governed mapping, granted by the IO case-by-case (a deliberate exception recorded in the operators register).

### 5.3 Feedback loop (closing the loop)

Outbound usage can feed back inbound: app-collected outcomes (e.g., actual readmissions confirmed by clinicians, intervention records) are a **new inbound feed** — landing volume → bronze → silver → they join the ML feature dataframes, improving the next prediction cycle. This is the same interface contract as any external feed (§ 4), which is the point: one pattern, many sources.

---

## 6. Governance invariants (non-negotiable rules for any interface)

1. **Vault before gold**: new patient ids backfilled into the salt vault before any gold/ML refresh (§ 4.4).
2. **Policies in source, not ALTER**: masks and row filters on pipeline tables are declared in pipeline source code; external `ALTER TABLE ... SET MASK/ROW FILTER` on pipeline-managed tables breaks refresh reproducibility.
3. **Policy-free lookups only in policy functions**: no row-filter/mask function may scan a table that itself carries policies (UC nested-policy restriction) — new governance lookups follow the `minor_patient_hashes` / `principal_region_scope` grants-only pattern.
4. **One row filter per table**: scope logic composes into `row_filter_patient_access`, never a second filter.
5. **Tags at birth**: every new table gets governed tags (`contains_pii`, `layer`, `owner_team`, `source_system`, `refresh_cadence`) and `class.*` column tags for PII columns before it serves any consumer.
6. **No PHI in transit artifacts**: no PHI in notebook outputs, job logs, evidence `details` fields, or alert messages (framework § 8).
7. **Landing is raw but governed**: landing volumes carry `contains_pii=true` tags and land inside the retention job's scope; nothing lands outside the governed catalog.
8. **DSAR path stays open**: any new silver entity with patient data must be added to `DSAR_SILVER_TABLES` in the `retention_enforcement` notebook so s 24 destruction covers it.

---

## 7. Operating model

* **Everything as code**: all interface components (bronze STs, silver mappings, landing volume definitions, apps, jobs) live in the `Hospital_Pipeline-` Declarative Automation Bundle, deployed with `bundle deploy --target dev|prod`. Prod deploy → prod schema (`hospital_management.prod`) with the same governance functions created by the environment setup.
* **Environment promotion**: dev (`tatendanamasasu514` schema) → prod (`prod` schema), promoted through Git PR review; the Git folder must stay clean (no `.venv` or symlinked artifacts inside the repo — sync failures).
* **Job topology** (all in Jobs, paused/unpaused per environment):
  1. `retention_enforcement` (weekly, paused in dev) — § 9 retention + s 24 destruction.
  2. Vault backfill task (per § 4.4, runs before pipeline refresh).
  3. `hospital_etl` pipeline refresh (daily when unpaused) — bronze→gold/ML dataframes.
  4. Feed-specific import jobs where a connector/push can't stream directly.
* **Monitoring and alerts**: pipeline update failures, expectation violation rates (quality § 10), landing-zone freshness (feed stopped pushing), retention job success, and access anomalies — SQL alerts on `system.*` tables plus evidence-log checks.
* **Access model**: operators (data engineering) own deployment; IO approves consumer grants; `clinical_phi_readers` membership is the only unmasking path; app service principals are least-privilege and inventoried in the operators register (§ 15).

---

## 8. POPIA compliance mapping (interface-specific)

| Obligation | Interface control |
| --- | --- |
| s 8 accountability | IO sign-off per new feed and per new consumer grant; operators register |
| s 10–12 minimality | Feeds deliver only agreed schema-contract fields; no extra columns ingested |
| s 14 retention | Landing + bronze inside retention_enforcement scope; evidence log |
| s 16 quality | Bronze expectations quarantine bad feeds; freshness alerts |
| s 19–20 security | UC masks/row filters on every consumer path; write-only landing grants |
| s 24/25 subject rights | DSAR runbook extends to new silver entities; zero-rows verification |
| s 26 special PI (health) | Clinical feeds land tagged `contains_pii=true`; restricted consumer grants |
| s 28 children | Minors row filter auto-applies to new patients on next refresh |
| s 57/72 cross-border | Delta Sharing only of IO-approved de-identified aggregates; no restricted outbound |

---

## 9. Phased roadmap

| Phase | Deliverable | Exit criterion |
| --- | --- | --- |
| 1 — Foundations (now) | This architecture; governance controls live; retention automation | Document approved by IO; pipeline controls verified |
| 2 — First inbound feed | Landing volume + bronze ST + silver mapping for one real hospital feed (recommend: daily EHR extract as files) + vault backfill job | End-to-end feed refresh with expectations green and hashed ids verified |
| 3 — First outbound consumers | AI/BI dashboard pack + Genie agent on gold; `clinical_phi_readers` group live | Consumer sees masked/filtered data correctly as non-exempt principal |
| 4 — Operational loop | Databricks App readmission worklist reading ML predictions; outcome feedback feed | App users act on pseudonymised ids; outcomes land via § 4 contract |
| 5 — Partner egress | Delta Sharing of aggregate gold views (IO approved) | Recipient receives only de-identified aggregates; sharing audited |

---

## 10. Assumptions and open decisions

* The first real feed is assumed to be a **batch file extract** from a hospital system; streaming (Kafka) and SaaS (Lakeflow Connect) paths are designed but not required in Phase 2.
* Consumers are internal-first; partner sharing is deliberately last (Phase 5) pending IO policy.
* Predictions serve **batch-first**; an online serving endpoint is deferred until latency requirements are real.
* `retention_enforcement` job and pipeline daily refresh remain paused in dev until promotion.
