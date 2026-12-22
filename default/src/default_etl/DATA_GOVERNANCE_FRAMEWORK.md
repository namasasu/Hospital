# Hospital Pipeline — Data Governance Framework

**Version:** 1.0 | **Date:** 22 December 2026 | **Status:** Approved for implementation
**Owner:** Information Officer (POPIA) / Data Platform Owner (technical)

**Scope:** the `[dev tatendanamasasu514] hospital_etl` Spark Declarative Pipeline (id `45dc6c2a-135b-483e-a78e-95d211b08476`), the `hospital_management` catalog (bronze → silver → gold → ml layers), the raw source schema `hospital_management.bronze`, and the `default` Declarative Automation Bundle that schedules it.

---

## 1. Purpose and Scope

This framework defines how personal and health information flowing through the hospital pipeline is classified, protected, quality-assured, retained, audited, and disposed of, in compliance with South African law. It applies to every dataset the pipeline publishes (bronze, silver, gold, and ML layers), the jobs that refresh them, and every consumer with access to the `hospital_management` catalog.

**Current data status:** the pipeline currently processes Synthea-generated **synthetic** test data (20 datasets, verified complete on 2026-12-21). POPIA protects personal information of identifiable natural persons, so synthetic records are not strictly "personal information" — however, this pipeline is production-shaped. All controls in this framework are implemented **now**, so that real patient data can be loaded later without rework. Treat every table as if it contained real PHI.

---

## 2. South African Regulatory Landscape

| Instrument | What it governs | Key obligations for this pipeline |
| --- | --- | --- |
| **POPIA** — Protection of Personal Information Act 4 of 2013 (in force since 1 July 2020; Regulator enforcement since 1 July 2021) | All processing of personal information | The eight lawful-processing conditions (s 8–25); health data is **special personal information** (s 26); children's data (s 28); security safeguards (s 19–20); breach notification (s 22); prior authorisation (s 57); cross-border transfers (s 72); operator contracts (s 21); Information Officer registration (s 55) |
| **National Health Act 61 of 2003** (s 14 and related health-records provisions) | Patient confidentiality and health records | Patient information may only be disclosed with consent or legal authority; confidentiality survives even after the treatment relationship ends |
| **HPCSA ethical guidelines** (Health Professions Council of South Africa, good-practice booklets on confidentiality and health records) | Professional ethics of health practitioners | De-identification standards and justification for secondary use of patient data (e.g. research, analytics) |
| **PAIA** — Promotion of Access to Information Act 2 of 2000 | Access to records held by the organisation | A s 51 PAIA manual must exist and describe the health records held; data subject access is exercised through POPIA s 23 / PAIA |
| **Cybercrimes Act 19 of 2020** | Cybercrime offences (unlawful access, data interference, malicious communications) | Unauthorised access to pipeline tables is a criminal offence, not merely a policy breach; incident handling must preserve evidence |

---

## 3. POPIA's Eight Conditions Mapped to Pipeline Controls

| POPIA condition (section) | Requirement | Control in this pipeline |
| --- | --- | --- |
| 1. Accountability (s 8) | The responsible party remains accountable for the whole chain | Information Officer designated and registered with the Information Regulator (s 55); this framework is the accountable document; Databricks engaged as operator under s 21 contract |
| 2. Processing limitation (ss 10–12) | Lawful basis, minimality, direct collection where practicable | A documented lawful basis for analytics on patient records; silver/gold carry only fields needed for the analytics purpose (verified column inventory in § 6) |
| 3. Purpose specification (ss 13–14) | Process only for a defined purpose; destroy or de-identify when no longer needed | Layered medallion design separates raw (bronze) from purpose-built aggregates (gold/ML); retention policy in § 9 enforces s 14(1) destruction/de-identification |
| 4. Further processing limitation (s 15) | Further processing must be compatible with the original purpose | Gold and ML datasets are derived transformations of the same care/claims data, documented in the lineage graph; new downstream uses require Data Steward sign-off |
| 5. Information quality (s 16) | Keep data accurate, complete, not misleading | SDP expectations on every dataset (§ 10) with quarantine and monitoring — quality is a legal obligation, not just engineering hygiene |
| 6. Openness (ss 17–18) | Data subjects must know who processes what and why | `hospital_management.default.data_dictionary` documents every dataset; this framework plus the PAIA manual provide the public-facing record |
| 7. Security safeguards (ss 19–20) | Reasonable technical and organisational measures | Unity Catalog grants + ABAC, column masking, row filters, encryption, audit logging (§ 7, § 8, § 11) |
| 8. Data subject participation (ss 23–25) | Access, correction, and destruction on request | Data Subject Rights runbook (§ 12) with the Information Officer as single entry point |

**Prior authorisation flag (s 57):** the pipeline links information about a data subject from separate source files (patients, encounters, procedures, payers) and reuses unique identifiers (`patient_id`) for an analytics purpose. Before loading **real** data, the Information Officer must confirm with the Information Regulator whether this triggers prior authorisation under s 57 (unique identifiers used for other purposes / linking of records from separate sources / transfer of special personal information abroad).

---

## 4. Roles and Responsibilities

| Role | Responsibilities | POPIA counterpart |
| --- | --- | --- |
| **Information Officer (IO)** | Registers with the Regulator (s 55); owns this framework; approves new processing purposes; handles data subject requests; files s 22 breach notifications | Responsible party's accountable officer |
| **Deputy IO** | Acts for the IO; runs the breach runbook | s 55 |
| **Data Steward (clinical/claims domain)** | Owns the data dictionary, classification of columns, quality thresholds, and the definition of "identifiable" | s 8 accountability support |
| **Data Platform Owner (engineering)** | Implements UC grants, masks, row filters, tags, pipeline code, retention automation | Operator-facing technical lead |
| **Security / IT** | Audit log delivery, alerting, incident containment, evidence preservation under the Cybercrimes Act | s 19–20 |
| **Analysts / consumers** | Use only masked or aggregated views; never export Restricted data without IO approval; report suspected breaches immediately | — |
| **Databricks / cloud provider** | Processes data only on documented instructions under contract; no independent use | Operator (s 21) |

**RACI (key activities):** classify datasets (Steward R, IO A); grant access (Platform R, IO A, Steward C); approve retention changes (IO A, Platform R); breach notification (IO A, Deputy R); data subject requests (IO A, Steward R); annual framework review (IO A, all R/C).

---

## 5. Data Classification Framework

Four tiers. Every table in `hospital_management` carries the governed tag `sensitivity_tier` matching this table (implementation in § 7).

| Tier | Definition | Access rule | Handling rule |
| --- | --- | --- | --- |
| **Restricted — Special PI / PHI** | Health data linked to an identifiable person, or direct identifiers (name, birth date, contact) | Named individuals + pipeline service principal only; column masks by default; no export without IO approval | Encrypted storage; masked in any shared/notebook output; shortest retention |
| **Confidential — Personal information** | Personal information that is not health-linked or special category | Group-scoped grants; export requires Steward approval | Masked where feasible |
| **Internal** | Aggregates and reference data where re-identification is not reasonably practicable | Workspace-authenticated users | Normal handling |
| **Public** | None currently produced by this pipeline | — | — |

### 5.1 Classification of the actual pipeline datasets

| Dataset (verified column inventory, 2026-12-22) | Tier | Why |
| --- | --- | --- |
| `bronze.patients`, `hospital_silver_patients`, `hospital_silver_patient_demographics` | Restricted | Direct identifiers: patient id, first/last name, maiden name, birth & death dates, birthplace, plus special-category demographics (race, ethnicity, gender, marital status) and location (address, city, county, zip, lat/lon) |
| `bronze.encounters`, `bronze.procedures`, `hospital_silver_encounters`, `hospital_silver_procedures`, `hospital_silver_encounter_procedures_enriched` | Restricted | Health information (encounter/procedure codes, descriptions, reason codes, costs) linked to an identifiable `patient_id` — special personal information under POPIA s 26 read with the NHA |
| `hospital_gold_patient_cost_analysis`, `hospital_gold_patient_encounter_summary`, `hospital_gold_patient_journey_analysis` | Restricted | Patient names carried into analytics alongside per-patient health activity, costs, and deceased status |
| `hospital_ml_features_readmission`, `hospital_ml_predictions_readmission` | Restricted | Patient-linked features and readmission risk scores — inferred health status of identifiable persons |
| `bronze.organizations`, `bronze.payers`, `hospital_silver_organizations`, `hospital_silver_payers` | Internal | Corporate contact details of facilities and payers (name, address, phone) — organisation, not data subject, information |
| `hospital_gold_organization_performance`, `hospital_gold_payer_coverage_analysis`, `hospital_gold_procedure_trends` | Internal* | Aggregated; *contains `unique_patients` counts and `avg_patient_age` — acceptable, but re-identification risk must be re-reviewed (small-cell check) before sharing outside the workspace |
| `default.data_dictionary`, pipeline `event_log` tables | Internal | Metadata and pipeline telemetry |

---

## 6. PII / PHI Inventory (as verified in the catalog)

**Direct identifiers** — `Id` / `patient_id`, `first_name` (FIRST), `last_name` (LAST), `maiden` (MAIDEN), `birth_date` (BIRTHDATE), `death_date`, `address`, `city`, `state`, `county`, `zip_code`, `latitude`/`longitude`, `phone` (payers).

**Special-category / sensitive demographics** — `race`, `ethnicity`, `gender`, `marital_status`, `birthplace`, `is_deceased`, `age`, `age_group` (age + death status can identify a minor — children's data has extra POPIA s 28 protection).

**Health information (PHI)** — `encounter_class`, encounter/procedure `code`/`description`, `reason_code`/`reason_description`, claim and coverage amounts per patient, `readmission_risk_score`, `risk_tier`, `top_risk_factors`.

**Quasi-identifiers** — combinations such as (gender, city, age_group, zip) that can single out a patient even without a name; treat joins that reconstruct these as Restricted-output.

**Aggregates** — counts and averages in the gold organisation/payer/trends datasets; safe at sufficient granularity only.

This inventory is the basis for the masking and access model below and must be updated whenever the schema evolves (add a step to the release checklist).

---

## 7. Access Control (Unity Catalog)

**Principles:** least privilege; no shared accounts; the pipeline runs under a **service principal**, never a user identity; every grant reviewed quarterly.

| Layer | Who may read | Mechanism |
| --- | --- | --- |
| `bronze` (raw + source schema) | Pipeline service principal only | No user grants; ABAC policy denies unless principal tag = pipeline |
| `silver` | Data engineering + Steward | Grants via SCIM groups; consumers receive masked columns only |
| `gold` patient-level (Restricted) | Named analysts, approved by IO | Column masks on names; row filters where regional scoping applies |
| `gold` aggregated (Internal) | Workspace users | Standard group grants |
| `ml` | ML engineers | Restricted — model training may use pseudonymised ids only |

**Implementation:**

* **Governed tags — applied 2026-12-22** to all 27 pipeline tables (144 assignments, verified via `information_schema.table_tags`), using the workspace's governed vocabulary: `contains_pii` (`true` on the 16 patient/PHI tables, `false` elsewhere), `data_classification` (`internal` on the 11 non-PII tables), `layer` (bronze/silver/gold/ml), `owner_team` (`data_engineering`), `refresh_cadence` (daily for pipeline datasets, static for raw bronze sources, on_demand for the event log), and `source_system` (`sdp_pipeline` for published datasets, `synthetic` for raw bronze sources). **Recommended addition (metastore admin, Tags & Policies):** create a `sensitivity_tier` governed tag with a `restricted` value — `data_classification` has no PHI-level value today, so Restricted/PHI is expressed as `contains_pii = true` — plus `retention_class` per § 9. Once created, new tables can inherit tagging automatically via Active Metadata Automation rules.
* **Column-level PII/PHI tags — applied 2026-12-22** to all 16 PII tables (3 raw bronze sources + 13 pipeline datasets): 258 `class.*` governed-tag assignments on columns, verified via `information_schema.column_tags`. Tag distribution: `class.health_data` 152 (clinical codes/descriptions, care dates & durations, costs, utilization counts, ML features & risk scores, age/age_group, is_deceased, death dates), `class.street_address` 26 (address/city/state/county/zip, patient_state), `class.medical_record_number` 23 (patient and encounter ids), `class.name` 20, `class.gender` 10 (incl. feature_is_male), `class.geo_coordinates` 10 (lat/lon, birthplace), `class.ethnicity` 9 (race/ethnicity), `class.date_of_birth` 4, `class.marital_status` 4. Deliberately untagged: `organization_id`/`payer_id` (corporate, not data-subject identifiers), `ingestion_date`, `prediction_date`, `model_version`, `demographic_segment` (non-PII operational metadata).
* **ABAC policies** keyed on those tags instead of per-table grants, so classification drives access automatically.
* **Service principals** for the SDP pipeline and the refresh job; secrets in Databricks-backed secret scopes, never in code or Git.
* **Quarterly access recertification** led by the IO, evidenced from `system.access.audit`.

---

## 8. Privacy Engineering Controls

Applied with Unity Catalog **column masks** and **row filters**, so protection follows the data everywhere it is queried:

* **Column masks — applied 2026-12-22** via SQL functions in the `hospital_management.governance` schema (`phi_exempt`, `mask_name`, `mask_date`, `mask_geo`), declared in the pipeline source (`schema=` MASK clauses) so they survive every refresh. In force on `hospital_silver_patients` and `hospital_silver_patient_demographics` (`first_name`, `last_name`, `birth_date`, `death_date`, `address`, `latitude`, `longitude`) and the three gold patient-level MVs (`first_name`, `last_name`). Mask functions evaluate with the pipeline owner's context during refresh (so data loads unmasked) and with the querying principal's context on read: members of `clinical_phi_readers` (group to be created by an account admin) and the pipeline owner see real values; everyone else sees `[MASKED]` / NULL. `city`/`state` are deliberately unmasked for analytics per the location rule below. Example pattern (implemented as `governance.mask_name`):

```sql
CREATE OR REPLACE FUNCTION governance.mask_name(v STRING)
  RETURN CASE WHEN is_account_group_member('clinical_phi_readers') THEN v ELSE '[MASKED]' END;

ALTER TABLE ... ALTER COLUMN first_name SET MASK governance.mask_name;
```

* **Pseudonymisation of ids — applied 2026-12-22** — gold and ML layers store a hashed `patient_id` (`patient_id = sha2(concat(salt, patient_id), 256)`; the column keeps its name so class.* governed tags and joins stay intact). The id→salt mapping lives in the Restricted, owner-only vault table `hospital_management.governance.patient_id_salt` (974 per-patient salts, `class.medical_record_number`-tagged), accessible to the IO only; the pipeline (as owner) joins it at refresh time. Verified: all 5 gold/ML tables carry 974 distinct 64-char SHA-256 values, cross-table joins reconcile 974/974, zero raw-id leakage, and the column keeps `class.medical_record_number` because pseudonymised data is still linkable personal information under POPIA. New patient ids must be backfilled into the vault before a refresh. This converts direct identifiers into pseudonymous data and dramatically lowers re-identification risk.
* **Row filters — applied 2026-12-22** via `hospital_management.governance.row_filter_patient_access(pid, region)`, declared in the pipeline source (`row_filter=` decorator clauses) on the five patient-level gold/ML views so it survives every refresh. Because UC allows only one row filter per table, the function combines both controls: (a) **minors exclusion** (POPIA s 28) — compares the hashed `patient_id` against the policy-free lookup MV `governance.minor_patient_hashes` (SHA-256 hashes of under-18 patients, refreshed by the pipeline); (b) **province/regional scoping** — matches the row's `state`/`patient_state` against the grants-only scope table `governance.principal_region_scope` (principal, region), maintained by governance admins: a principal with scope rows sees only their regions, a principal with none is unrestricted, and exempt principals (`clinical_phi_readers` members and the pipeline owner) bypass both. Both lookups are separate grants-only tables because UC rejects row-filter/mask functions that scan another protected table (nested policies). The current synthetic dataset contains no minors (0 of 974) and the scope table starts empty, so both are forward-looking controls that activate automatically — add a scope row to restrict a regional analyst, and minors are excluded the moment one appears.
* **Location de-identification** — `latitude`/`longitude` are Restricted and masked by default; analytics use `city`/`state` only.
* **Encryption** — data encrypted at rest and in transit by the platform; no PHI in notebook cell outputs, print statements, job logs, or notebook titles (enforced by code review).
* **Egress control** — downloads and Delta Sharing of Restricted datasets require IO approval; consider Clean Rooms for any external analytical collaboration.

---

## 9. Data Lifecycle and Retention (POPIA s 14)

Records must not be kept longer than necessary for the purpose, unless retention is required by law (e.g. medical-record retention periods under NHA regulations).

| Layer | Contents | Retention | Mechanism |
| --- | --- | --- | --- |
| bronze (raw) | Full identifiable raw records | Shortest practical (e.g. 30 days for reprocessing, subject to legal holds) | `ingestion_date`-based DELETE + `VACUUM`; limits documented in the pipeline config |
| silver | Cleaned identifiable records | While operational (reprocessing window + restore) | `VACUUM` retention 7–30 days; Delta time-travel bounded accordingly |
| gold patient-level | Analytics on identifiable data | Rebuilt from silver, so retention equals source retention; drop rather than archive | Pipeline refresh (MV semantics); no extra copies |
| gold aggregated | Aggregates | Indefinite (not personal information while non-identifiable) | Reviewed at annual re-identification assessment |
| ml features / predictions | Patient-linked scores | Retrain window only; historical predictions past the model governance period are de-identified or dropped | Scheduled job |
| audit logs | Who accessed what | Longest (accountability evidence) | System tables / audit log delivery, per security policy |

**Deletion runbook (s 24 destruction requests and s 14 expiry):** DELETE the patient's rows in silver → re-run the pipeline so gold/ML rebuild without them → `VACUUM RETAIN n` to remove historical versions (time travel can resurrect "deleted" rows until vacuumed — this is mandatory, not optional) → confirm zero rows via a verification query logged as evidence.

**Retention automation — implemented 2026-12-22:** the `retention_enforcement` notebook (in `src/default_etl/`) plus the weekly `retention_enforcement` job (paused in dev) automate this section: bronze `ingestion_date` DELETE (30-day window), silver `VACUUM RETAIN 168 HOURS` (7-day time-travel bound), and the s 24 per-patient runbook (silver DELETE → optional pipeline refresh → VACUUM → zero-rows verification). Every action appends an evidence row to `hospital_management.governance.retention_evidence_log` (operator, table, action, cutoff, rows, dry-run flag); no PHI or raw identifiers are ever written to it. The notebook runs DRY_RUN by default; the scheduled job sets DRY_RUN=false when unpaused for prod.

---

## 10. Data Quality (POPIA s 16)

The pipeline's SDP expectations are the legal-quality control, not merely technical hygiene.

* Every dataset defines **expectations** (completeness, valid codes, unique ids, non-null identifiers); failures are quarantined and reported, not silently loaded.
* The Information Quality condition (s 16) requires records to be accurate, complete, and not misleading — a wrong `patient_id` join in gold is a **data protection incident** (misattribution of health data), not just a bug. Treat expectation failures on identity columns as reportable to the Data Steward within one business day.
* Quality results are monitored in the pipeline event log; the refresh job's alerting covers dataset failures.
* Quarterly data quality review: row-count reconciliation bronze → silver → gold (e.g. the 2026-12-21 verification that reconciled the enriched view's 60,922 rows = 47,701 procedures + 13,221 procedure-less encounters) is the model to repeat and record.

---

## 11. Lineage, Audit and Monitoring

* **Unity Catalog lineage** (`system.access.column_lineage` / `table_lineage`) documents exactly which fields flowed where — used as the Regulator-facing evidence of purpose limitation (§ 3, conditions 3–4).
* **Audit logging** via `system.access.audit` plus delivered audit logs: every query against Restricted tables, every grant change, every mask creation is recorded. Alert rules (SQL alerts) notify the IO on: access to Restricted tables outside approved groups, grant/ABAC changes, volume anomalies on patient-level reads.
* **Evidence pack** (maintained by the Platform Owner, owned by the IO): this framework, the data dictionary, lineage export, latest access recertification, retention/VACUUM job logs, quality expectation results, breach register. This is what the Information Regulator asks for first.

---

## 12. Data Subject Rights (POPIA ss 23–25)

| Right | Section | Runbook |
| --- | --- | --- |
| Access to their records | s 23 | Request received by IO → Steward runs a patient-keyed query across silver (demographics, encounters, procedures) → response with a copy/summary within a reasonable time → logged |
| Correction of wrong data | s 24 | Correct in silver (source of truth) → re-run pipeline so gold/ML rebuild → confirm downstream correction via lineage |
| Deletion / destruction | s 24 with s 14 | Follow the § 9 deletion runbook (DELETE → refresh → VACUUM → verify) |
| Objection / deactivating marketing-type use | s 11(3)(c)? | IO assesses lawful basis; suppress the record from analytics outputs where required |

All requests are handled through the IO, never directly by analysts; each request and outcome is recorded in a requests register.

---

## 13. Breach and Incident Response (POPIA s 22; Cybercrimes Act)

A **security compromise** is any unauthorised access to, or loss/destruction of, patient data — including a leaked notebook export, a mis-granted table, or a lost laptop with query results.

1. **Detect** — audit-log alerts (§ 11), user reports, pipeline anomalies. All users have a duty to report immediately.
2. **Contain** — revoke grants, disable tokens, quarantine exports; preserve evidence for Cybercrimes Act purposes.
3. **Assess** — IO/Deputy IO determine scope, affected data subjects, and risk (identity theft, discrimination via health status).
4. **Notify** — the Information Regulator and affected data subjects as soon as reasonably possible (s 22), with content required by the section; record notification evidence.
5. **Remediate** — root-cause fix, control update, framework change if needed, lessons-learned entry in the breach register.

Contact table (IO, Deputy IO, Security lead, Information Regulator, SAPS/cybercrime reporting) is maintained with this framework and reviewed quarterly.

---

## 14. Cross-Border Transfers (POPIA s 72)
Personal information may only be transferred out of South Africa where the data subject consents (s 72(1)(a)), it is necessary for a contract with the data subject (b), or the recipient is bound by law/binding corporate rules or an adequate protection framework (c), or the Regulator approved the recipient (s 72(2)).

* The workspace's cloud region is a **processing-location decision** — record the region hosting the `hospital_management` catalog and assess it under s 72 before loading real data; prefer in-country (e.g. South Africa) or adequacy-covered regions where available.
* The Databricks control plane operates globally — the s 21 operator agreement plus Databricks processor terms must be in the evidence pack.
* Delta Sharing with any party outside the organisation is a cross-border transfer if the recipient is foreign: IO sign-off required per recipient, per dataset.

---

## 15. Operator (Processor) Management (POPIA s 21)

* Databricks and the underlying cloud provider process data only on the organisation's instructions — a written agreement covering confidentiality, security measures, sub-processor notification, and deletion on termination must exist and be filed in the evidence pack.
* No vendor may use pipeline data for its own purposes (e.g. model training) — verify this in the current terms and at each renewal.
* Sub-processor changes flow through the IO for impact assessment.

---

## 16. Implementation Roadmap

| Phase | Deliverables | Success criteria |
| --- | --- | --- |
| **0 — Complete** | Pipeline live with quality expectations; data dictionary; this framework | 20 datasets verified 2026-12-21; column inventory grounded 2026-12-22 |
| **1 — Tagging complete 2026-12-22; registration outstanding** | Governed tags applied to all 27 pipeline tables per § 7 (`contains_pii`, `data_classification`, `layer`, `owner_team`, `refresh_cadence`, `source_system`) plus column-level `class.*` PII/PHI tags on all 16 PII tables (258 assignments, verified via `information_schema.column_tags`); classification register (§ 5.1) matches the catalog. Remaining: IO registration with the Information Regulator; `sensitivity_tier`/`retention_class` governed tags created by a metastore admin | Every table tagged ✓ (verified); register matches catalog ✓ (verified); IO registration pending |
| **2 — Masks + pseudonymised ids + combined row filter applied 2026-12-22; remainder next** | Masks live via `hospital_management.governance` functions (`phi_exempt`, `mask_name`, `mask_date`, `mask_geo`) declared in pipeline source on silver patients/demographics (names, birth/death dates, address, lat/lon) and the 3 gold patient MVs (names). Gold/ML `patient_id` now stores a salted SHA-256 hash derived via the Restricted vault table `governance.patient_id_salt` (verified: 974/974 hashed ids, joins reconcile, no leakage, tags and masks intact). Combined row filter `governance.row_filter_patient_access` on `patient_id` + `state`/`patient_state` live on all 5 gold/ML patient-level MVs: minors exclusion (POPIA s 28) via the pipeline-owned lookup `governance.minor_patient_hashes`, plus province scoping via `governance.principal_region_scope` (add a `(principal, region)` row to restrict an analyst; no rows = unrestricted). Currently a no-op (0 minors, 0 scope rows). Remaining: create `clinical_phi_readers` group (account admin) and add approved members; ABAC replaces broad grants | Unmasked PII visible only to approved groups ✓ (masks active); gold/ML no longer carry raw ids ✓ (verified); minors + regional scoping enforced for non-exempt principals ✓ (row filters active on 5 tables) |
| **3 — Retention automation delivered 2026-12-22; remainder next** | `retention_enforcement` notebook + weekly job (paused in dev) implement § 9: bronze 30-day DELETE, silver 7-day VACUUM bound, POPIA s 24 per-patient destruction runbook (silver DELETE → pipeline refresh → VACUUM → zero-rows verification), all actions evidenced in `governance.retention_evidence_log` (predicate verified read-only: 0 rows currently expired; end-to-end dry-run pending user go-ahead). Remaining: audit dashboards + access alerts; breach runbook tabletop test | Retention job log in evidence pack ✓ (table live, job paused); alert fired in test; runbook rehearsed |
| **4 — Ongoing** | Data subject rights runbook automation; Regulator evidence pack assembled; annual framework review + re-identification assessment of aggregates | First DSAR handled end-to-end; review minutes recorded |

---

## 17. Review and Maintenance

* **Annual** review of this framework, classification register, retention periods, and re-identification risk of aggregates — owned by the IO.
* **Event-driven** review when: schema changes, new datasets, new external sharing, new cloud region, incident/breach, or regulatory change.
* Changes to this file go through the bundle's Git workflow so governance changes are version-controlled like code.

---

## Appendix A — POPIA quick reference

| Section | Subject |
| --- | --- |
| s 8 | Accountability |
| ss 10–12 | Processing limitation (lawful basis, minimality, collection) |
| ss 13–14 | Purpose specification and retention/destruction |
| s 15 | Further processing limitation |
| s 16 | Information quality |
| ss 17–18 | Openness / notification to data subjects |
| ss 19–20 | Security safeguards (integrity, confidentiality, operator knowledge) |
| s 21 | Operator must process only for and with authorisation of the responsible party, under written contract |
| s 22 | Notification of security compromises |
| ss 23–25 | Data subject access, correction/destruction, manner of access |
| s 26 | Special personal information (health data) — processing prohibited subject to exceptions |
| s 28 | Children's personal information |
| s 55 | Registration of Information Officers |
| s 57 | Prior authorisation (unique identifiers, linking, foreign transfer of special PI) |
| s 72 | Transborder flow of personal information |

*This document is legal-operations guidance prepared for the pipeline team; it does not constitute legal advice. Confirm section-level obligations with the organisation's legal counsel or Information Officer before relying on them for real patient data.*
