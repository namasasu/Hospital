# Landing Feed Web Application — Architecture Design

Design for the **web-based landing feed system** that implements the inbound (feed) and outbound (receive) interfaces of `INTERFACE_SYSTEM_ARCHITECTURE.md`, built as a JavaScript/Node.js web application with PostgreSQL. It is the operational front door to the `hospital_etl` pipeline: hospital staff submit and track data going **into** the pipeline, and view governed analytics coming **out** of it.

Interpretation note: "lending feed" is read as **landing feed** (the pipeline's inbound landing interface). All recommendations below are mine where you asked for input.

---

## 1. Guiding decisions (my recommendations, up front)

| Decision | Recommendation | Why
| --- | --- | --- |
| Language/runtime | **Node.js 20 LTS + TypeScript** | Type safety across the API boundary that carries health data; first-class HTTP/OAuth support |
| Backend framework | **NestJS** (Express under the hood) | Modular DI, built-in validation/guards pipes, structured enough for a regulated domain |
| Frontend | **React 18 + Vite + TypeScript** | Component reuse for submission forms + worklists + dashboards; Vite keeps tooling light |
| Operational database | **PostgreSQL 16** (via Prisma ORM) | The app's *own* data (users, submissions, case state, audit); **never** a copy of pipeline PHI |
| Async jobs | **BullMQ + Redis** | Feed dispatch, Databricks statement polling, outbound cache warm — retryable, observable |
| Databricks access | **Service principal + OAuth (client credentials)** over REST: **Statement Execution API** + **Files API** | No heavyweight SDK; pure HTTP from Node; least-privilege, auditable, token-refreshable |
| Primary feed path | **PostgreSQL → Lakeflow Connect (PostgreSQL managed pipeline) → UC bronze-adjacent tables** | Your app already writes to Postgres; the managed connector syncs its tables into Unity Catalog continuously — no bespoke file plumbing |
| Secondary feed path | **BullMQ worker → UC landing volume (Files API)** for bulk/flat-file uploads | Matches the landing-zone pattern in `INTERFACE_SYSTEM_ARCHITECTURE.md` § 4.1 |
| Outbound reads | **Statement Execution API** against gold/ML views | Masks/row filters apply; pseudonymised ids by design |
| AuthN/AuthZ | **OIDC (Entra ID)** for users; app-level RBAC mapped to pipeline roles | One identity plane; hospital staff already in Entra |

---

## 2. System context

```text
                     ┌───────────────────────────────────────────────┐
                     │            LANDING FEED WEB APP               │
  Hospital staff ───▶│  React SPA ──▶ NestJS API ──▶ PostgreSQL 16  │
  (OIDC login)       │                     │              ▲        │
                     │                     ▼              │        │
                     │              BullMQ workers (Redis)          │
                     └───────────┬───────────────────────┬─────────┘
                         feed   │                       │ receive
                                 ▼                       ▼
          ┌────────────────────────────────┐   ┌───────────────────────────────┐
          │ PATH A: Lakeflow Connect        │   │ Statement Execution API       │
          │ PostgreSQL managed pipeline     │   │ (SQL over Unity Catalog)      │
          │ syncs app submission tables ──▶ │   │ SELECTs gold/ML MVs ◀──────── │
          └───────────────┬────────────────┘   └───────────────┬───────────────┘
                          ▼                                    │
          ┌────────────────────────────────┐                   │
          │ PATH B: UC landing volume      │                   │
          │ (Files API, batch uploads) ──▶ │                   │
          └───────────────┬────────────────┘                   │
                          ▼                                    │
          ═══════════ hospital_etl pipeline (SDP) ═══════════   │
          bronze STs ─▶ silver (masked, raw ids) ─▶ gold/ML MVs ─┴┘
          (Auto Loader)   │                          (pseudonymised ids,
                          ▼                           masks + row filters)
          governance: salt vault ⋈ silver BEFORE gold refresh
                     │ retention evidence log │ region scope │ minors lookup
          ═══════════════════════════════════════════════════════
 ```

---

## 3. Component design

### 3.1 React frontend (SPA)
* **Submission portal**: guided forms per feed type (admissions, discharges, lab results, referrals), client-side Zod schemas mirroring the server's, draft autosave, idempotency key per submission.
* **Feed status console**: batch/submission lifecycle (received → validated → synced to UC → ingested to bronze → silver conformance result → expectations report), fed by the app's own status table, not by polling Databricks from the browser.
* **Analytics views**: read-only dashboards/worklists rendered from cached gold/ML results (see § 6).
* No PHI in the browser cache beyond what a governed query returned; no raw patient ids ever displayed (pseudonymised ids only).

### 3.2 NestJS API
* Modules: `auth` (OIDC/JWT), `submissions`, `feeds` (batch status), `analytics` (outbound proxy), `admin` (users/roles, feed registry), `audit`.
* Guards: OIDC-issued JWT (short TTL) + RBAC roles (`submitter`, `analyst`, `clinical`, `admin`) — app roles are the UI/UX layer; **pipeline-side policies remain the enforcement boundary** for data access.
* Validation: Zod/`class-validator` DTOs = the **schema contract** (§ 4.3 of the interface architecture) — the same contract documented in `hospital_management.default.data_dictionary`.
* Rate limiting, request IDs, structured JSON logs with **PII redaction middleware** (no PHI in logs — framework § 8).

### 3.3 PostgreSQL 16 — the app's operational store
Lives **beside** the pipeline, never instead of it. Contents:

| Table | Purpose | Key columns |
| --- | --- | --- |
| `users`, `roles`, `user_roles` | App identity/RBAC (mirrors Entra via OIDC claims) | `oid (sub)`, email, display name |
| `feed_registry` | Feed definitions (type, schema contract version, target path) | `code`, `contract_version`, `active` |
| `submissions` | One web submission (idempotency) | `uuid`, `feed_code`, `status`, `submitted_by`, `idempotency_key` unique |
| `submission_items` | **Row payloads of the feed** (structured JSONB per contract) — this is the table Lakeflow Connect syncs | `submission_id`, `payload jsonb`, `line_status` |
| `batches` | Grouping + lifecycle timestamps per sync cycle | `feed_code`, `window`, `state` |
| `case_notes` | App-only workflow data (worklist state, clinician actions) keyed by **pseudonymised** patient hash | `patient_hash`, `note`, `author` |
| `outbound_cache` | Cached Statement Execution results (short TTL) | `cache_key`, `result jsonb`, `expires_at` |
| `audit_events` | Append-only app audit (who submitted/read what, when) | `actor`, `action`, `target`, `ts` |

**Policy:** `submission_items` and `case_notes` may hold PHI (the feed is identifiable by design at the silver boundary). Postgres gets **encrypted storage (pgcrypto/TDE per cloud), TLS-only connections, and is included in the DSAR/retention runbook** — its tables are a source the s 24 destruction path must cover. `case_notes` deliberately keys on the pseudonymised hash so a compromised app DB leaks no direct identifiers for the workflow data.

### 3.4 BullMQ workers (Redis)
* `feed-dispatcher`: marks validated submissions batched, triggers/monitors path B uploads, reconciles Path A sync lag.
* `statement-poller`: polls Statement Execution API results (disposition/state → fetch), writes to `outbound_cache`.
* `status-reconciler`: queries Databricks (bronze expectations report per batch, pipeline update status) to advance `batches.state` — this is the only component that talks to Databricks APIs directly.

---

## 4. Inbound (feed) design — two paths, one contract

### Path A — PostgreSQL via Lakeflow Connect (primary, recommended)
1. Staff submit via the portal; API validates against the schema contract and writes `submissions` + `submission_items` rows in one transaction (idempotency key prevents duplicates).
2. A **Lakeflow Connect managed ingestion pipeline (PostgreSQL connector)** continuously syncs `submission_items` (and `submissions` for status metadata) into Unity Catalog tables — e.g., `hospital_management.landing_feeds.submission_items` — CDC-style, so edits/deletes propagate.
3. The `hospital_etl` pipeline adds bronze STs reading the connector's target tables (same pattern as existing `bronze_ingestion.py`), then silver conformance mappings — silver remains the identifiable layer with raw `patient_id`.
4. Why recommended: no bespoke upload code, natural transactional consistency (Postgres *is* the landing zone for structured submissions), managed connector operations (schema drift, checkpointing) come free.

### Path B — UC landing volume via Files API (secondary, bulk files)
1. Portal accepts file uploads (CSV/JSON/Parquet) up to a size cap; API validates envelope, writes file to local object storage staging, records the batch.
2. `feed-dispatcher` streams the file into `hospital_management.landing_<feed>/` using the **UC Files API** (`PUT /api/2.0/fs/files/...`) with the service principal, in a dated subfolder, immutable once written.
3. Bronze Auto Loader STs pick files up on the next pipeline refresh; `status-reconciler` surfaces the expectations report back into the portal.

### The vault sequencing rule (unchanged, now automated)
Any Path A/B batch that introduces **new patient ids** must be followed by the **salt-vault backfill** (`governance.patient_id_salt`) **before** the gold/ML refresh, or those patients hash to NULL and drop out of every patient-level view. The `status-reconciler` detects new-ids-in-batch and triggers the backfill job ahead of the pipeline update (job task ordering per `INTERFACE_SYSTEM_ARCHITECTURE.md` § 7).

---

## 5. Outbound (receive) design

* All reads go through the **Statement Execution API** (`POST /api/2.0/sql/statements`) with the service principal: SQL text = parameterised SELECTs against gold MVs (`hospital_gold_*`), ML views, and aggregate views. Results fetched as JSON Arrow/columns, cached in `outbound_cache` (TTL 5–15 min for dashboards; no cache for worklist patient queries).
* **Policy nuance (important):** the app authenticates as its **service principal**, so UC masks/row filters evaluate with the SP's identity — by default the SP sees `[MASKED]` names and is subject to `row_filter_patient_access` region scoping. Two supported modes:
  * **Mode 1 (recommended default): SP-scoped access.** Grant the SP `SELECT` on aggregate gold views + pseudonymised patient-level views. The app displays masked values and app-level RBAC decides which worklists a user sees. Simplest, least privilege, matches pseudonymised-id design.
  * **Mode 2 (opt-in, per-user policies): on-behalf-of tokens.** For clinical users needing unmasked values, the app forwards the user's Entra token (OAuth 2.0 OBO flow) so masks evaluate per user — only works once `clinical_phi_readers` exists and members are curated. Use for a scoped "clinical detail" endpoint only.
* **Never** grant the SP access to `governance.patient_id_salt`, silver tables, or bronze/landing data.
* Worklist pattern (my input): predictions arrive keyed by pseudonymised `patient_id`. If clinical action needs a real identity link, that mapping must be an **IO-approved, separately secured table** (app-side, encrypted, audited) — by default the worklist shows hashed ids and hospital-side staff resolve identities via their EHR, keeping the app out of the re-identification business.

---

## 6. API surface (summary)

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/api/v1/auth/session` | GET | OIDC session bootstrap (PKCE) |
| `/api/v1/feeds` | GET | Feed registry + contract versions |
| `/api/v1/submissions` | POST | Create submission (idempotency key required) |
| `/api/v1/submissions/{id}` | GET/PATCH | Status, draft edits (pre-batch only) |
| `/api/v1/batches` | GET | Batch lifecycle + expectations report summary |
| `/api/v1/analytics/{view}` | GET | Cached gold/ML query proxy (SP-scoped) |
| `/api/v1/analytics/clinical/{view}` | GET | OBO-mode clinical detail (Mode 2, gated) |
| `/api/v1/admin/users`, `/api/v1/admin/feeds` | POST/GET | RBAC + registry management |

---

## 7. Security & POPIA mapping (web-app specific)

| Concern | Control |
| --- | --- |
| Transport | TLS 1.2+ everywhere (browser↔API, API↔Postgres, API↔Databricks) |
| AuthN | Entra OIDC authorisation code + PKCE; short-lived JWTs; refresh rotation |
| AuthZ | App RBAC (guards) + UC policies as the data boundary; SP least-privilege grants only on gold/ML |
| Secrets | Databricks SP secret + OIDC client secret in a managed secret store (never in code/ENV files committed to Git) |
| Data at rest | Postgres encryption; app DB excluded from PHI beyond feed contract fields; `case_notes` keyed to pseudonymised hashes |
| s 16 quality | Contract validation at submission + bronze expectations back into the status console |
| s 19/20 security safeguards | `audit_events` append-only + Databricks audit logs; alerting on anomalies |
| s 24/25 DSAR | App DB + UC feed tables added to `retention_enforcement` DSAR path; submissions deletable with evidence |
| s 28 children | Minors row filter already excludes them from patient-level gold/ML for the SP — worklists inherit this automatically |
| Logs | PII-redaction middleware; no payloads in logs; correlation IDs only |

---

## 8. Deployment & environments

* **Dockerised**: `api`, `worker`, `web` (static build) containers + managed Postgres 16 + Redis; deploy to your container platform (AKS/ECS/App Service or VMs). CDN in front of the SPA.
* **Environments**: `dev` and `prod` with separate Databricks SPs — dev SP scoped to `hospital_management.tatendanamasasu514.*` views; prod SP to `hospital_management.prod.*`. Same pipeline promotions via the bundle.
* **CI/CD**: GitHub Actions → build/test → container registry → deploy; contract version bumps require a PR that updates both the Zod schema and the UC data dictionary entry.
* **Monitoring**: health checks (API/worker/Redis/Postgres), BullMQ dashboard, alert rules (feed lag, statement failures, expectation violation rate), plus pipeline alerts already planned in the roadmap.

---

## 9. Phased roadmap

| Phase | Deliverable | Exit criterion |
| --- | --- |
| 1 | Repo scaffold (NestJS + React + Prisma + Docker), OIDC login, feed registry, submission CRUD with contracts | Staff submit a test feed end-to-end in dev app DB |
| 2 | Path A: Lakeflow Connect PostgreSQL pipeline → UC `landing_feeds.*`; hospital_etl bronze/silver extension; vault backfill automation | New patients appear with valid hashes in gold after refresh |
| 3 | Outbound: Statement Execution proxy + cached analytics views + status console (expectations surfaced) | Analysts see masked gold data in the portal |
| 4 | Path B bulk uploads (Files API → landing volume) + reconciler automation | Large-file feed ingested via Auto Loader with status trace |
| 5 | Mode 2 OBO clinical detail (post `clinical_phi_readers` rollout) + worklist hardening | Clinical user sees unmasked detail under audited exemption |

---

## 10. Open decisions for you

1. Where the app is hosted (Azure AKS vs App Service vs VM) and whether Postgres is managed (Azure Database for PostgreSQL recommended).
2. Entra ID app registration ownership for OIDC + the service principal.
3. Whether the first real feed is admissions/discharges (recommended — highest value, batch-friendly) or lab results.
4. Whether a clinical identity-link table (IO-approved) is in scope, or worklists stay hash-keyed (recommended default).
