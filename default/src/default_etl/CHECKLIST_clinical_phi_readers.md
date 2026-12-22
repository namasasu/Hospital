# Checklist — Create the `clinical_phi_readers` Group

**Owner of this task:** Databricks account admin (with Information Officer sign-off).
**Why it exists:** every PHI privacy control in `hospital_etl` (column masks `mask_name` / `mask_date` / `mask_geo` and the minors row filter `row_filter_adults_only`, plus `phi_exempt()`) checks `is_account_group_member('clinical_phi_readers')`. Until this group is created and populated, **only the pipeline owner** (`tatendanamasasu514@gmail.com`) sees unmasked values; every other principal sees `[MASKED]` / NULL names and dates, and minors' rows are filtered out once minors exist in the data.

## Steps

1. [ ] **Create the group — exact name `clinical_phi_readers`.** Account console → Identity & Access → Groups → Create group. It must be an **account-level group**, not a workspace-local group: `is_account_group_member()` resolves account groups only, so a workspace-local group with the same name will silently NOT unmask anything.
2. [ ] **Information Officer sign-off (POPIA s 19–20 accountability).** Membership = unmasked PHI visibility. Record who approved the group's purpose and initial membership (framework § 15 operators register).
3. [ ] **Add approved members.** Clinical / analytics staff with a documented need. Avoid adding teams or service principals as a shortcut — membership should be per-person and reviewable.
4. [ ] **Grant data access.** Group membership alone exempts from masking/filtering but grants no data. Members still need, per layer and per the access model in DATA_GOVERNANCE_FRAMEWORK.md § 7: `USE CATALOG hospital_management`, `USE SCHEMA`, and `SELECT` on the specific tables they should read (silver/gold/ML as appropriate). Do not grant broader than § 7 prescribes.
5. [ ] **Verify masking exemption as a member** (run as a member):

   ```sql
   SELECT first_name, last_name FROM hospital_management.tatendanamasasu514.hospital_silver_patients LIMIT 5;
   -- member: real names; non-member: [MASKED]
   ```

6. [ ] **Verify masking as a non-member** (separate test principal without the group): same query returns `[MASKED]` names and NULL birth/death dates and coordinates.
7. [ ] **Verify the minors row filter** when the data ever contains an under-18 patient: a non-member sees that patient's row excluded from the 5 gold/ML views; a member still sees it. Today the synthetic dataset has 0 minors, so this check is aspirational — skip until it applies.
8. [ ] **Record completion:** note the creation date and membership review cadence (recommend quarterly) in the operators register (framework § 15), and close the "Remaining" item in framework § 16 Phase 2.

## Notes

* Exemption logic lives in `hospital_management.governance` (`phi_exempt()`); adding someone to the group takes effect on their **next query** — no pipeline refresh needed.
* `patient_id` in gold/ML is pseudonymised for everyone (salted SHA-256); the group exemption does NOT restore raw ids. Re-identification is possible only via the Restricted vault `governance.patient_id_salt` (owner-only).
* Removing a member immediately re-masks their future queries.
