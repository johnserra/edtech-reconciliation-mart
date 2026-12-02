# Project Specification — EdTech Learner & Revenue Reconciliation Mart

## 1. Business Scenario

A growing online career-and-language academy runs three disconnected operational systems:
1. **LMS (`raw_lms_enrollments`)** — source of truth for student enrollments, cohorts, course tracks, and completion status.
2. **Billing (`raw_billing_invoices`)** — source of truth for tuition invoices, multi-installment payments, discounts, and partial refunds.
3. **CRM (`raw_crm_leads`)** — source of truth for acquisition channels, trial signups, and counselor conversions.

Leadership reports two recurring pain points:
- Naive SQL joins between enrollments and installment payments **repeat list tuition** (fan-out).
- Finance and Academic Ops disagree on monthly new enrollments and net cash collected due to **webhook duplicates, orphan refunds, and timezone cutoff drift**.

---

## 2. Raw Source Schemas & Synthetic Generator Spec

Write a deterministic Python generator (`scripts/generate_edtech_data.py`, fixed `SEED = 20261202`) generating ~24 months of realistic data (~250,000–500,000 total rows across tables so BigQuery partitioning/clustering shows measurable byte reduction).

### `raw_lms_enrollments` (~100,000 rows)
- `enrollment_id` (STRING)
- `student_id` (STRING)
- `course_id` (STRING)
- `course_track` (STRING — e.g. `Business English`, `Data Analytics`, `Interview Prep`, `Executive Comms`)
- `cohort_id` (STRING — e.g. `2025-Q1-A`)
- `enrolled_at_local` (STRING — intentionally mixed `America/New_York` and `Europe/Istanbul` timestamps)
- `timezone_name` (STRING)
- `list_tuition_usd` (NUMERIC)
- `enrollment_status` (STRING — `active`, `completed`, `dropped`, `refunded`)
- `lessons_completed` (INT64)
- `total_lessons` (INT64)
- `updated_at_utc` (TIMESTAMP)

### `raw_billing_invoices` (~220,000 rows — 1 to 3 installments + refunds per enrollment)
- `invoice_event_id` (STRING — immutable business event ID shared by all deliveries of that event)
- `enrollment_id` (STRING — nullable for orphan refunds)
- `student_id` (STRING)
- `event_type` (STRING — `invoice`, `payment`, `discount`, `refund`, `chargeback`)
- `installment_number` (INT64)
- `amount_usd` (NUMERIC — negative for refunds/discounts/chargebacks)
- `currency` (STRING — `USD`)
- `event_timestamp_utc` (TIMESTAMP)
- `webhook_received_at_utc` (TIMESTAMP)

### `raw_crm_leads` (~120,000 rows)
- `lead_id` (STRING)
- `student_id` (STRING — populated once converted)
- `acquisition_channel` (STRING — `Organic Search`, `LinkedIn`, `YouTube`, `Referral`, `Paid Search`)
- `acquisition_cost_usd` (NUMERIC)
- `lead_created_at_utc` (TIMESTAMP)
- `converted_at_utc` (TIMESTAMP)

---

## 3. Four Intentional Data-Hygiene Defects (Seeded Deterministically)

Log exact ground-truth counts emitted by the generator to `docs/injected_defects_manifest.json` so every `dbt` test and Tableau reconciliation card can be verified against known truth:

1. **Duplicate webhook invoice rows (~2.5% of billing rows):** Replay the same event ID and business payload with a later receipt timestamp. Distinct partial refunds may have identical amounts and installment numbers.
2. **One-to-many join fan-out (~35% of enrollments pay in 2–3 installments):** A left join to distinct payment events repeats list tuition for each additional payment.
3. **Orphan refunds / credits (~1.2% of refund events):** Refunds with `enrollment_id IS NULL` or pointing to a canceled/unmapped ID, causing silent omission in inner joins.
4. **Month-end timezone cutoff drift (~3% of last-day-of-month enrollments):** LMS timestamps stored in local time (`Europe/Istanbul`, UTC+3) vs. billing timestamps in `UTC`, shifting list tuition and new enrollment counts between the local and UTC reporting months.

---

## 4. `dbt Core` Layer Design (`dbt_project/`)

### Staging (`models/staging/`)
- `stg_lms_enrollments.sql` — normalize local timestamps to `enrolled_at_utc`, clean status enums, generate `enrollment_sk`.
- `stg_billing_invoices.sql` — deduplicate webhook retries by invoice_event_id, keeping the earliest receipt and counting excess deliveries. Fail validation when deliveries of one ID disagree on business payload.
- `stg_crm_leads.sql` — standardize channels, cast numeric acquisition costs.

### Intermediate models

- Keep one row per distinct billing event. Left join to the unique LMS enrollment key for track attribution. Use the reserved track `Unassigned` for missing or unknown enrollment IDs, even when the student is known. Expose those events in `int_orphan_billing_events` with a reason code.
- Aggregate matched events to one lifetime row per enrollment in `int_enrollment_revenue_bridge`. Left join this bridge to the LMS to preserve enrollments with zero payments.

### Marts and metric definitions

- `dim_students` and `dim_courses` have one row per student and course respectively. `fct_enrollments` has one row per enrollment with lifetime cash, partitioned by UTC enrollment date and clustered by course track and cohort.
- `fct_lead_conversion` has one row per acquisition channel and UTC lead-creation month. Include every lead. Export lead count, converted lead count (conversion present as of extract time), total acquisition cost, and newly acquired student count (attribute each student's earliest conversion to its lead, breaking ties by lead ID). Compute conversion as the ratio of summed counts across the selected cohorts. Use null for a zero denominator.
- `fct_revenue_reconciliation` has one row per UTC calendar month and course track. Use the union of keys from enrollment, local-month diagnostic, and billing aggregates. Zero-fill missing measures. Aggregate billing by event time, including orphan events, before joining monthly totals.

| Monthly measure | Definition |
|---|---|
| `new_enrollments`, `list_tuition_usd` | Count LMS enrollments and sum list tuition once per enrollment in its UTC enrollment month. |
| `naive_join_tuition_usd` | Left join enrollments to deduplicated payment events for their full lifetime and sum repeated tuition by UTC enrollment month. Subtract list tuition to measure installment fan-out. |
| `discount_usd`, `refund_usd`, `chargeback_usd` | Signed event amounts in the event month. Refunds include orphans exactly once. |
| `unpaid_change_usd` | Change in outstanding tuition over the month: gross invoices plus signed discounts less payments. Refunds and chargebacks are cash reversals in this MVP. Generate all gross installment invoices in the UTC enrollment month, totaling list tuition per enrollment. Payment dates can span months. |
| `net_cash_usd` | Payments plus signed refunds and chargebacks. The independent tuition bridge predicts cash as list tuition + discounts − unpaid change + refunds + chargebacks. |
| `local_minus_utc_tuition_usd` | Tuition grouped by local enrollment month less tuition grouped by UTC enrollment month. This timing diagnostic sums to zero across the full date range. |

Mark a row `action_required` when the bridge residual exceeds one cent or it contains an orphan. Otherwise mark it `variance_explained` when cash differs from list tuition and `reconciled` when they match. An orphan can balance in dollars and still need attribution.

### Validation

- Enforce uniqueness and non-nullability at each declared grain, accepted event types and statuses, and relationships for matched events. Check the gross invoice schedule against each enrollment's list tuition.
- Assert enrollment counts and list tuition tie to LMS by month and track. Assert staging contains each distinct source event ID once with its original signed amount. Tie monthly cash to the distinct billing ledger including the orphan bucket, and test the tuition bridge independently.
- Run the hand-calculated seeds in `dbt_project/seeds/fixture_*.csv` through the same models as the full data. Compare both directions against `fixture_expected_monthly`, including local-only and cash-only keys. The fixture has nine deliveries, eight events, two matched partial refunds totaling −$50, one orphan of −$15, one current active enrollment, and one conversion from two January Referral leads. Acquisition cost totals $30.
- Run this fixture before scaling the generator. For the full run, derive expected counts and signed amounts by month and track from the original business events. Record each injected retry separately in the generator manifest.

---

## 5. BigQuery Sandbox vs. Free-Tier Operational Note

> **Important BigQuery gotcha (plan for Day 1):**
> - **BigQuery Sandbox** (no billing card) is permanently free (10 GB storage, 1 TB queries/month) **but blocks DML (`MERGE`, `UPDATE`, `DELETE`)**, which means default `dbt` `materialized='incremental'` (merge strategy) fails in Sandbox.
> - **Recommended options:**
>   1. **Stay 100% card-free (Sandbox):** Use `materialized='table'` with `partition_by` + `cluster_by` for marts, or test `incremental_strategy='insert_overwrite'` if supported on static partitions; document the Sandbox DML constraint in `POSTMORTEM.md`.
>   2. **Enable GCP billing with $1 budget alert (Free Tier):** Still `$0/month` under 1 TB queries & 10 GB storage, and unlocks full `dbt` `materialized='incremental'` (`merge` strategy) + `dbt snapshot`!
> - **Benchmark test (`docs/bigquery_benchmark.sql`):** Run the same analytical query against an unpartitioned raw copy vs. partitioned + clustered `fct_enrollments` (with cache disabled!) and record exact **bytes processed** and **slot ms** from BigQuery Job Information.

---

## 6. Tableau Public Workbook Spec (`tableau/`)

Because free **Tableau Public** connects to CSV / Excel / Google Sheets extracts rather than direct live BigQuery connections, run `scripts/export_marts_for_tableau.py` after `dbt build` to write clean, version-stamped CSVs (or push to a public Google Sheet) for Tableau Public.

### Tab 1 — Executive EdTech Health
- Show current active enrollments (current status is active), current completion rate (completed enrollments / all enrollments), and net cash collected. Trend new enrollments by UTC enrollment month and net cash by UTC event month.
- Compare cohort completion and student lifetime collections by track using enrollment-grain data and a student-level Tableau FIXED expression.
- Build the channel funnel from the lead conversion export, including unconverted leads. For blended CAC divide total acquisition cost by newly acquired students, counting a student's first conversion once.

### Tab 2 — Reconciliation & Data Quality Monitor

- Compare naive joined list tuition with grain-safe list tuition. Label the difference as tuition overstatement from installment fan-out.
- Bridge list tuition to net cash with signed discounts, the change in unpaid balances, refunds, and chargebacks. Show orphan dollars in the Unassigned track.
- Show retry counts and local-versus-UTC tuition shifts as separate diagnostics. Export excess delivery counts by event month and track alongside the monthly measures.
- Show test counts, pass rate, and last CI run date from the exported dbt run summary.
